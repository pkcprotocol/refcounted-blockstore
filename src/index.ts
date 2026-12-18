import Database, { type Database as SqliteDatabase, type Statement } from "better-sqlite3";
import * as dagPb from "@ipld/dag-pb";
import type { Blockstore, InputPair, Pair } from "interface-blockstore";
import { CID } from "multiformats/cid";
import * as raw from "multiformats/codecs/raw";
import * as Digest from "multiformats/hashes/digest";

/** How long a block nothing needs any more is kept, by default: a reader part way through an old version can finish. */
export const DEFAULT_DELETE_DELAY_MS = 60 * 60 * 1000;

type AbortOptions = { signal?: AbortSignal };
type AwaitIterable<T> = Iterable<T> | AsyncIterable<T>;

const INDEX_BATCH = 1000;
const INDEX_FLUSH_MS = 100;
const INDEX_RETRY_MS = 5000;
// Blocks deleted per transaction, at most: one each would cost a commit per block. And links let go of, about: each is a
// row to update, and the transaction holds up the event loop
const COLLECT_BATCH = 200;
const COLLECT_BATCH_LINKS = 2000;

export interface RefCountedBlockstoreInit {
    /** Where the bytes live, e.g. a `FsBlockstore`. Opened and closed by the caller. */
    blockstore: Blockstore;
    /** The SQLite file of the counts and holds, or an open better-sqlite3 database to keep them in (its tables start with `rcb_`). */
    index: string | SqliteDatabase;
    /** How long after the last reference to it is gone a block may be deleted. Default one hour. */
    deleteDelayMs?: number;
    /** The CIDs a block links to. The default knows `raw` and `dag-pb`, and throws for any other codec. */
    links?: (args: { cid: CID; bytes: Uint8Array }) => CID[];
    /** Told of what fails in the background, where no caller waits for it. */
    onError?: (message: string, error: unknown) => void;
}

export interface CollectResult {
    deletedBlocks: number;
    /** False when `signal` or `maxBlocks` ended it before every due block was deleted. */
    complete: boolean;
}

export interface BlockstoreStats {
    blocks: number;
    holds: number;
    /** Stored blocks nothing needs: waiting for the delay to pass, or for a `collect()`. */
    unreferencedBlocks: number;
}

export class BlockNotStoredError extends Error {
    override name = "BlockNotStoredError";
}

export class UnknownCodecError extends Error {
    override name = "UnknownCodecError";
}

export function defaultLinks({ cid, bytes }: { cid: CID; bytes: Uint8Array }): CID[] {
    if (cid.code === raw.code) return [];
    if (cid.code === dagPb.code) return dagPb.decode(bytes).Links.map((link) => CID.decode(link.Hash.bytes));
    throw new UnknownCodecError(`No way to read the links of ${cid} (codec 0x${cid.code.toString(16)}): pass a links function`);
}

type Row = { codec: number | null; links: number; refs: number; zeroSince: number | null; putAt: number };
type PendingPut = { multihash: Uint8Array; codec: number; links: Uint8Array[]; at: number };

const keyOf = (multihash: Uint8Array) => Buffer.from(multihash).toString("base64");

/**
 * A blockstore that knows which of its blocks are still needed, and deletes the others.
 *
 * A block is needed while anything refers to it: an owner that holds it (`hold`), or a stored block that links to it. So
 * holding a root keeps its whole DAG, a block shared by two DAGs stays until both are gone, and storing a new version of a
 * large DAG costs only the blocks that changed. Counts change in SQLite transactions, with the holds they stand for.
 */
export class RefCountedBlockstore implements Blockstore {
    readonly child: Blockstore;
    readonly deleteDelayMs: number;
    private readonly db: SqliteDatabase;
    private readonly ownsDb: boolean;
    private readonly linksOf: NonNullable<RefCountedBlockstoreInit["links"]>;
    private readonly onError: NonNullable<RefCountedBlockstoreInit["onError"]>;
    private pending: PendingPut[] = [];
    private flushTimer: ReturnType<typeof setTimeout> | undefined;
    // Per block: a put and a deletion of the same block never overlap
    private readonly locks = new Map<string, Promise<void>>();
    private collecting: Promise<CollectResult> | undefined;
    private closed = false;

    private readonly sql: {
        row: Statement<[Uint8Array], Row>;
        insert: Statement<[Uint8Array, number | null, number, number, number | null, number]>;
        stored: Statement<[number, number, number, number, Uint8Array]>;
        touch: Statement<[number, number, Uint8Array]>;
        addRef: Statement<[Uint8Array]>;
        dropRef: Statement<[number, Uint8Array]>;
        dropMissing: Statement<[Uint8Array]>;
        remove: Statement<[Uint8Array]>;
        forgetBytes: Statement<[Uint8Array]>;
        due: Statement<[number, number], { multihash: Buffer; links: number }>;
        hold: Statement<[string, Uint8Array, string]>;
        release: Statement<[string, Uint8Array]>;
        isHeld: Statement<[string, Uint8Array], { found: number }>;
        holdsOf: Statement<[string, Uint8Array, number], { multihash: Buffer; cid: string }>;
        page: Statement<[Uint8Array, number], { multihash: Buffer }>;
    };

    constructor({ blockstore, index, deleteDelayMs = DEFAULT_DELETE_DELAY_MS, links = defaultLinks, onError }: RefCountedBlockstoreInit) {
        if (!(deleteDelayMs >= 0)) throw new RangeError("deleteDelayMs must be 0 or more");
        this.child = blockstore;
        this.deleteDelayMs = deleteDelayMs;
        this.linksOf = links;
        this.onError = onError ?? (() => {});
        this.ownsDb = typeof index === "string";
        this.db = typeof index === "string" ? new Database(index) : index;
        if (this.ownsDb) {
            this.db.pragma("journal_mode = WAL");
            this.db.pragma("synchronous = NORMAL");
        }
        // codec NULL: not stored, but something stored links to it, or an owner holds it, so its count has to be kept
        this.db.exec(`
            CREATE TABLE IF NOT EXISTS rcb_blocks (
                multihash BLOB PRIMARY KEY,
                codec INTEGER,
                links INTEGER NOT NULL,
                refs INTEGER NOT NULL CHECK (refs >= 0),
                zeroSince INTEGER,
                putAt INTEGER NOT NULL
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS rcb_blocks_zeroSince ON rcb_blocks (zeroSince) WHERE zeroSince IS NOT NULL;
            CREATE TABLE IF NOT EXISTS rcb_holds (
                owner TEXT NOT NULL,
                multihash BLOB NOT NULL,
                cid TEXT NOT NULL,
                PRIMARY KEY (owner, multihash)
            ) WITHOUT ROWID;
        `);
        this.sql = {
            row: this.db.prepare("SELECT codec, links, refs, zeroSince, putAt FROM rcb_blocks WHERE multihash = ?"),
            insert: this.db.prepare("INSERT INTO rcb_blocks (multihash, codec, links, refs, zeroSince, putAt) VALUES (?, ?, ?, ?, ?, ?)"),
            stored: this.db.prepare(
                "UPDATE rcb_blocks SET codec = ?, links = ?, putAt = ?, zeroSince = CASE WHEN refs = 0 THEN ? END WHERE multihash = ?"
            ),
            touch: this.db.prepare("UPDATE rcb_blocks SET putAt = ?, zeroSince = CASE WHEN refs = 0 THEN ? END WHERE multihash = ?"),
            addRef: this.db.prepare("UPDATE rcb_blocks SET refs = refs + 1, zeroSince = NULL WHERE multihash = ?"),
            // Written again since the reference went away: its delay counts from that, for whoever is about to refer to it
            dropRef: this.db.prepare(
                "UPDATE rcb_blocks SET refs = refs - 1, zeroSince = CASE WHEN refs = 1 THEN MAX(?, putAt) END WHERE multihash = ?"
            ),
            dropMissing: this.db.prepare("DELETE FROM rcb_blocks WHERE multihash = ? AND refs = 0 AND codec IS NULL"),
            remove: this.db.prepare("DELETE FROM rcb_blocks WHERE multihash = ?"),
            forgetBytes: this.db.prepare("UPDATE rcb_blocks SET codec = NULL, links = 0, zeroSince = NULL WHERE multihash = ?"),
            due: this.db.prepare(
                "SELECT multihash, links FROM rcb_blocks WHERE zeroSince IS NOT NULL AND zeroSince <= ? ORDER BY zeroSince LIMIT ?"
            ),
            hold: this.db.prepare("INSERT OR IGNORE INTO rcb_holds (owner, multihash, cid) VALUES (?, ?, ?)"),
            release: this.db.prepare("DELETE FROM rcb_holds WHERE owner = ? AND multihash = ?"),
            isHeld: this.db.prepare("SELECT 1 AS found FROM rcb_holds WHERE owner = ? AND multihash = ?"),
            holdsOf: this.db.prepare("SELECT multihash, cid FROM rcb_holds WHERE owner = ? AND multihash > ? ORDER BY multihash LIMIT ?"),
            page: this.db.prepare(
                "SELECT multihash FROM rcb_blocks WHERE multihash > ? AND refs > 0 AND codec IS NOT NULL ORDER BY multihash LIMIT ?"
            )
        };
    }

    // ---- Holds ----

    /**
     * Keeps a stored block, and every block under it, until `owner` releases it. Holding it twice is the same as once.
     * Owners never affect each other: a block is kept while any of them holds it.
     */
    hold({ owner, cid }: { owner: string; cid: CID }): void {
        this.flushIndex();
        const multihash = cid.multihash.bytes;
        this.transaction(() => {
            if ((this.sql.row.get(multihash)?.codec ?? null) === null)
                throw new BlockNotStoredError(`${cid} is not stored, so it cannot be held`);
            if (this.sql.hold.run(owner, multihash, cid.toString()).changes > 0) this.sql.addRef.run(multihash);
        });
    }

    /** Lets go of a block. Returns false when `owner` did not hold it. */
    release({ owner, cid, now = Date.now() }: { owner: string; cid: CID; now?: number }): boolean {
        this.flushIndex();
        return this.transaction(() => this.releaseMultihash({ owner, multihash: cid.multihash.bytes, now }));
    }

    /**
     * Runs several holds and releases as one change: all of them happen or, when `run` throws, none. Also cheaper than one
     * by one. To replace a version, hold the new root and release the old one in here. `run` must not be async.
     */
    atomically<T>(run: () => T): T {
        this.flushIndex(); // before, so that a rollback cannot take the index entries of finished puts with it
        return this.transaction(run);
    }

    /** Lets go of everything `owner` holds. Returns how many blocks that was. */
    releaseAll({ owner, now = Date.now() }: { owner: string; now?: number }): number {
        this.flushIndex();
        return this.transaction(() => {
            let released = 0;
            while (true) {
                const rows = this.sql.holdsOf.all(owner, new Uint8Array(0), 1000);
                if (rows.length === 0) return released;
                for (const { multihash } of rows) if (this.releaseMultihash({ owner, multihash, now })) released++;
            }
        });
    }

    isHeld({ owner, cid }: { owner: string; cid: CID }): boolean {
        return this.sql.isHeld.get(owner, cid.multihash.bytes) !== undefined;
    }

    /** What `owner` holds, in no particular order. Holds may change while it is read. */
    *holds({ owner }: { owner: string }): Generator<CID> {
        let after: Uint8Array = new Uint8Array(0);
        while (true) {
            const rows = this.sql.holdsOf.all(owner, after, 1000);
            if (rows.length === 0) return;
            for (const row of rows) yield CID.parse(row.cid);
            after = rows[rows.length - 1]!.multihash;
        }
    }

    /** Whether a stored block is needed: held, or linked to by a stored block. */
    isReferenced(cid: CID): boolean {
        this.flushIndex();
        const row = this.sql.row.get(cid.multihash.bytes);
        return row !== undefined && row.codec !== null && row.refs > 0;
    }

    /** The multihashes of the stored blocks that are needed, a page at a time, without reading any block. */
    *referencedBlocks({ pageSize = 1000 }: { pageSize?: number } = {}): Generator<Uint8Array[]> {
        this.flushIndex();
        let after: Uint8Array = new Uint8Array(0);
        while (true) {
            const rows = this.sql.page.all(after, pageSize);
            if (rows.length === 0) return;
            const page = rows.map((row) => new Uint8Array(row.multihash));
            yield page;
            after = page[page.length - 1]!;
        }
    }

    stats(): BlockstoreStats {
        this.flushIndex();
        const count = (query: string) => (this.db.prepare(query).get() as { n: number }).n;
        return {
            blocks: count("SELECT COUNT(*) AS n FROM rcb_blocks WHERE codec IS NOT NULL"),
            holds: count("SELECT COUNT(*) AS n FROM rcb_holds"),
            unreferencedBlocks: count("SELECT COUNT(*) AS n FROM rcb_blocks WHERE zeroSince IS NOT NULL")
        };
    }

    // ---- Deleting ----

    /**
     * Deletes the blocks nothing has needed for `deleteDelayMs` (the store's, unless given here). Reads and writes go on
     * meanwhile. One runs at a time: a second call waits for the first, then does its own.
     */
    async collect(options: { deleteDelayMs?: number; maxBlocks?: number; now?: number; signal?: AbortSignal } = {}): Promise<CollectResult> {
        while (this.collecting) await this.collecting.catch(() => {});
        this.collecting = this.collectDue(options).finally(() => {
            this.collecting = undefined;
        });
        return this.collecting;
    }

    private async collectDue({
        deleteDelayMs = this.deleteDelayMs,
        maxBlocks = Infinity,
        now = Date.now(),
        signal
    }: {
        deleteDelayMs?: number;
        maxBlocks?: number;
        now?: number;
        signal?: AbortSignal;
    }): Promise<CollectResult> {
        const cutoff = now - deleteDelayMs;
        let deletedBlocks = 0;
        this.flushIndex();
        while (true) {
            if (this.closed || signal?.aborted || deletedBlocks >= maxBlocks)
                return { deletedBlocks, complete: this.sql.due.all(cutoff, 1).length === 0 };
            const due = this.sql.due.all(cutoff, Math.min(COLLECT_BATCH, maxBlocks - deletedBlocks));
            if (due.length === 0) return { deletedBlocks, complete: true };
            let links = 0;
            const batch = due.filter((row, i) => (links += row.links) <= COLLECT_BATCH_LINKS || i === 0);
            deletedBlocks += await this.remove({ multihashes: batch.map((row) => new Uint8Array(row.multihash)), onlyIfDueBy: cutoff, now });
            await new Promise((resolve) => setImmediate(resolve));
        }
    }

    /**
     * Deletes a block now, even when it is needed: for content that must go (a purge). What it linked to is let go of. What
     * links to it, and who holds it, is remembered, so putting it back makes it needed again.
     */
    async delete(cid: CID, _options?: AbortOptions): Promise<void> {
        this.flushIndex();
        await this.remove({ multihashes: [cid.multihash.bytes], onlyIfDueBy: undefined, now: Date.now() });
    }

    // Returns how many were deleted. With onlyIfDueBy, only those still unneeded since then
    private async remove({
        multihashes,
        onlyIfDueBy,
        now
    }: {
        multihashes: Uint8Array[];
        onlyIfDueBy: number | undefined;
        now: number;
    }): Promise<number> {
        // One after the other cannot deadlock: whoever else holds a lock waits for no second one, and one collect() runs at a time
        const unlocks: (() => void)[] = [];
        for (const multihash of multihashes) unlocks.push(await this.lock(multihash));
        try {
            // A put that had a lock before this left its index entry to the next flush
            this.flushIndex();
            const isDue = (row: Row) => onlyIfDueBy === undefined || (row.zeroSince !== null && row.zeroSince <= onlyIfDueBy);
            const linksOf = new Map<Uint8Array, Uint8Array[]>();
            for (const multihash of multihashes) {
                const row = this.sql.row.get(multihash);
                if (row && row.codec !== null && row.links > 0 && isDue(row)) linksOf.set(multihash, await this.readLinks(multihash, row.codec));
            }
            const removed = this.transaction(() =>
                multihashes.filter((multihash) => {
                    // Looked at only now: it may have been referred to again while the bytes were read
                    const row = this.sql.row.get(multihash);
                    if (!row || row.codec === null || !isDue(row)) return false;
                    if (row.refs > 0) this.sql.forgetBytes.run(multihash);
                    else this.sql.remove.run(multihash);
                    // Unneeded for as long as this block was, so a whole DAG goes in one collect()
                    for (const link of linksOf.get(multihash) ?? []) this.dropReference({ multihash: link, since: row.zeroSince ?? now });
                    return true;
                })
            );
            // After the index: if the process dies in between, files are left over, never missing (repair finds them). A
            // delete() also removes bytes the index does not know
            for (const multihash of onlyIfDueBy === undefined ? multihashes : removed)
                await this.child.delete(CID.createV1(raw.code, Digest.decode(multihash)));
            return removed.length;
        } finally {
            for (const unlock of unlocks) unlock();
        }
    }

    private async readLinks(multihash: Uint8Array, codec: number): Promise<Uint8Array[]> {
        const cid = CID.createV1(codec, Digest.decode(multihash));
        try {
            return this.uniqueLinks(cid, await readBytes(this.child, cid));
        } catch (error) {
            if ((error as Error)?.name !== "NotFoundError") throw error;
            this.onError(`The bytes of ${cid} are gone, so what it linked to stays until repair()`, error);
            return [];
        }
    }

    /**
     * Counts everything again from the stored blocks and the holds, and takes in files the index does not know, which a
     * crash can leave behind (they are deleted after the delay, unless something refers to them by then). Reads every
     * block, and nothing else may use the store meanwhile.
     */
    async repair({ now = Date.now() }: { now?: number } = {}): Promise<{ blocks: number; unknownBlocks: number; lostBlocks: number }> {
        this.flushIndex();
        this.db.exec("DROP TABLE IF EXISTS temp.rcb_seen; CREATE TEMP TABLE rcb_seen (multihash BLOB PRIMARY KEY, links INTEGER) WITHOUT ROWID");
        this.db.exec("DROP TABLE IF EXISTS temp.rcb_edges; CREATE TEMP TABLE rcb_edges (child BLOB NOT NULL)");
        const seen = this.db.prepare("INSERT OR IGNORE INTO temp.rcb_seen (multihash, links) VALUES (?, ?)");
        const edge = this.db.prepare("INSERT INTO temp.rcb_edges (child) VALUES (?)");
        let blocks = 0;
        let unknownBlocks = 0;
        for await (const { cid, bytes } of this.child.getAll()) {
            const multihash = cid.multihash.bytes;
            const codec = this.sql.row.get(multihash)?.codec ?? null;
            // Nothing can hold or link to the DAG of a block the index never saw, so its own links do not count either
            const links = codec === null ? [] : this.uniqueLinks(CID.createV1(codec, cid.multihash), await collectBytes(bytes));
            this.transaction(() => {
                seen.run(multihash, links.length);
                for (const link of links) edge.run(link);
            });
            blocks++;
            if (codec === null) unknownBlocks++;
        }
        const lostBlocks = this.transaction(() => {
            const lost = this.db
                .prepare("UPDATE rcb_blocks SET codec = NULL, links = 0 WHERE codec IS NOT NULL AND multihash NOT IN (SELECT multihash FROM temp.rcb_seen)")
                .run().changes;
            this.db
                .prepare(
                    `INSERT INTO rcb_blocks (multihash, codec, links, refs, zeroSince, putAt)
                     SELECT multihash, ${raw.code}, links, 0, NULL, ? FROM temp.rcb_seen WHERE true
                     ON CONFLICT (multihash) DO UPDATE SET codec = COALESCE(codec, excluded.codec), links = excluded.links`
                )
                .run(now);
            this.db.exec("UPDATE rcb_blocks SET refs = 0");
            const addCounts = (counts: string) =>
                this.db.exec(
                    `INSERT INTO rcb_blocks (multihash, codec, links, refs, zeroSince, putAt) ${counts}
                     ON CONFLICT (multihash) DO UPDATE SET refs = refs + excluded.refs`
                );
            addCounts("SELECT child, NULL, 0, COUNT(*), NULL, 0 FROM temp.rcb_edges WHERE true GROUP BY child");
            addCounts("SELECT multihash, NULL, 0, COUNT(*), NULL, 0 FROM rcb_holds WHERE true GROUP BY multihash");
            this.db.exec("DELETE FROM rcb_blocks WHERE refs = 0 AND codec IS NULL");
            this.db.exec("UPDATE rcb_blocks SET zeroSince = NULL WHERE refs > 0 AND zeroSince IS NOT NULL");
            this.db.prepare("UPDATE rcb_blocks SET zeroSince = ? WHERE refs = 0 AND zeroSince IS NULL").run(now);
            return lost;
        });
        this.db.exec("DROP TABLE temp.rcb_seen; DROP TABLE temp.rcb_edges");
        return { blocks, unknownBlocks, lostBlocks };
    }

    /** Writes what waits to be indexed and closes the index. The child blockstore is the caller's to close. */
    async close(): Promise<void> {
        if (this.closed) return;
        this.closed = true;
        await this.collecting?.catch(() => {});
        while (this.locks.size > 0) await Promise.allSettled([...this.locks.values()]);
        if (this.flushTimer) clearTimeout(this.flushTimer);
        try {
            this.flushIndex();
        } finally {
            if (this.ownsDb) this.db.close();
        }
    }

    // ---- Blockstore ----

    /**
     * Stores a block. Until something refers to it, it is an unneeded block like any other, deleted once the delay has
     * passed. Store the blocks of a DAG first, then hold its root, within the delay.
     */
    async put(cid: CID, bytes: Uint8Array | AwaitIterable<Uint8Array>, options?: AbortOptions): Promise<CID> {
        const whole = bytes instanceof Uint8Array ? bytes : await collectBytes(bytes);
        const multihash = cid.multihash.bytes;
        const links = this.uniqueLinks(cid, whole); // before anything is written: an unknown codec is refused
        const unlock = await this.lock(multihash);
        try {
            if (this.closed) throw new Error("The blockstore is closed");
            await this.child.put(cid, whole, options);
            // Indexed after the bytes are there, many to a transaction: one each costs as much as storing the block
            this.pending.push({ multihash, codec: cid.code, links, at: Date.now() });
        } finally {
            unlock();
        }
        if (this.pending.length >= INDEX_BATCH) this.flushIndex();
        else if (!this.flushTimer) this.scheduleFlush(INDEX_FLUSH_MS);
        return cid;
    }

    get(cid: CID, options?: AbortOptions): ReturnType<Blockstore["get"]> {
        return this.child.get(cid, options);
    }

    has(cid: CID, options?: AbortOptions): boolean | Promise<boolean> {
        return this.child.has(cid, options);
    }

    async *putMany(source: AwaitIterable<InputPair>, options?: AbortOptions): AsyncGenerator<CID> {
        for await (const { cid, bytes } of source) yield await this.put(cid, bytes, options);
    }

    async *getMany(source: AwaitIterable<CID>, options?: AbortOptions): AsyncGenerator<Pair> {
        for await (const cid of source) yield { cid, bytes: this.get(cid, options) };
    }

    async *deleteMany(source: AwaitIterable<CID>, options?: AbortOptions): AsyncGenerator<CID> {
        for await (const cid of source) {
            await this.delete(cid, options);
            yield cid;
        }
    }

    getAll(options?: AbortOptions): ReturnType<Blockstore["getAll"]> {
        return this.child.getAll(options);
    }

    // ---- The index ----

    // Each child once, however often a block links to it, and never the block itself
    private uniqueLinks(cid: CID, bytes: Uint8Array): Uint8Array[] {
        const unique = new Map<string, Uint8Array>();
        for (const link of this.linksOf({ cid, bytes })) unique.set(keyOf(link.multihash.bytes), link.multihash.bytes);
        return [...unique.values()];
    }

    private scheduleFlush(delayMs: number): void {
        this.flushTimer = setTimeout(() => {
            this.flushTimer = undefined;
            try {
                this.flushIndex();
            } catch (error) {
                // Nobody waits for this write, and an error thrown out of a timer ends the process
                this.onError(`Failed to index ${this.pending.length} blocks, will try again`, error);
                if (!this.closed) this.scheduleFlush(INDEX_RETRY_MS);
            }
        }, delayMs);
        this.flushTimer.unref?.();
    }

    // Every read and change of the index comes after the puts that were made before it
    private flushIndex(): void {
        if (this.pending.length === 0) return;
        const puts = this.pending;
        this.transaction(() => {
            for (const put of puts) this.indexPut(put);
        });
        this.pending = [];
        if (this.flushTimer) clearTimeout(this.flushTimer);
        this.flushTimer = undefined;
    }

    private indexPut({ multihash, codec, links, at }: PendingPut): void {
        const row = this.sql.row.get(multihash);
        // Stored before. With links this time (the same bytes under another codec), those count from now on
        if (row && row.codec !== null && (row.links > 0 || links.length === 0)) {
            this.sql.touch.run(at, at, multihash);
            return;
        }
        if (!row) this.sql.insert.run(multihash, codec, links.length, 0, at, at);
        else this.sql.stored.run(codec, links.length, at, at, multihash);
        for (const link of links)
            if (this.sql.addRef.run(link).changes === 0) this.sql.insert.run(link, null, 0, 1, null, 0);
    }

    private releaseMultihash({ owner, multihash, now }: { owner: string; multihash: Uint8Array; now: number }): boolean {
        if (this.sql.release.run(owner, multihash).changes === 0) return false;
        this.dropReference({ multihash, since: now });
        return true;
    }

    private dropReference({ multihash, since }: { multihash: Uint8Array; since: number }): void {
        this.sql.dropRef.run(since, multihash);
        this.sql.dropMissing.run(multihash);
    }

    private transaction<T>(run: () => T): T {
        return this.db.transaction(run)();
    }

    // Resolves to the unlock once everybody who asked before has unlocked
    private async lock(multihash: Uint8Array): Promise<() => void> {
        const key = keyOf(multihash);
        const previous = this.locks.get(key);
        let unlock!: () => void;
        const current = new Promise<void>((resolve) => (unlock = resolve));
        this.locks.set(key, current);
        await previous;
        return () => {
            if (this.locks.get(key) === current) this.locks.delete(key);
            unlock();
        };
    }
}

async function collectBytes(source: AwaitIterable<Uint8Array>): Promise<Uint8Array> {
    const chunks: Uint8Array[] = [];
    for await (const chunk of source) chunks.push(chunk);
    return chunks.length === 1 ? chunks[0]! : new Uint8Array(Buffer.concat(chunks));
}

const readBytes = (blockstore: Blockstore, cid: CID) => collectBytes(blockstore.get(cid));
