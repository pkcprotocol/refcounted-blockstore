import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import Database from "better-sqlite3";
import { MemoryBlockstore } from "blockstore-core";
import { FsBlockstore } from "blockstore-fs";
import { createHeliaLight } from "helia";
import { CID } from "multiformats/cid";
import * as json from "multiformats/codecs/json";
import * as Digest from "multiformats/hashes/digest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { BlockNotStoredError, DEFAULT_DELETE_DELAY_MS, RefCountedBlockstore, UnknownCodecError } from "../src/index.js";
import { leaf, node, putAll, type Block } from "./helpers.js";

const now = () => Date.now();
const collectNow = (store: RefCountedBlockstore) => store.collect({ deleteDelayMs: 0, now: now() + 1 });

describe("RefCountedBlockstore", () => {
    let child: MemoryBlockstore;
    let store: RefCountedBlockstore;
    const has = async (...blocks: Block[]) => Promise.all(blocks.map(async ({ cid }) => store.has(cid)));

    beforeEach(() => {
        child = new MemoryBlockstore();
        store = new RefCountedBlockstore({ blockstore: child, index: ":memory:" });
    });
    afterEach(async () => {
        await store.close();
    });

    it("keeps the whole DAG under a held root, and deletes it whole once it is released", async () => {
        const [a, b] = [await leaf("a"), await leaf("b")];
        const middle = await node("middle", [a]);
        const root = await node("root", [middle, b]);
        await putAll(store, a, b, middle, root);
        store.hold({ owner: "x", cid: root.cid });
        expect(await collectNow(store)).toEqual({ deletedBlocks: 0, complete: true });
        expect(store.release({ owner: "x", cid: root.cid })).toBe(true);
        expect(await collectNow(store)).toEqual({ deletedBlocks: 4, complete: true });
        expect(await has(a, b, middle, root)).toEqual([false, false, false, false]);
        expect(store.stats()).toEqual({ blocks: 0, holds: 0, unreferencedBlocks: 0 });
    });

    it("keeps a block two DAGs share until both are gone, also after one was let go of and held again (ipfs/helia#1189)", async () => {
        const shared = await leaf("shared");
        const [a, b] = [await node("a", [shared]), await node("b", [shared])];
        await putAll(store, shared, a, b);
        store.hold({ owner: "x", cid: a.cid });
        store.hold({ owner: "x", cid: b.cid });
        store.release({ owner: "x", cid: a.cid });
        store.hold({ owner: "x", cid: a.cid });
        store.release({ owner: "x", cid: b.cid });
        await collectNow(store);
        expect(await has(a, b, shared)).toEqual([true, false, true]);
        store.release({ owner: "x", cid: a.cid });
        await collectNow(store);
        expect(await has(a, shared)).toEqual([false, false]);
    });

    it("owners do not affect each other, and holding twice is holding once", async () => {
        const block = await leaf("both want it");
        await putAll(store, block);
        store.hold({ owner: "community", cid: block.cid });
        store.hold({ owner: "community", cid: block.cid });
        store.hold({ owner: "seeder", cid: block.cid });
        expect(store.release({ owner: "somebody else", cid: block.cid })).toBe(false);
        expect(store.release({ owner: "community", cid: block.cid })).toBe(true);
        expect(store.release({ owner: "community", cid: block.cid })).toBe(false);
        await collectNow(store);
        expect(await has(block)).toEqual([true]);
        expect([store.isHeld({ owner: "community", cid: block.cid }), store.isHeld({ owner: "seeder", cid: block.cid })]).toEqual([false, true]);
        expect(store.releaseAll({ owner: "seeder" })).toBe(1);
        await collectNow(store);
        expect(await has(block)).toEqual([false]);
    });

    it("lists and releases everything an owner holds, past one page", async () => {
        const blocks = await Promise.all(Array.from({ length: 2500 }, (_, i) => leaf(`held ${i}`)));
        await putAll(store, ...blocks);
        for (const { cid } of blocks) store.hold({ owner: "x", cid });
        store.hold({ owner: "y", cid: blocks[0]!.cid });
        expect(new Set([...store.holds({ owner: "x" })].map(String))).toEqual(new Set(blocks.map(({ cid }) => cid.toString())));
        expect([...store.referencedBlocks({ pageSize: 1000 })].map((page) => page.length)).toEqual([1000, 1000, 500]);
        expect(store.releaseAll({ owner: "x" })).toBe(2500);
        expect([...store.holds({ owner: "x" })]).toEqual([]);
        expect(await collectNow(store)).toEqual({ deletedBlocks: 2499, complete: true });
    });

    describe("the delay before deleting", () => {
        it("is an hour unless configured, per store or per collect()", async () => {
            expect(store.deleteDelayMs).toBe(60 * 60 * 1000);
            expect(DEFAULT_DELETE_DELAY_MS).toBe(60 * 60 * 1000);
            const block = await leaf("old version");
            await putAll(store, block);
            const released = now();
            expect((await store.collect({ now: released + 59 * 60 * 1000 })).deletedBlocks).toBe(0);
            expect((await store.collect({ now: released + 61 * 60 * 1000 })).deletedBlocks).toBe(1);

            const eager = new RefCountedBlockstore({ blockstore: child, index: ":memory:", deleteDelayMs: 1000 });
            await putAll(eager, block);
            expect((await eager.collect({ now: now() + 900 })).deletedBlocks).toBe(0);
            expect((await eager.collect({ now: now() + 900, deleteDelayMs: 100 })).deletedBlocks).toBe(1);
            await eager.close();
            expect(() => new RefCountedBlockstore({ blockstore: child, index: ":memory:", deleteDelayMs: -1 })).toThrow(RangeError);
        });

        it("counts from the release, for the whole DAG, and a hold within it saves everything", async () => {
            const a = await leaf("a");
            const root = await node("root", [a]);
            await putAll(store, a, root);
            store.hold({ owner: "x", cid: root.cid });
            const released = now() + 10 * 60 * 60 * 1000; // held for ten hours
            store.release({ owner: "x", cid: root.cid, now: released });
            expect((await store.collect({ now: released + 30 * 60 * 1000 })).deletedBlocks).toBe(0);
            store.hold({ owner: "x", cid: root.cid });
            expect((await store.collect({ now: released + 5 * 60 * 60 * 1000 })).deletedBlocks).toBe(0);
            store.release({ owner: "x", cid: root.cid, now: released });
            expect((await store.collect({ now: released + DEFAULT_DELETE_DELAY_MS })).deletedBlocks).toBe(2);
        });

        it("starts again for a block written again, whose new parent is still to come", async () => {
            vi.useFakeTimers({ toFake: ["Date"] });
            try {
                const hour = 60 * 60 * 1000;
                const start = 1_800_000_000_000;
                vi.setSystemTime(start);
                const a = await leaf("a");
                const oldRoot = await node("old", [a]);
                await putAll(store, a, oldRoot);
                store.hold({ owner: "x", cid: oldRoot.cid });
                store.release({ owner: "x", cid: oldRoot.cid });

                vi.setSystemTime(start + 2 * hour);
                await putAll(store, a); // the first block of a new version
                expect((await store.collect()).deletedBlocks).toBe(1); // the old root, and not what it shares with the new one
                expect(await has(a, oldRoot)).toEqual([true, false]);
                const newRoot = await node("new", [a]);
                await putAll(store, newRoot);
                store.hold({ owner: "x", cid: newRoot.cid });

                vi.setSystemTime(start + 9 * hour);
                expect((await store.collect()).deletedBlocks).toBe(0);
            } finally {
                vi.useRealTimers();
            }
        });
    });

    it("refuses to hold what is not stored, and to store what it cannot read the links of", async () => {
        const missing = await leaf("missing");
        expect(() => store.hold({ owner: "x", cid: missing.cid })).toThrow(BlockNotStoredError);
        const odd = CID.createV1(json.code as number, Digest.decode(missing.cid.multihash.bytes));
        await expect(store.put(odd, missing.bytes)).rejects.toThrow(UnknownCodecError);
        expect(await child.has(odd)).toBe(false);

        const custom = new RefCountedBlockstore({ blockstore: child, index: ":memory:", links: () => [] });
        await custom.put(odd, missing.bytes);
        custom.hold({ owner: "x", cid: odd });
        await custom.close();
    });

    it("counts a link once however often a block has it, and the same bytes once whatever the CID version", async () => {
        const a = await leaf("a");
        const root = await node("root", [a, a, a]);
        const rootV0 = root.cid.toV0();
        await putAll(store, a, root);
        await store.put(rootV0, root.bytes);
        store.hold({ owner: "x", cid: rootV0 });
        expect(store.isHeld({ owner: "x", cid: root.cid })).toBe(true);
        expect([...store.holds({ owner: "x" })].map(String)).toEqual([rootV0.toString()]);
        store.release({ owner: "x", cid: root.cid });
        expect((await collectNow(store)).deletedBlocks).toBe(2);
    });

    it("a parent may be stored before its children", async () => {
        const a = await leaf("a");
        const root = await node("root", [a]);
        await putAll(store, root);
        store.hold({ owner: "x", cid: root.cid });
        expect(store.isReferenced(a.cid)).toBe(false); // not stored
        await putAll(store, a);
        expect(store.isReferenced(a.cid)).toBe(true);
        await collectNow(store);
        expect(await has(a)).toEqual([true]);
    });

    it("delete() removes a needed block at once, lets go of what it linked to, and a put makes it needed again", async () => {
        const a = await leaf("purged content");
        const middle = await node("middle", [a]);
        const root = await node("root", [middle]);
        await putAll(store, a, middle, root);
        store.hold({ owner: "x", cid: root.cid });
        await store.delete(middle.cid);
        expect(await has(root, middle, a)).toEqual([true, false, true]);
        await collectNow(store);
        expect(await has(root, middle, a)).toEqual([true, false, false]);
        await putAll(store, a, middle);
        await collectNow(store);
        expect(await has(root, middle, a)).toEqual([true, true, true]);
        store.release({ owner: "x", cid: root.cid });
        expect((await collectNow(store)).deletedBlocks).toBe(3);
        await store.delete(a.cid); // not stored: nothing to do
    });

    it("collect() stops at maxBlocks or an abort, and the next one carries on", async () => {
        const blocks = await Promise.all(Array.from({ length: 10 }, (_, i) => leaf(String(i))));
        await putAll(store, ...blocks);
        const later = { deleteDelayMs: 0, now: now() + 1 };
        expect(await store.collect({ ...later, maxBlocks: 3 })).toEqual({ deletedBlocks: 3, complete: false });
        expect(await store.collect({ ...later, signal: AbortSignal.abort() })).toEqual({ deletedBlocks: 0, complete: false });
        const [first, second] = await Promise.all([store.collect(later), store.collect(later)]);
        expect([first.deletedBlocks, second.deletedBlocks]).toEqual([7, 0]);
    });

    it("deletes many large folders, sharing most of their files, in several short transactions", async () => {
        const files = await Promise.all(Array.from({ length: 300 }, (_, i) => leaf(`file ${i}`)));
        const folders = await Promise.all(Array.from({ length: 40 }, (_, i) => node(`folder ${i}`, files)));
        await putAll(store, ...files, ...folders);
        store.hold({ owner: "x", cid: folders[0]!.cid });
        expect((await collectNow(store)).deletedBlocks).toBe(39);
        expect(store.stats()).toEqual({ blocks: 301, holds: 1, unreferencedBlocks: 0 });
        store.releaseAll({ owner: "x" });
        expect((await collectNow(store)).deletedBlocks).toBe(301);
    });

    it("atomically() replaces a version in one change, or not at all", async () => {
        const shared = await leaf("shared");
        const [v1, v2] = [await node("v1", [shared]), await node("v2", [shared])];
        await putAll(store, shared, v1);
        store.hold({ owner: "x", cid: v1.cid });
        const replace = () =>
            store.atomically(() => {
                store.release({ owner: "x", cid: v1.cid });
                store.hold({ owner: "x", cid: v2.cid });
            });
        expect(replace).toThrow(BlockNotStoredError);
        expect(store.isHeld({ owner: "x", cid: v1.cid })).toBe(true);
        await putAll(store, v2);
        replace();
        expect((await collectNow(store)).deletedBlocks).toBe(1);
        expect(await has(shared, v1, v2)).toEqual([true, false, true]);
    });

    it("a block held while collect() reads it, before it is deleted, is kept with its whole DAG", async () => {
        const a = await leaf("a");
        const root = await node("root", [a]);
        await putAll(store, a, root);
        const get = child.get.bind(child);
        const reads: string[] = [];
        vi.spyOn(child, "get").mockImplementation(function (cid, options) {
            reads.push(cid.toString());
            store.hold({ owner: "x", cid: root.cid });
            return get(cid, options);
        });
        expect((await collectNow(store)).deletedBlocks).toBe(0);
        expect(reads).toEqual([root.cid.toString()]); // it was about to go
        expect(await has(root, a)).toEqual([true, true]);
    });

    it("a block written while its file is being deleted is there afterwards", async () => {
        const a = await leaf("a");
        await putAll(store, a);
        const remove = child.delete.bind(child);
        let put: Promise<unknown> | undefined;
        vi.spyOn(child, "delete").mockImplementation(async (cid) => {
            expect(() => store.hold({ owner: "x", cid: a.cid })).toThrow(BlockNotStoredError); // too late for a hold
            put ??= store.put(a.cid, a.bytes);
            await new Promise((resolve) => setTimeout(resolve, 20));
            await remove(cid);
        });
        expect((await collectNow(store)).deletedBlocks).toBe(1);
        await put;
        expect(await has(a)).toEqual([true]);
        store.hold({ owner: "x", cid: a.cid });
        expect(store.stats()).toEqual({ blocks: 1, holds: 1, unreferencedBlocks: 0 });
    });

    it("a background index write that fails is reported, kept, and written later", async () => {
        const db = new Database(":memory:");
        const onError = vi.fn();
        const failing = new RefCountedBlockstore({ blockstore: child, index: db, onError });
        const block = await leaf("disk full");
        db.pragma("query_only = ON");
        await failing.put(block.cid, block.bytes);
        await vi.waitFor(() => expect(onError).toHaveBeenCalledOnce());
        db.pragma("query_only = OFF");
        failing.hold({ owner: "x", cid: block.cid });
        expect(failing.stats().blocks).toBe(1);
        await failing.close();
        expect(db.open).toBe(true); // the caller's
        db.close();
    });

    it("is a blockstore Helia runs on", async () => {
        const helia = createHeliaLight({ blockstore: store });
        await helia.start();
        const block = await leaf("through helia");
        await helia.blockstore.put(block.cid, block.bytes);
        store.hold({ owner: "x", cid: block.cid });
        await collectNow(store);
        const chunks: Uint8Array[] = [];
        for await (const chunk of helia.blockstore.get(block.cid)) chunks.push(chunk);
        expect(Buffer.concat(chunks).toString()).toBe("through helia");
        await helia.stop();
    });
});

describe("on disk", () => {
    let dir: string;
    beforeEach(() => {
        dir = fs.mkdtempSync(path.join(os.tmpdir(), "refcounted-blockstore-"));
    });
    afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));
    const open = async () => {
        const child = new FsBlockstore(path.join(dir, "blocks"));
        await child.open();
        return { child, store: new RefCountedBlockstore({ blockstore: child, index: path.join(dir, "index.sqlite") }) };
    };

    it("remembers holds, counts and the running delay across a restart", async () => {
        const shared = await leaf("shared");
        const [a, b] = [await node("a", [shared]), await node("b", [shared])];
        let { store, child } = await open();
        await putAll(store, shared, a, b);
        store.hold({ owner: "x", cid: a.cid });
        store.hold({ owner: "x", cid: b.cid });
        const released = now() + 1000;
        store.release({ owner: "x", cid: a.cid, now: released });
        await store.close();
        await child.close();
        ({ store, child } = await open());
        expect((await store.collect({ now: released + DEFAULT_DELETE_DELAY_MS - 1 })).deletedBlocks).toBe(0);
        expect((await store.collect({ now: released + DEFAULT_DELETE_DELAY_MS })).deletedBlocks).toBe(1);
        expect([await store.has(a.cid), await store.has(b.cid), await store.has(shared.cid)]).toEqual([false, true, true]);
        await store.close();
        await child.close();
    });

    it("repair() takes in files a crash left behind, notices lost ones, and recounts", async () => {
        const [a, orphan, lost] = [await leaf("a"), await leaf("orphan"), await leaf("lost")];
        const root = await node("root", [a, lost]);
        const { store, child } = await open();
        await putAll(store, a, lost, root);
        store.hold({ owner: "x", cid: root.cid });
        await child.put(orphan.cid, orphan.bytes); // written, and the process died before it was indexed
        await child.delete(lost.cid); // somebody deleted the file
        await store.close();
        const db = new Database(path.join(dir, "index.sqlite"));
        db.exec("UPDATE rcb_blocks SET refs = 7 WHERE refs > 0"); // and the counts are wrong
        db.close();

        const again = new RefCountedBlockstore({ blockstore: child, index: path.join(dir, "index.sqlite") });
        expect(await again.repair()).toEqual({ blocks: 3, unknownBlocks: 1, lostBlocks: 1 });
        expect((await collectNow(again)).deletedBlocks).toBe(1);
        expect([await child.has(orphan.cid), await child.has(a.cid), await child.has(root.cid)]).toEqual([false, true, true]);
        await putAll(again, lost); // put back: root still links to it
        again.release({ owner: "x", cid: root.cid });
        expect((await collectNow(again)).deletedBlocks).toBe(3);
        expect(again.stats()).toEqual({ blocks: 0, holds: 0, unreferencedBlocks: 0 });
        await again.close();
        await child.close();
    });
});
