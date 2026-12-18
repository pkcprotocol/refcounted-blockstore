// What the counting costs next to a plain FsBlockstore, and what a collection costs: node bench/bench.mjs [blocks]
import fs from "node:fs";
import path from "node:path";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { FsBlockstore } from "blockstore-fs";
import * as dagPb from "@ipld/dag-pb";
import { CID } from "multiformats/cid";
import { sha256 } from "multiformats/hashes/sha2";
import { RefCountedBlockstore } from "../dist/index.js";

const count = Number(process.argv[2] ?? 60_000);
const perFolder = 250;
const dir = path.resolve(".tmp/bench");
fs.rmSync(dir, { recursive: true, force: true });
const make = async (name, links = []) => {
    const bytes = dagPb.encode(dagPb.prepare({ Data: new TextEncoder().encode(name.padEnd(600, ".")), Links: links.map((Hash, i) => ({ Name: String(i), Hash })) }));
    return { cid: CID.createV0(await sha256.digest(bytes)), bytes };
};
const files = await Promise.all(Array.from({ length: count }, (_, i) => make(`file ${i}`)));
const timed = async (run) => {
    const loop = monitorEventLoopDelay({ resolution: 10 });
    loop.enable();
    const t0 = performance.now();
    const result = await run();
    loop.disable();
    return { ms: Math.round(performance.now() - t0), loopP99Ms: Math.round(loop.percentile(99) / 1e6), ...(result ?? {}) };
};
const row = (what, r) => console.log(what.padEnd(58), JSON.stringify(r));

const plain = new FsBlockstore(path.join(dir, "plain"));
await plain.open();
row(`put ${count} blocks, FsBlockstore`, await timed(async () => { for (const { cid, bytes } of files) await plain.put(cid, bytes); }));

const child = new FsBlockstore(path.join(dir, "counted"));
await child.open();
const store = new RefCountedBlockstore({ blockstore: child, index: path.join(dir, "index.sqlite"), deleteDelayMs: 0 });
row(`put ${count} blocks, counted`, await timed(async () => { for (const { cid, bytes } of files) await store.put(cid, bytes); }));

// A folder tree of the files, as a community's CommentUpdates are: each version changes one file
const folders = [];
for (let i = 0; i < count; i += perFolder) folders.push(files.slice(i, i + perFolder).map((f) => f.cid));
const folderBlocks = await Promise.all(folders.map((links, i) => make(`folder ${i}`, links)));
let root = await make("root", folderBlocks.map((f) => f.cid));
for (const block of [...folderBlocks, root]) await store.put(block.cid, block.bytes);
store.hold({ owner: "community", cid: root.cid });
const versions = 1000;
row(`${versions} new versions of a tree of ${count} files, 1 changed each`, await timed(async () => {
    for (let v = 0; v < versions; v++) {
        const i = v % folders.length;
        const file = await make(`version ${v}`);
        folders[i][0] = file.cid;
        const folder = await make(`folder ${i}`, folders[i]);
        folderBlocks[i] = folder;
        const next = await make("root", folderBlocks.map((f) => f.cid));
        for (const block of [file, folder, next]) await store.put(block.cid, block.bytes);
        store.atomically(() => {
            store.hold({ owner: "community", cid: next.cid });
            store.release({ owner: "community", cid: root.cid });
        });
        root = next;
    }
}));
row("collect the old versions", await timed(() => store.collect({ now: Date.now() + 1 })));
row("collect with nothing to do", await timed(() => store.collect({ now: Date.now() + 1 })));
store.releaseAll({ owner: "community" });
row("collect everything", await timed(() => store.collect({ now: Date.now() + 1 })));
console.log(JSON.stringify(store.stats()));
await store.close();
fs.rmSync(dir, { recursive: true, force: true });
