import { MemoryBlockstore } from "blockstore-core";
import { describe, expect, it } from "vitest";
import { RefCountedBlockstore } from "../src/index.js";
import { leaf, node, type Block } from "./helpers.js";

// Random puts, holds, releases, purges and collections over DAGs that share blocks, checked after every collection against
// the plain definition: a block is there exactly when something stored or an owner reaches it through stored blocks.

function random(seed: number): () => number {
    return () => {
        seed = (seed + 0x6d2b79f5) | 0;
        let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

describe("against a model", () => {
    it.each(Array.from({ length: 40 }, (_, seed) => seed))("seed %i", async (seed) => {
        const next = random(seed);
        const pick = <T>(items: T[]): T => items[Math.floor(next() * items.length)]!;
        const child = new MemoryBlockstore();
        const store = new RefCountedBlockstore({ blockstore: child, index: ":memory:", deleteDelayMs: 0 });

        const blocks: Block[] = await Promise.all(Array.from({ length: 12 }, (_, i) => leaf(`leaf ${i}`)));
        const childrenOf = new Map<string, Block[]>(blocks.map((block) => [block.cid.toString(), []]));
        for (let i = 0; i < 30; i++) {
            const children = Array.from({ length: 1 + Math.floor(next() * 4) }, () => pick(blocks));
            const block = await node(`node ${i}`, children);
            blocks.push(block);
            childrenOf.set(block.cid.toString(), children);
        }

        const stored = new Set<string>();
        const holds = new Set<string>(); // "owner cid"
        const byCid = new Map(blocks.map((block) => [block.cid.toString(), block]));
        const putDag = async (block: Block): Promise<void> => {
            for (const c of childrenOf.get(block.cid.toString())!) await putDag(c);
            await store.put(block.cid, block.bytes);
            stored.add(block.cid.toString());
        };
        let clock = Date.now();

        for (let step = 0; step < 400; step++) {
            const block = pick(blocks);
            const cid = block.cid.toString();
            const owner = pick(["a", "b", "c"]);
            const action = next();
            if (action < 0.3) await putDag(block);
            else if (action < 0.55) {
                if (stored.has(cid)) {
                    store.hold({ owner, cid: block.cid });
                    holds.add(`${owner} ${cid}`);
                } else expect(() => store.hold({ owner, cid: block.cid })).toThrow();
            } else if (action < 0.85) expect(store.release({ owner, cid: block.cid })).toBe(holds.delete(`${owner} ${cid}`));
            else if (action < 0.88) {
                await store.delete(block.cid);
                stored.delete(cid);
            } else {
                clock = Math.max(clock + 1, Date.now() + 1);
                await store.collect({ now: clock });
                const needed = new Set<string>();
                const visit = (c: string): void => {
                    if (needed.has(c) || !stored.has(c)) return;
                    needed.add(c);
                    for (const grandchild of childrenOf.get(c)!) visit(grandchild.cid.toString());
                };
                for (const hold of holds) visit(hold.split(" ")[1]!);
                for (const c of [...stored]) if (!needed.has(c)) stored.delete(c);
            }
            if (step % 20 === 0 || action >= 0.88) {
                const actual = new Set<string>();
                for (const [c, b] of byCid) if (await child.has(b.cid)) actual.add(c);
                expect(actual).toEqual(stored);
            }
        }

        // Counting everything again finds the counts as they were kept
        const before = store.stats();
        expect(await store.repair()).toEqual({ blocks: stored.size, unknownBlocks: 0, lostBlocks: 0 });
        expect(store.stats()).toEqual(before);
        for (const owner of ["a", "b", "c"]) store.releaseAll({ owner });
        await store.collect({ now: Date.now() + 1 });
        expect(store.stats()).toEqual({ blocks: 0, holds: 0, unreferencedBlocks: 0 });
        await store.close();
    });
});
