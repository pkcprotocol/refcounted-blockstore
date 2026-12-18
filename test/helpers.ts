import * as dagPb from "@ipld/dag-pb";
import { CID } from "multiformats/cid";
import * as raw from "multiformats/codecs/raw";
import { sha256 } from "multiformats/hashes/sha2";
import type { Blockstore } from "interface-blockstore";

export type Block = { cid: CID; bytes: Uint8Array };

export async function leaf(text: string): Promise<Block> {
    const bytes = new TextEncoder().encode(text);
    return { cid: CID.createV1(raw.code, await sha256.digest(bytes)), bytes };
}

export async function node(name: string, children: Block[]): Promise<Block> {
    const bytes = dagPb.encode(
        dagPb.prepare({ Data: new TextEncoder().encode(name), Links: children.map((child, i) => ({ Name: String(i), Hash: child.cid })) })
    );
    return { cid: CID.createV1(dagPb.code, await sha256.digest(bytes)), bytes };
}

export async function putAll(store: Blockstore, ...blocks: Block[]): Promise<void> {
    for (const { cid, bytes } of blocks) await store.put(cid, bytes);
}
