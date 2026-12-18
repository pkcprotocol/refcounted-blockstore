# @pkcprotocol/refcounted-blockstore

An IPFS blockstore for [Helia](https://github.com/ipfs/helia) that knows which of its blocks are still needed, and deletes the others. For nodes that publish new versions of the same data all the time, such as a [pkc-js](https://github.com/pkcprotocol/pkc-js) community host, whose disk would otherwise only fill up.

It wraps another blockstore (the bytes) and keeps its counts in SQLite, so it runs in Node.

## Usage

```sh
npm install --save-exact @pkcprotocol/refcounted-blockstore
```

```ts
import { FsBlockstore } from "blockstore-fs";
import { createHelia } from "helia";
import { RefCountedBlockstore } from "@pkcprotocol/refcounted-blockstore";

const blocks = new FsBlockstore("data/blocks");
await blocks.open();
const store = new RefCountedBlockstore({
    blockstore: blocks,
    index: "data/blocks.sqlite",
    deleteDelayMs: 60 * 60 * 1000 // the default, an hour
});
const helia = await createHelia({ blockstore: store });

// Store a DAG, then hold its root. Everything under it is kept too
store.hold({ owner: "my-community", cid: root });

// A new version: what both versions share stays
store.atomically(() => {
    store.hold({ owner: "my-community", cid: newRoot });
    store.release({ owner: "my-community", cid: root });
});

// Now and then: delete what nothing has needed for an hour
await store.collect();
```

## How it works

A block is needed while something refers to it: an **owner** that holds it, or a stored block that links to it. Each block's references are counted as they come and go, so:

- holding a root keeps its whole DAG, without walking it
- a block two DAGs share stays until both are gone
- storing a new version of a large DAG costs only the blocks that changed
- `collect()` looks only at blocks that nothing needs, never at the whole store

**Owners** are any strings, one for each thing that keeps data on a shared node (a community, a seeder). They never affect each other's blocks. Holding a block twice as the same owner is the same as once.

**The delay.** A block is deleted only when nothing has needed it for `deleteDelayMs`, so a reader part way through an old version can finish. Set it per store, or per call with `collect({ deleteDelayMs })`. It also protects a DAG that is being stored: blocks nothing refers to yet are unneeded blocks like any other, so store a DAG and hold its root within the delay.

**Crashes.** Holds and counts change together in one transaction. A crash can leave a file behind that the index does not know, never the reverse. `repair()` takes those in and counts everything again.

## API

| | |
|---|---|
| `hold({ owner, cid })` | Keeps a stored block and everything under it. Throws `BlockNotStoredError` when it is not stored |
| `release({ owner, cid })` | Lets go of it. False when `owner` did not hold it |
| `releaseAll({ owner })` | Lets go of everything an owner holds |
| `atomically(run)` | Several holds and releases as one change |
| `isHeld`, `holds`, `isReferenced`, `referencedBlocks`, `stats` | What is held, needed and stored. None of them reads a block |
| `collect({ deleteDelayMs?, maxBlocks?, signal? })` | Deletes the blocks that are due |
| `delete(cid)` | Deletes a block now, even a needed one: for content that must go |
| `repair()` | Counts everything again. Reads every block, and nothing else may use the store meanwhile |
| `close()` | Closes the index. The wrapped blockstore is yours to close |

It is also a normal `Blockstore` (`put`, `get`, `has`, ...).

`raw` and `dag-pb` (UnixFS) links are understood. For other codecs pass `links: ({ cid, bytes }) => CID[]`; storing a block of an unknown codec throws.

One process at a time may use a store.

## Why not Helia's pins

`helia.pins` walks the whole DAG to pin and to unpin it. `helia.gc()` goes through every block of the store, looks each one up, and holds a write lock meanwhile. They also have no owners. Up to at least Helia 7.2.1, `gc()` can delete a block that is still pinned ([ipfs/helia#1189](https://github.com/ipfs/helia/issues/1189)).
