# Agent instructions for @pkcprotocol/refcounted-blockstore

- Losing a block somebody still needs is the worst this package can do; keeping one too long is cheap. When in doubt, keep.
- The invariant: a block's `refs` is the number of owners holding it plus the number of stored blocks linking to it.
  Whatever changes one side changes the other in the same SQLite transaction. `test/model.test.ts` checks it against a
  plain recomputation over random operations: extend the model when you add an operation.
- Bytes before index when storing, index before bytes when deleting: a crash may leave a file over, never a missing one.
- Never await inside a transaction, and look at a row again after any await before acting on it.
- No pkc-js logic in here.
- Dependencies are pinned to exact versions (no `^` or `~`).
- Run `npm run typecheck` and `npm test` before pushing, and `npm run bench` on a quiet machine after touching the index.
- Commit messages and PR titles follow conventional commits (commitlint), at most 100 characters per line.
- Releases are cut by CI with release-it from conventional commits and published to npm with provenance.
