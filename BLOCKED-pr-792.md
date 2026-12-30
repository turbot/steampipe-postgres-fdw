## Kind: environment

PR #792, head 746b2db87e40afaa9496778521e6be97f61989c3 (record round, no review verdict yet).

### What is left
`check:build` (`make clean && PATH="$PG14_BIN:$PATH" make`) needs `pg14`. This worker has no
PostgreSQL 14: the `PG14_BIN` probe exits 1, and the `pg_config` on PATH is 18.6. The row is
recorded `unmet`.

### What is done
- `check:unit` passed at the head.
- `show:test` cited; fail-first skipped (not a bug).
- Self-review: 0 blocking, 0 tidy.
- The record is published in the PR body. No commit, no push (Dependabot branch).
- CI "Build and run tests", "Go unit tests" and golangci-lint are green at this head.

### Recommendation
Run the record round on a worker that has PostgreSQL 14, or install it here
(`brew install postgresql@14`). The PR needs no code change. No Dependabot fix mark was posted:
the gap is a missing tool, not the bump.
