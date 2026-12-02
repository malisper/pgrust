---
name: pgrust-postgres-compat
description: >-
  Explain and verify pgrust compatibility with PostgreSQL 18: wire protocol,
  SQL dialect, on-disk format, drivers/ORMs/psql, built-in extensions, columnar
  vs heap, and how to compare behavior with stock Postgres. Use when migrating
  apps, checking extension support, or debugging “works in Postgres but not
  pgrust” (or the reverse).
---

# Postgres compatibility and comparison

Primary references: `README.md` (Status, Extensions, Testing, Implementation),
`crates/README.md` (observable equivalence rule), `crates/postgres-18.6-reference/`
(or the tree produced by `scripts/pg-reference.sh`), and `proofs/`.

## Compatibility promises

pgrust targets **PostgreSQL 18.6** compatibility:

- **Wire protocol** — existing clients and drivers connect unchanged.
- **SQL dialect** — same SQL semantics for user-visible behavior.
- **On-disk format** — a UTF-8 C PostgreSQL 18 data directory can boot under
  pgrust and vice versa (heap / catalog format). v0.4-beta supports only the
  UTF8 server encoding. Columnar (`pgrcolumnar`) is pgrust’s table AM; v0.3
  columnar needs dump/restore into v0.4-beta.
- **Version strings** — `select version()` includes `pgrust`; `postgres -V`
  reports `postgres (PostgreSQL) 18.6` for tooling that checks that line.

**Rule for agents and reviewers** (`crates/README.md`): any *user-visible*
divergence from C PostgreSQL is an issue. Internal architecture (Gravity
executor, threads, memory broker, scheduler) may differ; observable results,
error codes/messages, wire behavior, and crash-recovery semantics must match.

## What is different on purpose

- **Gravity** — vectorized push-based JIT query engine (AArch64, x86-64, WASM).
- **Threads** instead of processes for connections and parallel query; work
  stealing; query scheduler with priorities.
- **Automatic memory manager** — one machine-sized budget for buffer pool,
  columnar caches, and queries; near the limit, cancel the greediest statement
  rather than letting the OS OOM-kill the server.
- **`pgrcolumnar`** — compressed columnar parts, zone maps, delete vectors,
  background compaction, WAL-logged, MVCC snapshots. Register with
  `CREATE ACCESS METHOD pgrcolumnar ...` then `CREATE TABLE ... USING pgrcolumnar`.
  ON CONFLICT / MERGE on columnar are not supported yet in v0.4-beta.
- **jsonb path statistics**, condition/dict/zone caches — pgrust GUCs such as
  `pgrust.jsonb_path_stats`, `pgrust.dict_filter_cache`, `pgrust.zone_store`.

## Extensions

Shipped built-in (install with `CREATE EXTENSION` as usual): pgvector, pg_cron,
pg_stat_statements, pg_trgm, hstore, pgcrypto, postgres_fdw, and most of
contrib.

Does **not** load C extension `.so` binaries built for stock Postgres. Porting
an extension into the Rust tree is the supported path; open an issue for
prioritization. PL/Python, PL/Perl, and PL/Tcl are not supported yet.

## Comparing with stock PostgreSQL

When the user asks to compare or bisect behavior:

1. **Confirm which server you hit.** `select version()` must show `pgrust` or
   stock PostgreSQL explicitly. Same port often hosts the “wrong” server.
2. **Same SQL, same encoding.** v0.4-beta is UTF-8 only. Prefer identical
   `initdb` flags (`--no-locale --encoding UTF8`) when creating fresh clusters.
3. **Heap vs columnar.** Compare heap-to-heap for protocol/SQL fidelity.
   Columnar is for analytics speedups; do not treat columnar-only features as
   Postgres regressions.
4. **Reference source.** Use `postgres-reference.lock` + `scripts/pg-reference.sh`
   for the C tree. When that path is already a tracked git tree, the script
   reuses it without checking contents — local edits pass through, and a
   clean tree from another pin still passes HEAD-only checks. Before
   diffing, resolve the locked path and confirm cleanliness plus lock pin:
   `ref="crates/postgres-$(sed -n 's/^version=//p' postgres-reference.lock)-reference"`,
   then `git status -- "$ref"`, `git diff --quiet HEAD -- "$ref"`, and compare
   `$ref` to a fresh extract of the lock's `url` after verifying the tarball
   against the lock's `sha256=` (expect only the `scripts/pg-reference/`
   overlay diffs). Treat `crates/postgres-*-reference/` as read-only.
5. **Evidence layers** (see skill `pgrust-test-bench`):
   - Kani dual-execution proofs in `proofs/` (`USER_FACING_FUNCTIONS.tsv`)
   - Differential fuzzing / regression overlays under `regress/`
   - Manual side-by-side `psql` sessions against both servers

Example side-by-side check (use a `psql` on `PATH` for both, or
`bin/psql` from an unpacked release tarball for pgrust):

```bash
# Terminal A — pgrust (example port 5432)
psql -h /tmp -p 5432 -U postgres -v VERBOSITY=verbose -c "select 1/3::numeric;"

# Terminal B — stock Postgres (example port 5433)
psql -h /tmp -p 5433 -U postgres -v VERBOSITY=verbose -c "select 1/3::numeric;"
```

Compare results, SQLSTATE, and error text. `-v VERBOSITY=verbose` prints
SQLSTATE on errors; in an interactive session use `\set VERBOSITY verbose`.
For catalog functions under proof, prefer the ledger status over ad-hoc
guesses.

## Agent checklist

1. Never claim C-extension binary compatibility.
2. Treat user-visible mismatches as bugs unless documented as intentional
   (columnar AM, GUCs, unsupported PLs).
3. Always verify `select version()` before diagnosing “incompatibility.”
4. Point deep equivalence work at `proofs/` and the reference tree scripts.
