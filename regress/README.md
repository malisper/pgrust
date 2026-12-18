# Regression and Isolation Test Suites

This directory documents how `pgrust` organizes and runs the upstream PostgreSQL SQL regression and isolation test suites, along with pgrust-specific isolation overlays.

## Purpose

- **SQL regression suite** ([`crates/postgres-18.6-reference/src/test/regress/`](../crates/postgres-18.6-reference/src/test/regress/)): Exercises SQL syntax, DDL/DML, built-in types and functions, planner/executor semantics, and compatibility against upstream PostgreSQL expected outputs.
- **Isolation suite** ([`crates/postgres-18.6-reference/src/test/isolation/`](../crates/postgres-18.6-reference/src/test/isolation/) + [`regress/isolation-overlay/`](isolation-overlay/README.md)): Exercises concurrent transactions, MVCC visibility, locking, deadlocks, and EvalPlanQual (EPQ) behavior.

## PostgreSQL Reference Version (18.6 vs. 18.3)

`pgrust` currently targets **PostgreSQL 18.6** (`REL_18_6`), pinned in [`postgres-reference.lock`](../postgres-reference.lock):

- `version=18.6`
- `tag=REL_18_6`
- `url=https://github.com/postgres/postgres/archive/refs/tags/REL_18_6.tar.gz`

Earlier `v0.3.x` checkouts referenced PostgreSQL 18.3 (see [`scripts/pg-reference/README.md`](../scripts/pg-reference/README.md): vendored in git from 2026-08-21 as 18.3 and updated to 18.6 on 2026-09-01). Issue #65 was opened against that `v0.3.x` state; on `main` (`v0.4-beta`), both `pgrust` (`select version()` / `postgres -V`) and the reference test corpus are on **18.6**.

## Prerequisites

1. **Build `pgrust` from source** (`postgres` and `initdb`; `psql` is also in [`crates/bin/psql/`](../crates/bin/psql/)):
   See [Building from source](../README.md#building-from-source) for toolchain and `libre2-dev` / `re2` requirements:

   ```bash
   cargo build --release --locked -p main_main -p initdb
   ```

2. **Upstream `pg_regress` / `pg_isolation_regress` / `isolationtester`**:
   `pgrust` does not ship `pg_regress` or `pg_isolation_regress` binaries in `crates/bin/` or release tarballs. You need them from a PostgreSQL 18.6 installation or built from a **copied** upstream source tree (see below — do not build inside `crates/postgres-18.6-reference/` in place).

3. **Shell utilities** (only needed if fetching the reference tarball via `scripts/pg-reference.sh`): `bash`, `curl` or `wget`, `shasum`, and `tar`.

## Obtaining and Locating the Reference Corpus

On `main`, `crates/postgres-18.6-reference/` is tracked directly in git (see [`.gitignore`](../.gitignore)), so a fresh clone already includes:

- [`crates/postgres-18.6-reference/src/test/regress/`](../crates/postgres-18.6-reference/src/test/regress/) (`233` `.sql` files in `sql/`, `265` `.out` files in `expected/`, `parallel_schedule`)
- [`crates/postgres-18.6-reference/src/test/isolation/`](../crates/postgres-18.6-reference/src/test/isolation/) (`specs/`, `expected/`, `isolation_schedule`)

On branches where `crates/postgres-18.6-reference/` is not tracked, [`scripts/pg-reference.sh`](../scripts/pg-reference.sh) fetches the tarball pinned in [`postgres-reference.lock`](../postgres-reference.lock), verifies its SHA-256 checksum, caches the tarball in `$PGRUST_REFERENCE_CACHE` (default `~/.cache/pgrust`), extracts it to `crates/postgres-18.6-reference/`, and appends [`scripts/pg-reference/postgresql.conf.sample.pgrust`](../scripts/pg-reference/postgresql.conf.sample.pgrust) to `src/backend/utils/misc/postgresql.conf.sample`:

```bash
# Check whether crates/postgres-18.6-reference is present and up to date (never downloads)
scripts/pg-reference.sh --check

# Ensure the reference tree is present and print its path
scripts/pg-reference.sh
```

> **Note:** Per [`scripts/pg-reference/README.md`](../scripts/pg-reference/README.md), do not edit or build inside `crates/postgres-18.6-reference/` in place. Copy it to a separate directory if you need to compile `pg_regress` or `pg_isolation_regress` from it.

## In-Process `regress` Library Support

PostgreSQL's regression test C library (`regress.c`) is ported in-process in [`crates/backend/test_regress/src/lib.rs`](../crates/backend/test_regress/src/lib.rs) (`regress_lib`) and registered under the `dfmgr` key `regress`. No external `regress.so` shared library is required when running against `pgrust`.

## Running the SQL Regression Suite

`pgrust` does not ship an automated `pg_regress` wrapper script in `scripts/` (the `scripts/pg-regress-fast.sh` referenced in [`scripts/pg-reference/README.md`](../scripts/pg-reference/README.md) is not present in this repository).

To run the upstream suite manually against a `pgrust` server built from source:

1. Initialize and start `pgrust` (exact commands from [Building from source](../README.md#building-from-source)):

   ```bash
   target/release/initdb -D /tmp/pgrust-data --no-locale --encoding UTF8 -U postgres
   ulimit -s 65520
   RUST_MIN_STACK=33554432 target/release/postgres -D /tmp/pgrust-data \
     -k /tmp -p 5432 -c listen_addresses= -c io_method=sync -c max_stack_depth=60000
   ```

2. Run `pg_regress` against the running server *(unverified in this environment; requires a separately built or installed PostgreSQL 18.6 `pg_regress` binary)*:

   ```bash
   pg_regress \
     --use-existing \
     --host=/tmp \
     --port=5432 \
     --user=postgres \
     --inputdir=crates/postgres-18.6-reference/src/test/regress \
     --schedule=crates/postgres-18.6-reference/src/test/regress/parallel_schedule
   ```

## Running the Isolation Suite (with Overlay)

[`regress/isolation-overlay/`](isolation-overlay/README.md) adds `444` spec files (`specs/*.spec`), `407` expected output files (`expected/*.out`), and [`schedule.extra`](isolation-overlay/schedule.extra) on top of the upstream isolation suite. (The `scripts/lane-epq-inc1-e2e.sh` helper mentioned in `schedule.extra` is not shipped in this repository.)

Per [`regress/isolation-overlay/README.md`](isolation-overlay/README.md), build a shadow copy of the isolation directory before running:

```bash
# 1. Create a shadow copy without modifying crates/postgres-18.6-reference/
rm -rf /tmp/pgrust-isolation
cp -r crates/postgres-18.6-reference/src/test/isolation /tmp/pgrust-isolation

# 2. Layer the pgrust isolation overlay onto the shadow copy
cp regress/isolation-overlay/specs/*.spec /tmp/pgrust-isolation/specs/
cp regress/isolation-overlay/expected/*.out /tmp/pgrust-isolation/expected/
cat regress/isolation-overlay/schedule.extra >> /tmp/pgrust-isolation/isolation_schedule
```

Then run `pg_isolation_regress` against the running `pgrust` server *(unverified in this environment; requires separately built or installed `pg_isolation_regress` and `isolationtester` binaries)*:

```bash
pg_isolation_regress \
  --use-existing \
  --host=/tmp \
  --port=5432 \
  --user=postgres \
  --inputdir=/tmp/pgrust-isolation \
  --schedule=/tmp/pgrust-isolation/isolation_schedule
```

## Verifying Results and Known Limitations

- `pg_regress` and `pg_isolation_regress` compare query output against `expected/*.out`, exit `0` when all scheduled tests pass, and write mismatches to `regression.diffs` in the working directory.
- **Accepted isolation divergence:** [`regress/isolation-overlay/expected/deadlock-parallel.out`](isolation-overlay/expected/deadlock-parallel.out) replaces the upstream expected output because Gravity's planner does not build `Gather` / launch PostgreSQL parallel workers (see [`regress/isolation-overlay/README.md`](isolation-overlay/README.md) for details).
- **Missing internal runner scripts:** [`scripts/pg-reference/README.md`](../scripts/pg-reference/README.md) mentions `scripts/pg-regress-fast.sh`, and [`regress/isolation-overlay/schedule.extra`](isolation-overlay/schedule.extra) mentions `scripts/lane-epq-inc1-e2e.sh`. Neither script is included in this repository.

## Historical Note: The `46,066/46,066` Regression Badge

Earlier `v0.3.x` releases advertised `"46,066/46,066"` in `README.md`, referencing [the v0.3 blog post](https://malisper.me/pgrust-passes-100-of-postgresqls-regression-tests/) and using `regress/overlay/` plus `fixtures/pg-regress/` against PostgreSQL 18.3 before the upstream reference tree was added to git.

In `v0.4-beta`, the `46,066/46,066` badge, `regress/overlay/`, and `fixtures/pg-regress/` were removed from the repository, and the reference corpus moved to PostgreSQL 18.6. That `46,066/46,066` figure is therefore **historical** to `v0.3.x` and is not directly reproducible on `v0.4-beta` `main`.

## Troubleshooting

- **`crates/postgres-18.6-reference` missing or stale on a branch:** Run `scripts/pg-reference.sh` (or `scripts/pg-reference.sh --check` to verify without downloading).
- **Port 5432 already in use (`FATAL: lock file "/tmp/.s.PGSQL.5432.lock" already exists`):** Start `pgrust` on another port (e.g., `-p 5433`) and pass `--port=5433` to `pg_regress` / `pg_isolation_regress`.
- **Missing timezone/share files (`could not open directory "/usr/local/pgsql/share/timezone"`):** Keep `target/release/share/` alongside `target/release/postgres`, or set `PGRUST_PGSHAREDIR` and `PGRUST_TZDIR` (see [Stopping, restarting, cleaning up](../README.md#stopping-restarting-cleaning-up)).
- **Stack overflow during complex queries:** Ensure `ulimit -s 65520`, `RUST_MIN_STACK=33554432`, and `-c max_stack_depth=60000` are set when starting `postgres`, as shown in [Building from source](../README.md#building-from-source).
