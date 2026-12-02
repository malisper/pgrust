---
name: pgrust-build
description: >-
  Build pgrust from this repository with the Rust toolchain and RE2, produce
  postgres/initdb binaries and the staged share tree, and start a cluster from
  target/release. Use when compiling from source, debugging build failures,
  setting PGRUST_BUILD_ID, or comparing release vs dist profiles.
---

# Build pgrust from source

Primary references: repository `README.md` (Building from source),
`rust-toolchain.toml` (pins Rust **1.96.0** + rustfmt/clippy), and
`postgres-reference.lock` (PostgreSQL **18.6** reference pin).

## Prerequisites

- Rust via [rustup](https://rustup.rs). Opening the repo makes rustup fetch the
  pinned toolchain from `rust-toolchain.toml`.
- RE2 (`libre2`):
  - Debian/Ubuntu: `sudo apt-get install -y build-essential pkg-config libre2-dev`
  - macOS: `brew install re2 pkg-config`

Release builds refuse to compile without RE2; the fallback regex engine is much
slower on regex-heavy workloads.

## Build

From the repository root:

```bash
cargo build --release --locked -p main_main -p initdb
```

Outputs:

| Artifact | Path |
| --- | --- |
| Server | `target/release/postgres` |
| initdb | `target/release/initdb` |
| Share tree | `target/release/share/` (`postgres.bki`, setup SQL, timezone, tsearch, extensions, …) |

No C PostgreSQL install is required to create or run a cluster.

Optional:

- `PGRUST_BUILD_ID` at build time sets the id shown in `select version()`.
  In a git checkout the short commit is used by default.
- Published binaries use `--profile dist` (fat LTO): faster binary, much longer
  compile. Prefer `--release` for local development.
- System tzdata instead of the bundled tree: build with
  `PGRUST_SYSTEM_TZDATA=/usr/share/zoneinfo`. Runtime overrides remain
  `PGRUST_TZDIR` and `PGRUST_PGSHAREDIR`.

`postgres --version` → `pgrust 0.4-beta (PostgreSQL 18.6 compatible)`.
`postgres -V` → `postgres (PostgreSQL) 18.6` (what `pg_ctl` / `initdb` /
`pg_upgrade` style checks expect).

## Run the built server

```bash
DATA_DIR=$(mktemp -d) &&
echo "DATA_DIR=$DATA_DIR" &&
target/release/initdb -D "$DATA_DIR" --no-locale --encoding UTF8 -U postgres &&
ulimit -s 65520 &&
RUST_MIN_STACK=33554432 target/release/postgres -D "$DATA_DIR" \
  -k "$DATA_DIR" -p 5432 \
  -c listen_addresses= \
  -c io_method=sync \
  -c max_stack_depth=60000
```

`mktemp -d` gives a fresh data directory (so a failed `initdb` cannot leave
you on an old `/tmp/pgrust-data` cluster), and `-k "$DATA_DIR"` keeps the
Unix socket private under that mode-0700 directory instead of world-writable
`/tmp`. A UTF-8 data directory created by stock PostgreSQL 18 `initdb` still
works (same on-disk format). UTF-8 is the only server encoding for v0.4-beta.

Check `ulimit -Hs` first: if the hard stack limit is below 65520 KiB,
`ulimit -s 65520` fails and the `&&` chain never starts the server. Raise the
hard limit (e.g. `limits.conf`, or a shell started with a higher limit), or
use a lower `ulimit -s` with a matching `max_stack_depth` kept safely below
it (README uses 65520 / 60000; leave roughly 1+ MB of headroom).

## PostgreSQL reference tree

`scripts/pg-reference.sh` materializes `crates/postgres-<version>-reference`
from the pin in `postgres-reference.lock` (tracked on this branch; not a
Cargo member). When that path is already a tracked git tree, the script
reuses it as-is — check `git diff --quiet HEAD -- crates/postgres-*-reference`
(against HEAD, not just the index) before treating it as pristine. Do not
edit that tree; overlays live under `scripts/pg-reference/` and `regress/`.
See `scripts/pg-reference/README.md`.

## PGO training corpus (optional)

Published Linux binaries are profile-guided. The public training corpus and
overlap lint live under `benchmarks/pgo/` (see skill `pgrust-test-bench`).
There is no local PGO rebuild script in this tree. Do not treat PGO training
SQL as the published benchmark vector.

## Agent checklist

1. Confirm RE2 and the pinned Rust toolchain before diagnosing link errors.
2. Build `-p main_main -p initdb` with `--locked` unless the user overrides.
3. Start the server with the same stack/GUC flags as the README quickstart.
4. For install-only workflows, prefer skill `pgrust-install-run`.
