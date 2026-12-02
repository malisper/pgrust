---
name: pgrust-test-bench
description: >-
  Run and interpret pgrust verification and performance workflows: Kani proofs
  in proofs/, suite lints, PostgreSQL reference/regress overlays, PGO training
  corpus under benchmarks/pgo/, and how published ClickBench-style comparisons
  relate to training. Use when testing, benchmarking, or comparing pgrust with
  PostgreSQL for correctness or speed.
---

# Tests, proofs, and benchmarks

Primary references: `README.md` (Testing, Performance), `proofs/README.md`,
`benchmarks/pgo/README.md`, `scripts/pg-reference/README.md`,
`regress/isolation-overlay/README.md`, `docs/conformance/`, `docs/fuzzing/`.

## Correctness strategy (what “tested” means here)

pgrust’s trust story is multi-layered:

1. **Formal / dual-execution proofs** (`proofs/`) — Kani/CBMC harnesses that
   compile shipped Rust and vendored PostgreSQL C together and prove equal
   outputs on bounded domains. Ledger: `proofs/USER_FACING_FUNCTIONS.tsv`.
2. **Simulation / differential fuzzing** — Antithesis engagement and aggressive
   differential fuzzing vs Postgres (see README Testing).
3. **Regression overlays** — `regress/` keyed to the pinned reference regress
   corpus from `scripts/pg-reference.sh` / `postgres-reference.lock`.

Do not equate “green unit tests” alone with full Postgres fidelity. Prefer the
ledger and suite runners when answering “is function X proven?”

## Running proofs

Prerequisites: [cargo-kani](https://model-checking.github.io/kani/install-guide.html)
and a C toolchain. Campaign historically used Kani 0.67.

One harness (each block starts from the repo root):

```bash
( cd proofs/utf8 && cargo kani -Z c-ffi --c-lib c/pg_wchar.c --c-lib c/pg_wchar_kernels.c \
  --solver kissat --harness proofs::islegal_len1 --exact )
```

Exact flags live in the `flags` column of `proofs/SUITE.tsv`. Many families
ship `run-all.sh`.

Whole suite:

```bash
( cd proofs && ./run-suite.sh per-commit )      # <10s greens + must-fail controls
( cd proofs && ./run-suite.sh release-gate )    # + 10–30s harnesses
( cd proofs && ./run-suite.sh all )             # every GATING row incl. calibration
( cd proofs && ./run-suite.sh measure )         # dark-harness sweep (non-gating)
```

Manifest checks (run after editing `SUITE.tsv`):

```bash
( cd proofs && ./lint-suite-rows.py )
( cd proofs && ./check-suite-names.py )         # optional --cache DIR
```

Harnesses run **serially** (memory protocol in `proofs/run-suite.sh`):
exactly one kani/cbmc solve at a time, with a 6 GiB RSS watchdog. Do **not**
start the suite while another Kani job is already live on the host — the
runner's memory budget assumes host-wide exclusivity, not just in-suite
serialism. Scoreboard on stdout; `suite-results.tsv` for machine-readable
rows. Rules: prove shipped code (path-deps), vendor C verbatim with
documented shims, treat divergences as deliverables (reproduce on real C
Postgres, adjudicate).

## Reference tree and regress

```bash
# Ensure PostgreSQL sources at the locked tag (18.6 / REL_18_6)
./scripts/pg-reference.sh
```

- Tree path: `crates/postgres-<version>-reference` (tracked on this branch).
- When the path is already a tracked git tree, `pg-reference.sh` reuses it
  without restoring or verifying contents. Before relying on it, confirm there
  are no local edits: `git status -- crates/postgres-*-reference` and
  `git diff --quiet HEAD -- crates/postgres-*-reference`.
- Do not edit it; overlays belong in `scripts/pg-reference/` and `regress/`.
- Overlays under `regress/` (e.g. `regress/isolation-overlay/`) are keyed to
  the reference isolation / `src/test/regress` trees. For a runnable local
  correctness suite in this repo, use `proofs/run-suite.sh` (see above).

## Benchmarks and PGO

Public tree currently focuses on the **PGO training corpus** under
`benchmarks/pgo/` (no local PGO rebuild script ships in this tree). That
corpus is deliberately **not** the published measurement vector:

- `lint-training-overlap.sh` enforces exact-form non-overlap in all training
  files, including `oltp-*`: (a) via `-- pgo-lint: exact-sha256` hash matches
  for TPC-H / TPC-DS, and (b) via direct canonical-form matches against
  plain-text denylist statements such as the OLTP templates. The analytical
  denylist is skeletons only (no exact hashes), so even a verbatim analytical
  benchmark query in an `oltp-*` file produces only a `NOTE`, not an
  exact-form failure. Column-blind skeleton matches fail as `NEAR-COPY` in
  non-`oltp-*` files; the same matches in `oltp-*` are `NOTE` lines and do
  not fail the lint (`benchmarks/pgo/README.md`, "The column-blind guard").
- When quoting speedups (e.g. README ClickBench up to ~1,600× vs PostgreSQL on
  `c8g.4xlarge` with pgrcolumnar), state cold runs / instance type from the
  README and never train PGO on the measurement SQL.

Supported local corpus checks:

```bash
# Lint the checked-in corpus (see benchmarks/pgo/README.md)
benchmarks/pgo/lint-training-overlap.sh
# Expand into the files a profile run would consume (also re-lints)
benchmarks/pgo/gen-corpus.sh /tmp/pgo-corpus
```

## Comparing performance with Postgres

1. Same hardware class and cold/warm protocol as the claim you cite.
2. Prefer `pgrcolumnar` tables for analytics comparisons called out in the
   README; heap-only comparisons answer a different question.
3. Keep correctness comparison (skill `pgrust-postgres-compat`) separate from
   throughput claims.
4. For engine-level writeups, see linked posts from the README Performance /
   Writing sections.

## Agent checklist

1. For “is X equivalent to Postgres?”, check `proofs/USER_FACING_FUNCTIONS.tsv`
   before inventing a test plan.
2. Run `lint-suite-rows.py` before large proof suite runs after manifest edits.
3. Never copy published benchmark SQL into `benchmarks/pgo/corpus/`.
4. Fetch the reference tree with `scripts/pg-reference.sh` before relying on
   `crates/postgres-*-reference/` paths.
