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
  --solver kissat --harness islegal_len1 --exact )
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

Harnesses run **serially** (memory protocol). Scoreboard on stdout;
`suite-results.tsv` for machine-readable rows. Rules: prove shipped code
(path-deps), vendor C verbatim with documented shims, treat divergences as
deliverables (reproduce on real C Postgres, adjudicate).

## Reference tree and regress

```bash
# Materialize pristine PostgreSQL sources at the locked tag (18.6 / REL_18_6)
./scripts/pg-reference.sh
```

- Tree path: `crates/postgres-<version>-reference` (gitignored).
- Do not edit it; overlays belong in `scripts/pg-reference/` and `regress/`.
- Default regress corpus for tooling such as `scripts/pg-regress-fast.sh` is
  the reference `src/test/regress` (see `scripts/pg-reference/README.md`).
  Confirm the script exists on the branch before invoking it.

## Benchmarks and PGO

Public tree currently focuses on the **PGO training corpus** under
`benchmarks/pgo/` (and `benchmarks/build-pgo.sh` for a local PGO rebuild).
That corpus is deliberately **not** the published measurement vector:

- Lint refuses training statements that match published ClickBench / TPC-H /
  TPC-DS / OLTP skeletons (`denylist/`, `lint-training-overlap.sh`).
- When quoting speedups (e.g. README ClickBench up to ~1,600× vs PostgreSQL on
  `c8g.4xlarge` with pgrcolumnar), state cold runs / instance type from the
  README and never train PGO on the measurement SQL.

Local PGO rebuild outline:

```bash
# See benchmarks/pgo/README.md and benchmarks/build-pgo.sh
./benchmarks/build-pgo.sh
```

`pgo-train.sh` expands the corpus via `gen-corpus.sh`, trains on a fresh
`initdb` cluster, and logs `PGO-CORPUS sha256=...`.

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
