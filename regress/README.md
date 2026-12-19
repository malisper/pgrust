# Running the PostgreSQL regression suite against pgrust

This file records what a fresh clone contains for running PostgreSQL's
regression and isolation suites against pgrust, and what it does not
contain. See issue #65, which asks how to reproduce the "46,066/46,066"
regression result that the top-level README used to report.

## What is in the repository

- The upstream corpus. `postgres-reference.lock` pins PostgreSQL 18.6
  (tag `REL_18_6`, with the tarball's sha256), and
  `crates/postgres-18.6-reference/` holds that tree.
  `scripts/pg-reference.sh` checks that the tree matches the pin and fetches
  it if it is absent; `scripts/pg-reference.sh --check` only checks.
  - Regression corpus: `crates/postgres-18.6-reference/src/test/regress`
    (`sql/`, `expected/`, `parallel_schedule`). `parallel_schedule` lists
    231 tests.
  - Isolation corpus: `crates/postgres-18.6-reference/src/test/isolation`.
    `isolation_schedule` lists 122 tests.
- `regress/isolation-overlay/`: 444 specs and 407 expected files, plus
  `schedule.extra` (388 tests). Per its README, these are copied onto the
  vendored isolation tree and `schedule.extra` is appended to
  `isolation_schedule`. An `expected/*.out` file here replaces the vendor
  file of the same name, and that README lists each accepted divergence.

## What is missing

Nothing in the repository runs either suite against a pgrust server:

- No script or test invokes the `pg_regress` or `pg_isolation_regress`
  binaries. The runner the README used to name, `scripts/pg-regress-fast.sh`,
  is not in the tree, and neither is `scripts/lane-epq-inc1-e2e.sh`, the
  builder that `regress/isolation-overlay/schedule.extra` says produces the
  combined isolation schedule. (Some `crates/gravity` tests use plan
  fixtures taken from regression statements, such as
  `crates/gravity/decompose/tests/core_regress_histogram.rs`; they check
  plan decomposition, not query results.)
- `docs/conformance/README.md` and `docs/conformance/regress-gate.md`, which
  the README used to cite for the exact commands, what is counted and the
  gate contract, are not in the tree. `docs/conformance/` holds only
  `tie-ordering.md`.
- There is no CI configuration (no `.github/` directory).

So a clone has the inputs, the pinned corpus and the isolation overlay, but
not the commands that produced the reported results. The 46,066 figure
cannot be recomputed from the repository, and nothing in it records which
files, lines or queries that number counts.
