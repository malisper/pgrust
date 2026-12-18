# Regression and Isolation Test Suites

## Upstream PostgreSQL 18.6 corpus

The upstream PostgreSQL 18.6 test suites are in the vendored reference tree:

- SQL regression suite: [`crates/postgres-18.6-reference/src/test/regress/`](../crates/postgres-18.6-reference/src/test/regress/) (`sql/`, `expected/`, `parallel_schedule`, `serial_schedule`)
- Isolation suite: [`crates/postgres-18.6-reference/src/test/isolation/`](../crates/postgres-18.6-reference/src/test/isolation/)

The upstream version is pinned in [`postgres-reference.lock`](../postgres-reference.lock) (`REL_18_6`). If the reference tree is absent on a branch where it is not tracked, [`scripts/pg-reference.sh`](../scripts/pg-reference.sh) fetches and verifies the upstream tarball and extracts it to `crates/postgres-18.6-reference/`. See [`scripts/pg-reference/README.md`](../scripts/pg-reference/README.md) for details.

## In-process `regress` support

PostgreSQL's regression helper library (`regress.c`) is ported in-process in [`crates/backend/test_regress/src/lib.rs`](../crates/backend/test_regress/src/lib.rs) (`regress_lib`) and registered under the `dfmgr` key `regress`, so no separate `regress.so` shared library is required when running against a `pgrust` server built from source (see [Building from source](../README.md#building-from-source)).

## Isolation overlay

[`regress/isolation-overlay/`](isolation-overlay/README.md) contains pgrust-specific isolation specs, extra schedule entries (`schedule.extra`), and accepted expected-output overrides layered onto `crates/postgres-18.6-reference/src/test/isolation/`.

## Note on the v0.3 `46,066/46,066` badge

Earlier v0.3.x releases advertised `46,066/46,066` on the PostgreSQL regression suite with `regress/overlay/` and `fixtures/pg-regress/` before the upstream reference tree was added to this repository. Those claims and legacy overlays were removed in `v0.4-beta`, and internal runner scripts referenced in older notes (such as `scripts/pg-regress-fast.sh`) are not shipped in this repository.
