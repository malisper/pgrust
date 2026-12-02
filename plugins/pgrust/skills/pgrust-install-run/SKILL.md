---
name: pgrust-install-run
description: >-
  Install and run pgrust from release tarballs, Docker, or the browser demo.
  Covers initdb, starting postgres with required stack/GUC flags, connecting
  with psql, columnar tables (pgrcolumnar), and common startup failures. Use
  when the user wants to try pgrust, start a local cluster, or run analytics
  SQL without building from source.
---

# Install and run pgrust

Primary references: repository `README.md` (Quickstart), downloads at
https://pgrust.com/downloads/v0.4-beta/, Docker Hub `malisper/pgrust`, browser
demo https://pgrust.com. Current product line: **v0.4-beta**, Postgres **18.6**
compatible.

pgrust is wire- and SQL-compatible with PostgreSQL 18. Existing drivers, ORMs,
and `psql` work unchanged. Prefer a release tarball or Docker unless the user
asked to build from source (see skill `pgrust-build`).

## Choose an install path

| Path | When |
| --- | --- |
| Browser | No install; full server as WASM at https://pgrust.com |
| Release tarball | Local binary cluster; self-contained `bin/postgres`, `bin/initdb`, `bin/psql` + `share/` |
| Docker | Drop-in for the official `postgres` image env/entrypoint conventions |

Linux binaries need glibc 2.34+; macOS binaries need macOS 11+.

### Release tarball (Linux example)

```bash
PLATFORM=linux-x86_64   # or linux-aarch64, linux-x86_64-znver3, linux-aarch64-neoverse-v2
curl -LO "https://pgrust.com/downloads/v0.4-beta/pgrust-0.4-beta-$PLATFORM.tar.gz"
curl -LO "https://pgrust.com/downloads/v0.4-beta/pgrust-0.4-beta-$PLATFORM.tar.gz.sha256"
sha256sum -c "pgrust-0.4-beta-$PLATFORM.tar.gz.sha256" &&
tar xzf "pgrust-0.4-beta-$PLATFORM.tar.gz" &&
cd "pgrust-0.4-beta-$PLATFORM" &&
DATA_DIR=$(mktemp -d) &&
# reuse this path in the second terminal
echo "DATA_DIR=$DATA_DIR" &&
bin/initdb -D "$DATA_DIR" --no-locale --encoding UTF8 -U postgres &&
ulimit -s 65520 &&
RUST_MIN_STACK=33554432 bin/postgres \
  -D "$DATA_DIR" \
  -k "$DATA_DIR" -p 5432 \
  -c listen_addresses= \
  -c io_method=sync \
  -c max_stack_depth=60000
```

`-k "$DATA_DIR"` keeps the Unix socket in the private data dir (mode 0700)
instead of world-writable `/tmp`, so other local users cannot connect as the
trust-auth superuser. Connect from another terminal in the same unpacked
directory (substitute the printed `DATA_DIR`):

```bash
DATA_DIR=…   # value printed by the start command above
bin/psql -h "$DATA_DIR" -p 5432 -U postgres -c "select version()"
```

Expect `PostgreSQL 18.6 (pgrust 0.4-beta, build <commit>) on ...`.
`bin/postgres --version` prints `pgrust 0.4-beta (PostgreSQL 18.6 compatible)`.

**macOS:** same flow with `PLATFORM=macos-arm64` (or `macos-x86_64` /
`macos-universal`), `cd "pgrust-0.4-beta-$PLATFORM"`, and `shasum -a 256 -c`
instead of `sha256sum`. Prefer `curl` downloads so Gatekeeper quarantine is
not set; browser downloads may need
`xattr -dr com.apple.quarantine pgrust-0.4-beta-$PLATFORM`.

Keep `bin/` next to `share/`. Do not move the `postgres` binary alone; if the
server cannot find share files, set `PGRUST_PGSHAREDIR` / `PGRUST_TZDIR` or run
from the unpacked tree.

### Docker

```bash
# Pick a password; bind to loopback for local use.
docker run -d --name pgrust -e POSTGRES_PASSWORD=change-me -p 127.0.0.1:5432:5432 malisper/pgrust:v0.4-beta || exit 1
# docker run -d returns before init finishes; wait until ready (fail if the container exits).
# The image ships psql only (no pg_isready) — probe with a simple query.
ok=0
for _ in $(seq 1 60); do
  if docker exec pgrust psql -U postgres -c 'SELECT 1' >/dev/null 2>&1; then ok=1; break; fi
  [ "$(docker inspect -f '{{.State.Running}}' pgrust)" = true ] || {
    echo "pgrust container exited during init" >&2; docker logs pgrust >&2; exit 1; }
  sleep 1
done
[ "$ok" = 1 ] || { echo "timed out waiting for pgrust" >&2; exit 1; }
psql -h 127.0.0.1 -p 5432 -U postgres
# or: docker exec -it pgrust psql -U postgres
```

Use tag `v0.4-beta` (multi-arch). `latest` still points at v0.3. Same env vars
as official Postgres (`POSTGRES_PASSWORD`, `POSTGRES_USER`, `POSTGRES_DB`,
`PGDATA`, …) and `/docker-entrypoint-initdb.d`.

## Columnar tables

Register the access method once per database, then create tables with
`USING pgrcolumnar`:

```sql
CREATE ACCESS METHOD pgrcolumnar TYPE TABLE HANDLER heap_tableam_handler;

CREATE TABLE events (id bigint, kind text, val double precision, at timestamp)
  USING pgrcolumnar;
```

## Stop / restart / clean up

- Stop: Ctrl-C or `kill -INT <pid>` (Postgres fast shutdown).
- Restart: same `postgres` command and data directory.
- Wipe (tarball cluster only): `rm -rf "$DATA_DIR"` (the directory from
  `mktemp -d` above). Do this only after the server is stopped.
- Docker: `docker stop pgrust` / `docker start pgrust` / `docker rm pgrust`
  (Ctrl-C and wiping a host data dir do not affect the detached container).
- Port conflict (`lock file ... already exists`): use `-p 5433` (and matching
  `psql -p`). Always `select version()` so you are not talking to stock
  Postgres on 5432 by mistake.
- v0.3 columnar tables need dump/restore into v0.4-beta.

## Agent checklist

1. Prefer tarball or Docker for “try pgrust”; browser for zero-install demos.
2. Always set `ulimit -s 65520`, `RUST_MIN_STACK=33554432`, and
   `max_stack_depth=60000`, and pass `-k "$DATA_DIR"` (or another private
   mode-0700 socket dir). The README's `-k /tmp` is unsafe with trust auth
   on shared hosts.
3. Verify with `select version()` and confirm the string contains `pgrust`.
4. For source builds, switch to skill `pgrust-build`.
