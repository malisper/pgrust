# syntax=docker/dockerfile:1.7
#
# pgrust on Debian (glibc), layered build for local testing. Same base distro as
# the official postgres:18 image (Debian 13 "trixie", glibc 2.41), so the two
# servers differ only in the engine.
#
#   docker build -f docker/pgrust/Dockerfile -t pgrust:debian-local .
#
# Stages:
#   toolchain  Debian + C/C++ build deps + rustup with the repo's pinned Rust
#   build      cargo build of postgres/initdb/psql (BuildKit caches registry + target)
#   runtime    debian:trixie-slim with the three binaries, their staged share/ dir,
#              pg_isready (for Kubernetes-style probes), and an entrypoint that
#              honours the official postgres image's main env vars
#
# Build args:
#   DEBIAN_VERSION  base Debian release (default matches postgres:18)
#   RUST_VERSION    must match rust-toolchain.toml
#   CARGO_PROFILE   release (default) | fast-profile (no LTO, faster to build) | dist (fat LTO, shipped)
#   PGRUST_BUILD_ID short commit stamped into version(); .git is not in the build context

ARG DEBIAN_VERSION=trixie
ARG RUST_VERSION=1.96.0

############################
# toolchain and build run on the BUILD platform and cross-compile to TARGETARCH.
# Emulating rustc under QEMU (e.g. linux/amd64 on an arm64 Mac) segfaults
# ("qemu: uncaught target signal 11") and is many times slower; a cross build
# is native speed. Native builds (TARGETARCH == BUILDARCH) take the same path
# without the cross packages.
FROM --platform=$BUILDPLATFORM debian:${DEBIAN_VERSION}-slim AS toolchain
ARG RUST_VERSION
ARG TARGETARCH
ARG BUILDARCH
# perl + make: vendored OpenSSL's Configure. libre2-dev pulls libabsl-dev.
# pkg-config: regexp_alt resolves re2 and its abseil closure. git: optional build id.
# Cross: the target's gcc/g++ and the target-arch (multiarch) libre2/abseil/libc dev files.
RUN set -eux; \
    case "$TARGETARCH" in \
        amd64) gnu=x86_64-linux-gnu;  rust_target=x86_64-unknown-linux-gnu ;; \
        arm64) gnu=aarch64-linux-gnu; rust_target=aarch64-unknown-linux-gnu ;; \
        *) echo "unsupported TARGETARCH=$TARGETARCH" >&2; exit 1 ;; \
    esac; \
    pkgs="build-essential perl pkg-config ca-certificates curl git"; \
    if [ "$TARGETARCH" = "$BUILDARCH" ]; then \
        pkgs="$pkgs libre2-dev libabsl-dev"; \
    else \
        dpkg --add-architecture "$TARGETARCH"; \
        gnu_pkg="$(echo "$gnu" | tr _ -)"; \
        pkgs="$pkgs gcc-$gnu_pkg g++-$gnu_pkg libc6-dev:$TARGETARCH \
              libre2-dev:$TARGETARCH libabsl-dev:$TARGETARCH"; \
    fi; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends $pkgs; \
    rm -rf /var/lib/apt/lists/*; \
    # Per-target cargo/cc/pkg-config settings, sourced by the build stage.
    { \
        echo "export RUST_TARGET=$rust_target"; \
        if [ "$TARGETARCH" != "$BUILDARCH" ]; then \
            t="$(echo "$rust_target" | tr a-z- A-Z_)"; u="$(echo "$rust_target" | tr - _)"; \
            echo "export CARGO_TARGET_${t}_LINKER=$gnu-gcc"; \
            echo "export CC_${u}=$gnu-gcc CXX_${u}=$gnu-g++ AR_${u}=$gnu-ar"; \
            echo "export PKG_CONFIG_ALLOW_CROSS=1"; \
            echo "export PKG_CONFIG_LIBDIR_${u}=/usr/lib/$gnu/pkgconfig:/usr/share/pkgconfig"; \
        fi; \
    } > /etc/pgrust-target.env; \
    cat /etc/pgrust-target.env
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH
RUN set -eux; \
    . /etc/pgrust-target.env; \
    curl -sSf https://sh.rustup.rs | sh -s -- -y --no-modify-path --profile minimal \
        --default-toolchain "${RUST_VERSION}" --target "$RUST_TARGET"; \
    rustc --version; cargo --version

############################
FROM toolchain AS build
ARG CARGO_PROFILE=release
ARG PGRUST_BUILD_ID=""
ARG TARGETARCH
ARG BUILDARCH
ENV PGRUST_BUILD_ID=${PGRUST_BUILD_ID} \
    CARGO_TERM_COLOR=never
WORKDIR /src
COPY . .
RUN --mount=type=cache,id=pgrust-cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=pgrust-cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=pgrust-target-debian-${TARGETARCH},target=/src/target \
    set -eux; \
    . /etc/pgrust-target.env; \
    cargo build --locked --profile "${CARGO_PROFILE}" --target "$RUST_TARGET" -p main_main -p initdb -p psql; \
    outdir="target/$RUST_TARGET/${CARGO_PROFILE}"; \
    mkdir -p /out/bin; \
    cp "$outdir/postgres" "$outdir/initdb" "$outdir/psql" /out/bin/; \
    cp -a "$outdir/share" /out/bin/share; \
    # A cross-built binary cannot run here; the runtime stage runs --version instead.
    if [ "$TARGETARCH" = "$BUILDARCH" ]; then /out/bin/postgres --version; ldd /out/bin/postgres; fi

############################
FROM debian:${DEBIAN_VERSION}-slim AS runtime
# libre2-11 pulls the abseil shared libs re2 links against. gosu drops root like the
# official image. postgresql-client-17 is installed only for pg_isready (version-agnostic
# readiness check, used by Kubernetes probes); psql on PATH is pgrust's own.
RUN set -eux; \
    groupadd -r -g 999 postgres; \
    useradd -r -u 999 -g postgres -d /var/lib/postgresql -s /bin/bash postgres; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        libre2-11 libstdc++6 tzdata gosu ca-certificates postgresql-client-17; \
    rm -rf /var/lib/apt/lists/*; \
    ln -s /usr/lib/postgresql/17/bin/pg_isready /usr/local/bin/pg_isready; \
    mkdir -p /var/lib/postgresql/data /var/run/postgresql /docker-entrypoint-initdb.d; \
    chown -R postgres:postgres /var/lib/postgresql /var/run/postgresql; \
    chmod 3777 /var/run/postgresql

COPY --from=build /out/bin /usr/local/pgrust/bin
COPY docker/pgrust/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
ARG TARGETARCH
ARG BUILDARCH
# Smoke-run the binary only on a native build: under QEMU user emulation (e.g.
# linux/amd64 on an arm64 host) pgrust segfaults, so an emulated run proves nothing.
RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh \
 && for b in postgres initdb psql; do ln -s /usr/local/pgrust/bin/$b /usr/local/bin/$b; done \
 && if [ "$TARGETARCH" = "$BUILDARCH" ]; then /usr/local/bin/postgres --version; \
    else echo "skipping postgres --version: $TARGETARCH would run emulated on $BUILDARCH"; fi

# Deep-recursion headroom the README asks for (thread stacks); the main-thread stack
# is raised by the entrypoint up to the container's hard RLIMIT_STACK.
# PGHOST: pgrust's psql defaults to /tmp; the official image's clients use /var/run/postgresql,
# so `docker exec`/`kubectl exec ... psql` work the same way here.
ENV PGDATA=/var/lib/postgresql/data \
    PGHOST=/var/run/postgresql \
    RUST_MIN_STACK=33554432 \
    LANG=C.UTF-8

VOLUME /var/lib/postgresql/data
STOPSIGNAL SIGINT
EXPOSE 5432
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["postgres"]
