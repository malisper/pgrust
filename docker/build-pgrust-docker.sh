#!/usr/bin/env bash
# Build the pgrust Debian-slim image (docker/pgrust/Dockerfile) for one or more
# platforms with docker buildx. Works locally and in CI/CD.
#
# Usage: docker/build-pgrust-docker.sh [options]
#
#   -p, --platforms LIST   comma-separated; default linux/amd64,linux/arm64
#                          aliases: x86_64|amd64 -> linux/amd64, arm64|aarch64 -> linux/arm64
#   -i, --image NAME       image repository; default pgrust
#                          e.g. ghcr.io/OWNER/pgrust or docker.io/OWNER/pgrust
#   -t, --tag TAG          tag to apply (repeatable); default: <build-id> and latest
#       --push             push to the registry (multi-platform production path)
#       --load             load into the local image store (default when not pushing;
#                          multi-platform needs the containerd image store)
#       --oci FILE         write an OCI archive (tar) instead of loading/pushing
#       --profile NAME     cargo profile: release (default) | dist (fat LTO) | fast-profile
#       --build-id ID      stamped into version(); default: git short HEAD
#       --cache-ref REF    registry cache (cache-from + cache-to mode=max),
#                          e.g. ghcr.io/OWNER/pgrust:buildcache
#       --builder NAME     buildx builder to use; default: current builder, or a
#                          docker-container builder "pgrust-builder" when needed
#       --merge DIGESTS    CI fan-in: create the multi-arch tags from per-arch images
#                          already pushed (space/comma-separated image@sha256 refs);
#                          no build runs
#       --dry-run          print the buildx command, do not run it
#   -h, --help
#
# Examples:
#   # local, both arches (amd64 is emulated on an arm64 Mac: slow)
#   docker/build-pgrust-docker.sh
#   # local, only this machine's arch
#   docker/build-pgrust-docker.sh -p arm64
#   # CI, one job builds and pushes both arches under one tag
#   docker/build-pgrust-docker.sh -i ghcr.io/acme/pgrust -t v0.4-beta --push --profile dist
#   # CI, native runner per arch (fast), then fan in:
#   docker/build-pgrust-docker.sh -p amd64 -i ghcr.io/acme/pgrust -t v0.4-beta-amd64 --push
#   docker/build-pgrust-docker.sh -p arm64 -i ghcr.io/acme/pgrust -t v0.4-beta-arm64 --push
#   docker/build-pgrust-docker.sh -i ghcr.io/acme/pgrust -t v0.4-beta \
#       --merge "ghcr.io/acme/pgrust:v0.4-beta-amd64 ghcr.io/acme/pgrust:v0.4-beta-arm64"
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"
dockerfile="$repo_root/docker/pgrust/Dockerfile"

platforms="linux/amd64,linux/arm64"
image="pgrust"
tags=()
output=""        # push | load | oci
oci_file=""
profile="release"
build_id=""
cache_ref=""
builder=""
merge_refs=""
dry_run=0

die() { echo "build-pgrust-docker: $*" >&2; exit 1; }
log() { echo "build-pgrust-docker: $*" >&2; }
usage() { sed -n '2,/^set -Eeuo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
	case "$1" in
		-p|--platforms) platforms="${2:?}"; shift 2 ;;
		-i|--image)     image="${2:?}"; shift 2 ;;
		-t|--tag)       tags+=("${2:?}"); shift 2 ;;
		--push)         output=push; shift ;;
		--load)         output=load; shift ;;
		--oci)          output=oci; oci_file="${2:?}"; shift 2 ;;
		--profile)      profile="${2:?}"; shift 2 ;;
		--build-id)     build_id="${2?}"; shift 2 ;;
		--cache-ref)    cache_ref="${2:?}"; shift 2 ;;
		--builder)      builder="${2:?}"; shift 2 ;;
		--merge)        merge_refs="${2:?}"; shift 2 ;;
		--dry-run)      dry_run=1; shift ;;
		-h|--help)      usage; exit 0 ;;
		*)              die "unknown option: $1 (see --help)" ;;
	esac
done

run() {
	printf '+'; printf ' %q' "$@"; printf '\n'
	[ "$dry_run" = 1 ] || "$@"
}

command -v docker >/dev/null || die "docker not found"
docker buildx version >/dev/null 2>&1 || die "docker buildx not available"

# Normalise platform aliases.
norm=()
IFS=',' read -r -a plist <<< "$platforms"
for p in "${plist[@]}"; do
	p="${p// /}"
	case "$p" in
		x86_64|amd64|linux/x86_64|linux/amd64) norm+=(linux/amd64) ;;
		arm64|aarch64|linux/aarch64|linux/arm64) norm+=(linux/arm64) ;;
		"") ;;
		*) die "unsupported platform '$p' (use amd64/x86_64 and/or arm64/aarch64)" ;;
	esac
done
[ ${#norm[@]} -gt 0 ] || die "no platforms given"
platforms="$(printf '%s\n' "${norm[@]}" | sort -u | paste -sd, -)"
n_platforms=$(tr ',' '\n' <<< "$platforms" | wc -l | tr -d ' ')

# Build id: git short HEAD when available (.git is not in the build context).
if [ -z "$build_id" ] && git -C "$repo_root" rev-parse --git-dir >/dev/null 2>&1; then
	build_id="$(git -C "$repo_root" rev-parse --short=7 HEAD)"
	git -C "$repo_root" diff --quiet HEAD -- . 2>/dev/null || log "warning: working tree has uncommitted changes; build id $build_id does not describe them exactly"
fi
revision="$(git -C "$repo_root" rev-parse HEAD 2>/dev/null || echo unknown)"
[[ "$build_id" =~ ^[0-9A-Za-z._+-]{0,40}$ ]] || die "--build-id must be at most 40 chars of [0-9A-Za-z._+-]"

[ ${#tags[@]} -gt 0 ] || { [ -n "$build_id" ] && tags+=("$build_id"); tags+=(latest); }
tag_args=()
for t in "${tags[@]}"; do tag_args+=(-t "$image:$t"); done

# ---- fan-in mode: stitch per-arch images into one multi-arch tag -------------
if [ -n "$merge_refs" ]; then
	read -r -a refs <<< "${merge_refs//,/ }"
	[ ${#refs[@]} -ge 2 ] || die "--merge needs at least two image refs"
	run docker buildx imagetools create "${tag_args[@]}" "${refs[@]}"
	[ "$dry_run" = 1 ] || run docker buildx imagetools inspect "$image:${tags[0]}"
	exit 0
fi

# ---- output mode --------------------------------------------------------------
[ -n "$output" ] || output=load
image_store="$(docker info -f '{{json .DriverStatus}}' 2>/dev/null || true)"
containerd_store=0
grep -q 'io.containerd.snapshotter' <<< "$image_store" && containerd_store=1

case "$output" in
	push) out_args=(--push) ;;
	oci)  out_args=(--output "type=oci,dest=$oci_file") ;;
	load)
		if [ "$n_platforms" -gt 1 ] && [ "$containerd_store" = 0 ]; then
			die "loading a multi-platform image needs Docker's containerd image store; use --push, --oci FILE, or one platform (-p arm64)"
		fi
		out_args=(--load) ;;
esac

# ---- builder ------------------------------------------------------------------
# The default "docker" driver builds multi-platform only with the containerd image
# store, and never exports registry cache; use a docker-container builder then.
if [ -z "$builder" ]; then
	current_driver="$(docker buildx inspect 2>/dev/null | awk -F': *' '/^Driver:/{print $2; exit}' || true)"
	if [ "$current_driver" = docker ] && { [ -n "$cache_ref" ] || { [ "$n_platforms" -gt 1 ] && [ "$containerd_store" = 0 ]; }; }; then
		builder=pgrust-builder
		if ! docker buildx inspect "$builder" >/dev/null 2>&1; then
			run docker buildx create --name "$builder" --driver docker-container --bootstrap
		fi
	fi
fi
builder_args=()
[ -n "$builder" ] && builder_args=(--builder "$builder")

# ---- emulation check ----------------------------------------------------------
host_arch="$(docker version -f '{{.Server.Arch}}' 2>/dev/null || uname -m)"
case "$host_arch" in x86_64) host_arch=amd64 ;; aarch64) host_arch=arm64 ;; esac
builder_platforms() { docker buildx inspect ${1:+"$1"} 2>/dev/null | awk -F': *' '/^Platforms:/{print $2; exit}' || true; }
supported="$(builder_platforms "$builder")"
# A builder that does not exist yet (dry run) reports nothing; QEMU binfmt is
# host-wide, so the current builder's list answers the same question.
[ -n "$supported" ] || supported="$(builder_platforms "")"
for p in "${norm[@]}"; do
	if [ "${p#linux/}" != "$host_arch" ]; then
		grep -q "$p" <<< "$supported" || die "builder cannot build $p (no QEMU binfmt). Install it once: docker run --privileged --rm tonistiigi/binfmt --install ${p#linux/}  (CI: docker/setup-qemu-action)"
		log "note: $p is cross-compiled on this $host_arch host (not emulated); only its runtime apt layer runs under QEMU, and its binary is not smoke-run here."
	fi
done

cache_args=()
if [ -n "$cache_ref" ]; then
	cache_args=(--cache-from "type=registry,ref=$cache_ref" --cache-to "type=registry,ref=$cache_ref,mode=max")
fi

# Supply-chain attestations (SBOM + SLSA provenance) travel with pushed/OCI images;
# local --load leaves them off (not every image store accepts them).
attest_args=()
[ "$output" = load ] || attest_args=(--provenance=mode=max --sbom=true)

created="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
log "platforms=$platforms profile=$profile build_id=${build_id:-<none>} output=$output tags=${tags[*]}"
run docker buildx build "${builder_args[@]}" \
	--file "$dockerfile" \
	--platform "$platforms" \
	--build-arg "CARGO_PROFILE=$profile" \
	--build-arg "PGRUST_BUILD_ID=$build_id" \
	--label "org.opencontainers.image.title=pgrust" \
	--label "org.opencontainers.image.description=pgrust (PostgreSQL 18 compatible) on debian:trixie-slim" \
	--label "org.opencontainers.image.licenses=AGPL-3.0" \
	--label "org.opencontainers.image.revision=$revision" \
	--label "org.opencontainers.image.version=${build_id:-unknown}" \
	--label "org.opencontainers.image.created=$created" \
	--label "org.opencontainers.image.source=$(git -C "$repo_root" remote get-url origin 2>/dev/null | sed 's/\.git$//' || echo unknown)" \
	"${attest_args[@]}" "${cache_args[@]}" "${tag_args[@]}" "${out_args[@]}" \
	"$repo_root"

if [ "$dry_run" = 0 ] && [ "$output" = load ]; then
	for p in "${norm[@]}"; do
		# Emulated (QEMU) runs of pgrust segfault; verify those on a native host/runner.
		if [ "${p#linux/}" != "$host_arch" ]; then
			log "skipping $p smoke run: emulated on this $host_arch host; verify on a native $p machine"
			continue
		fi
		run docker run --rm --platform "$p" --entrypoint /usr/local/pgrust/bin/postgres "$image:${tags[0]}" --version
	done
fi
