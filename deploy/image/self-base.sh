#!/usr/bin/env bash
# Makes the self provider's base disk from an image build.sh made (spec 4.2)
#   self-base.sh --channel dev|prod --image REF [--kernel-sha256 HEX] [--no-push] [--dry-run]
# REF is the pushed image by digest, or a local tag with --no-push
# It runs finish --target self in a container of REF with no network, scans the result, exports
# the tree and extracts it as root, writes the guest's resolver, name and hosts, checks the tree,
# makes an ext4 with mke2fs -d, gzips it, pushes it with oras as its own artifact and adds the
# self section to builds/<channel>-<version>.json
# Root on a disposable Linux runner alone, since the extraction keeps every owner and mode
# --no-push stops before the push and the record, the base and its gzip left in dist/self
# --dry-run prints each step that changes this host or the registry instead of taking it
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck disable=SC1091
. "$HERE/pins.conf"

die() { echo "self-base: $*" >&2; exit 1; }

DRY=0
# run prints a command under --dry-run and runs it otherwise
run() {
    if [ "$DRY" = 1 ]; then
        printf '+ %s\n' "$*"
    else
        "$@"
    fi
}

CHANNEL="" IMAGE="" KERNEL="" PUSH=1
while [ $# -gt 0 ]; do
    case "$1" in
        --channel) CHANNEL="${2:-}"; shift 2 ;;
        --image) IMAGE="${2:-}"; shift 2 ;;
        --kernel-sha256) KERNEL="${2:-}"; shift 2 ;;
        --no-push) PUSH=0; shift ;;
        --dry-run) DRY=1; shift ;;
        *) die "unknown argument $1" ;;
    esac
done
case "$CHANNEL" in dev | prod) ;; *) die "--channel must be dev or prod" ;; esac
[ -n "$IMAGE" ] || die "--image names the image to finish"
if [ "$PUSH" = 1 ] && [[ "$IMAGE" != "$REGISTRY@sha256:"* ]]; then
    die "--image must be $REGISTRY@sha256:<hex> unless --no-push"
fi
# The template build refuses a base made for another kernel, so the host's pin is the default
if [ -z "$KERNEL" ]; then
    KERNEL="$(sed -n 's/^KERNEL_SHA256=//p' "$ROOT/deploy/host/pins.conf")"
fi
[[ "$KERNEL" =~ ^[0-9a-f]{64}$ ]] || die "--kernel-sha256 must be 64 hex"
[ -n "${SELF_REPOSITORY:-}" ] || die "pins.conf has no SELF_REPOSITORY"
[ "$(uname -s)" = Linux ] || die "the base is made on a Linux runner"
[ "$DRY" = 1 ] || [ "$(id -u)" = 0 ] || die "must run as root, the tree keeps every owner"
for tool in docker mke2fs gzip jq sha256sum tar; do
    command -v "$tool" >/dev/null || die "$tool is missing"
done
if [ "$PUSH" = 1 ]; then command -v oras >/dev/null || die "oras is missing"; fi

VERSION="$(tr -d '[:space:]' <"$HERE/VERSION")"
RECORD="$HERE/builds/$CHANNEL-$VERSION.json"
if [ "$PUSH" = 1 ]; then
    [ -f "$RECORD" ] || die "$RECORD is missing, build.sh starts it"
    [ "$(jq -r '.self // empty' "$RECORD")" = "" ] || die "$RECORD has a self section already"
fi

WORK="$HERE/dist/self"
TREE="$WORK/tree"
BASE="$WORK/base.ext4"
NAME="bugnet-self-base-$$"
TAG="bugnet-self-base:$VERSION-$CHANNEL-$$"
cleanup() {
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    docker image rm "$TAG" >/dev/null 2>&1 || true
}
trap cleanup EXIT
run rm -rf "$WORK"
run mkdir -p "$TREE"

# 1. finish in the image with no network, its own setup-image.sh and pins
run docker run --platform linux/amd64 --network none --name "$NAME" \
    --entrypoint /usr/local/lib/bugnet/setup-image.sh "$IMAGE" finish --target self
run docker commit "$NAME" "$TAG"
run docker rm "$NAME"

# 2. the image scan, as build.sh scans every other target
(cd "$ROOT" && run go run ./cmd/bugnet-dev image scan --oci "$TAG")

# 3. the tree, extracted as root with every owner, mode and file capability the image holds
run docker create --platform linux/amd64 --network none --name "$NAME" "$TAG" /bin/true
XATTRS=(--xattrs --xattrs-include=security.capability)
if [ "$DRY" = 1 ]; then
    echo "+ docker export $NAME | tar -x --numeric-owner -p ${XATTRS[*]} -C $TREE"
else
    docker export "$NAME" | tar -x --numeric-owner -p "${XATTRS[@]}" -C "$TREE"
fi
run docker rm "$NAME"
# a container mounts its resolver, name and hosts, so the export holds none of finish's three
run bash "$HERE/setup-image.sh" self-etc --root "$TREE"

# check_tree fails unless the tree is what a self guest boots (spec 3.5, 3.8, R14, R32)
check_tree() {
    local t="$1" r
    [ "$(stat -c '%a %U' "$t/tmp")" = "1777 root" ] || die "/tmp is not 1777 and root's"
    [ -z "$(find "$t/tmp" -mindepth 1 -print -quit)" ] || die "/tmp is not empty"
    [ "$(cat "$t/etc/hostname")" = bugnet ] || die "/etc/hostname is not bugnet"
    grep -qx '127.0.1.1 bugnet' "$t/etc/hosts" || die "/etc/hosts lacks 127.0.1.1 bugnet"
    for r in $SELF_RESOLVERS; do
        grep -qx "nameserver $r" "$t/etc/resolv.conf" || die "/etc/resolv.conf lacks $r"
    done
    [ "$(readlink "$t/sbin/bugnet-init" || readlink "$t/usr/sbin/bugnet-init")" = \
        /usr/local/lib/bugnet/bugnet-run ] || die "/sbin/bugnet-init is not bugnet-run"
    [ -x "$t/usr/local/lib/bugnet/bugnet-run" ] || die "the tree has no bugnet-run"
    [ ! -s "$t/etc/machine-id" ] || die "/etc/machine-id is not empty"
    [ -z "$(find "$t/etc/ssh" -maxdepth 1 -name 'ssh_host_*' -print -quit 2>/dev/null)" ] ||
        die "the tree holds an SSH host key"
    [ ! -e "$t/var/lib/systemd/random-seed" ] || die "the tree holds a random seed"
    [ "$(jq -r .target "$t/etc/bugnet/image.json")" = self ] || die "the manifest is not self"
    [ "$(jq -r .version "$t/etc/bugnet/image.json")" = "$VERSION" ] ||
        die "the manifest is not $VERSION"
}
if [ "$DRY" = 1 ]; then echo "+ check_tree $TREE"; else check_tree "$TREE"; fi
# the guest's os and tools go to the record, which the router's [images.self] copies
if [ "$DRY" = 0 ]; then
    OS="$(jq -r '.os // empty' "$TREE/etc/bugnet/image.json")"
    TOOLS="$(jq -c '.tools | objects' "$TREE/etc/bugnet/image.json")"
    [ -n "$OS" ] && [ -n "$TOOLS" ] && [ "$TOOLS" != "{}" ] || die "the manifest lacks os or tools"
fi

# 4. the ext4, the tree's bytes plus a quarter and 256 MiB, whole MiB
if [ "$DRY" = 1 ]; then
    echo "+ mke2fs -q -F -t ext4 -L bugnet-root -d $TREE $BASE <size>M"
else
    # the larger of the bytes and the blocks, so many small files' slack is counted too
    used="$(du -s -B1M --apparent-size "$TREE" | cut -f1)"
    blocks="$(du -s -B1M "$TREE" | cut -f1)"
    if ((blocks > used)); then used=$blocks; fi
    run mke2fs -q -F -t ext4 -L bugnet-root -d "$TREE" "$BASE" "$((used + used / 4 + 256))M"
fi
run rm -rf "$TREE"
if [ "$DRY" = 1 ]; then
    echo "+ gzip -n -6 $BASE"
    BASE_SHA="$(printf '0%.0s' {1..64})" BLOB_SHA="$BASE_SHA"
else
    BASE_SHA="$(sha256sum "$BASE" | cut -d' ' -f1)"
    gzip -n -6 -c "$BASE" >"$BASE.gz"
    BLOB_SHA="$(sha256sum "$BASE.gz" | cut -d' ' -f1)"
fi

if [ "$PUSH" = 0 ]; then
    echo "base_sha256=$BASE_SHA blob_sha256=$BLOB_SHA kernel_sha256=$KERNEL"
    exit 0
fi

# 5. the gzip as its own artifact, fetched later by the digest of its one blob
REF="$SELF_REPOSITORY:$VERSION-$CHANNEL"
if [ "$DRY" = 1 ]; then
    echo "+ cd $WORK && oras push --artifact-type $SELF_ARTIFACT_TYPE $REF" \
        "base.ext4.gz:$SELF_MEDIA_TYPE"
    echo "+ jq .self = {digest, base_sha256, blob_sha256, kernel_sha256, os, tools, templates}" \
        "$RECORD"
    exit 0
fi
(cd "$WORK" && oras push --artifact-type "$SELF_ARTIFACT_TYPE" "$REF" \
    "base.ext4.gz:$SELF_MEDIA_TYPE")
tmp="$(mktemp "$RECORD.XXXXXX")"
jq --arg digest "sha256:$BLOB_SHA" --arg base "$BASE_SHA" --arg blob "$BLOB_SHA" \
    --arg kernel "$KERNEL" --arg os "$OS" --argjson tools "$TOOLS" \
    '.self = {digest: $digest, base_sha256: $base, blob_sha256: $blob, kernel_sha256: $kernel,
              os: $os, tools: $tools, templates: {}}' "$RECORD" >"$tmp"
# The job's next step reads the record as the runner, so it keeps the owner and mode it had
chown --reference="$RECORD" "$tmp"
chmod --reference="$RECORD" "$tmp"
mv "$tmp" "$RECORD"
echo "sha256:$BLOB_SHA"
