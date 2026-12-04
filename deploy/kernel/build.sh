#!/usr/bin/env bash
# Builds the self provider's guest kernel from a pinned source and config (spec 4.1)
#
#   build.sh --check                    the config's options and its pin, no Docker or network
#   build.sh --make-config              rewrites config-6.1-bugnet from Firecracker's 6.1 config
#   build.sh [--tag kernel-<v>-<n>]     builds dist/out/vmlinux-6.1-bugnet in the pinned container
#
# --tag also writes builds/<tag>.json, the record a template build reads the kernel's hash from
# BUGNET_KERNEL_CONFIG replaces the config --check reads, for its tests
# BUGNET_KERNEL_PLATFORM replaces the container platform, linux/amd64 or linux/arm64
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
usage="usage: build.sh --check | --make-config | [--tag kernel-<version>-<n>]"
# shellcheck disable=SC1091
. "$here/pins.conf"

config=$here/config-6.1-bugnet
dist=$here/dist
tarball=$dist/linux-$KERNEL_VERSION.tar.xz
vmlinux="vmlinux-6.1-bugnet"

# required are built in, and forbidden stay unset so no module loads and no guest dials port 52
required=(NF_TABLES NF_TABLES_INET NFT_CT NFT_REJECT NFT_REJECT_INET TUN FUSE_FS VMGENID
	VIRTIO_BALLOON IP_PNP VIRTIO_VSOCKETS)
forbidden=(VSOCKETS_LOOPBACK MODULES)

die() {
	printf 'build.sh: %s\n' "$*" >&2
	exit 1
}

say() {
	printf 'build.sh: %s\n' "$*"
}

sha256() {
	if command -v sha256sum >/dev/null; then
		sha256sum "$1" | cut -d' ' -f1
	else
		shasum -a 256 "$1" | cut -d' ' -f1
	fi
}

# check_options prints ok or fail for each option of a config file and fails on any fail
check_options() {
	local file=$1 o fails=0
	for o in "${required[@]}"; do
		if grep -qx "CONFIG_$o=y" "$file"; then
			echo "ok CONFIG_$o=y"
		else
			echo "fail CONFIG_$o=y missing"
			fails=1
		fi
	done
	for o in "${forbidden[@]}"; do
		if grep -q "^CONFIG_$o=" "$file"; then
			echo "fail CONFIG_$o is set"
			fails=1
		else
			echo "ok CONFIG_$o unset"
		fi
	done
	return "$fails"
}

# check reads the options and the pin of the config, a missing config failing at once
check() {
	local file=${BUGNET_KERNEL_CONFIG:-$config} fails=0 got
	if [[ ! -f $file ]]; then
		echo "fail config missing: $file"
		return 1
	fi
	check_options "$file" || fails=1
	got=$(sha256 "$file")
	if [[ $got == "${CONFIG_SHA256:-}" ]]; then
		echo "ok config sha256"
	else
		echo "fail config sha256 is $got, pins.conf has ${CONFIG_SHA256:-none}"
		fails=1
	fi
	return "$fails"
}

# fetch downloads url to path once and checks it against its pin on every run
fetch() {
	local url=$1 path=$2 want=$3 got
	if [[ ! -f $path ]]; then
		curl -fsSL --retry 3 -o "$path.part" "$url"
		mv "$path.part" "$path"
	fi
	got=$(sha256 "$path")
	if [[ $got != "$want" ]]; then
		rm -f "$path"
		die "$url gave sha256 $got, pins.conf wants $want, the download is removed"
	fi
}

# platform is Docker's own architecture, so a build never runs under emulation by default
platform() {
	local arch
	if [[ -n ${BUGNET_KERNEL_PLATFORM:-} ]]; then
		echo "$BUGNET_KERNEL_PLATFORM"
		return
	fi
	arch=$(docker info --format '{{.Architecture}}') || die "Docker does not answer"
	case $arch in
	x86_64 | amd64) echo linux/amd64 ;;
	aarch64 | arm64) echo linux/arm64 ;;
	*) die "Docker runs on $arch, which this script does not build on" ;;
	esac
}

# The pinned image has no CA bundle, so apt in it checks the snapshot's TLS with this host's
lend_ca() {
	local bundle
	for bundle in /etc/ssl/certs/ca-certificates.crt /etc/ssl/cert.pem; do
		if [[ -s $bundle ]]; then
			cp "$bundle" "$dist/ca.pem"
			return
		fi
	done
	die "this host has no CA bundle to lend apt"
}

# inner runs as root in the container, installs the toolchain from the snapshot, then BUILD_STEP
inner() {
	set -euo pipefail
	export DEBIAN_FRONTEND=noninteractive
	local base=https://snapshot.ubuntu.com/ubuntu/$APT_SNAPSHOT suite
	rm -f /etc/apt/sources.list.d/ubuntu.sources
	: >/etc/apt/sources.list
	for suite in noble noble-updates noble-security; do
		echo "deb [check-valid-until=no] $base $suite main universe" >>/etc/apt/sources.list
	done
	# The snapshot service answers 5xx at times, and apt waits longer before each retry
	local apt=(apt-get -q -o Acquire::https::CAInfo=/in/ca.pem -o Acquire::Retries=10)
	"${apt[@]}" update --error-on=any >/dev/null
	local pkgs=(make gcc libc6-dev bc bison flex libelf-dev libssl-dev xz-utils)
	# x86_64-linux-gnu-gcc is native on amd64, and a cross compiler with its own libc elsewhere so
	# the link probes behind CC_CAN_LINK resolve as they do natively
	if [[ $(uname -m) != x86_64 ]]; then
		pkgs+=(gcc-x86-64-linux-gnu binutils-x86-64-linux-gnu libc6-dev-amd64-cross)
	fi
	"${apt[@]}" install -y --no-install-recommends "${pkgs[@]}" >/dev/null
	x86_64-linux-gnu-gcc --version | head -n 1
	mkdir -p /work
	tar -C /work -xJf /in/linux.tar.xz
	cd "/work/linux-$KERNEL_VERSION"
	local kmake=(make -s ARCH=x86_64 CROSS_COMPILE=x86_64-linux-gnu-)
	if [[ $BUILD_STEP == make-config ]]; then
		# Later lines win, so the additions override Firecracker's values
		cat /in/base.config /in/additions >.config
		"${kmake[@]}" olddefconfig
		install -m 0644 -o "$HOST_UID" -g "$HOST_GID" .config /out/config
		return
	fi
	cp /in/config .config
	"${kmake[@]}" olddefconfig
	# The pinned config must resolve to itself, the compiler's own name aside
	if ! diff <(grep -v '^CONFIG_CC_VERSION_TEXT=' /in/config) \
		<(grep -v '^CONFIG_CC_VERSION_TEXT=' .config); then
		echo "the config does not resolve to itself here, run build.sh --make-config" >&2
		return 1
	fi
	# A fixed user, host and time keep the build's time and machine out of the image
	KBUILD_BUILD_USER=bugnet KBUILD_BUILD_HOST=bugnet KBUILD_BUILD_VERSION=1 \
		KBUILD_BUILD_TIMESTAMP="$SOURCE_DATE" "${kmake[@]}" -j"$(nproc)" vmlinux
	if [[ $(cat include/config/kernel.release) != "$KERNEL_VERSION" ]]; then
		echo "the build is $(cat include/config/kernel.release), not $KERNEL_VERSION" >&2
		return 1
	fi
	if ! x86_64-linux-gnu-readelf -h vmlinux | grep -q 'Advanced Micro Devices X86-64'; then
		echo "vmlinux is not an x86-64 ELF image" >&2
		return 1
	fi
	install -m 0644 -o "$HOST_UID" -g "$HOST_GID" vmlinux "/out/$OUT_NAME"
	install -m 0644 -o "$HOST_UID" -g "$HOST_GID" .config /out/config
}

# in_container runs inner for a step in the pinned image, with the extra mounts given
in_container() {
	local step=$1 p
	shift
	p=$(platform)
	mkdir -p "$dist/out"
	lend_ca
	say "$step in $BUILD_IMAGE on $p"
	docker run --rm --platform "$p" \
		-e BUILD_STEP="$step" -e KERNEL_VERSION="$KERNEL_VERSION" -e APT_SNAPSHOT="$APT_SNAPSHOT" \
		-e SOURCE_DATE="$SOURCE_DATE" -e OUT_NAME="$vmlinux" \
		-e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)" \
		-v "$dist/ca.pem:/in/ca.pem:ro" -v "$dist/out:/out" "$@" \
		"$BUILD_IMAGE" bash -c "$(declare -f inner); inner"
}

make_config() {
	local base=$dist/firecracker-6.1.config o
	mkdir -p "$dist"
	fetch "$BASE_CONFIG_URL" "$base" "$BASE_CONFIG_SHA256"
	fetch "$SOURCE_URL" "$tarball" "$SOURCE_SHA256"
	{
		for o in "${required[@]}"; do
			echo "CONFIG_$o=y"
		done
		for o in "${forbidden[@]}"; do
			echo "# CONFIG_$o is not set"
		done
	} >"$dist/additions"
	rm -f "$dist/out/config"
	in_container make-config -v "$tarball:/in/linux.tar.xz:ro" -v "$base:/in/base.config:ro" \
		-v "$dist/additions:/in/additions:ro"
	check_options "$dist/out/config" || die "olddefconfig dropped an option above"
	cp "$dist/out/config" "$config"
	say "wrote $config, set CONFIG_SHA256=$(sha256 "$config") in pins.conf"
}

build() {
	local tag=$1 record="" re got
	if [[ -n $tag ]]; then
		re="^kernel-${KERNEL_VERSION//./\\.}-[0-9]+$"
		[[ $tag =~ $re ]] || die "the tag $tag is not kernel-$KERNEL_VERSION-<n>"
		record=$here/builds/$tag.json
		[[ ! -e $record ]] || die "$record exists, a tag is built once"
	fi
	check || die "the config fails its check"
	mkdir -p "$dist"
	fetch "$SOURCE_URL" "$tarball" "$SOURCE_SHA256"
	rm -f "$dist/out/$vmlinux" "$dist/out/config"
	in_container build -v "$tarball:/in/linux.tar.xz:ro" -v "$config:/in/config:ro"
	got=$(sha256 "$dist/out/$vmlinux")
	say "$vmlinux sha256 $got"
	if [[ -n $record ]]; then
		mkdir -p "$here/builds"
		jq -n --arg source "$SOURCE_SHA256" --arg config "$CONFIG_SHA256" --arg vmlinux "$got" \
			--arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
			'{source_sha256:$source,config_sha256:$config,vmlinux_sha256:$vmlinux,built_at:$at}' \
			>"$record"
		say "wrote $record"
	fi
}

case "${1:-}" in
--check)
	[[ $# -eq 1 ]] || die "$usage"
	check
	;;
--make-config)
	[[ $# -eq 1 ]] || die "$usage"
	make_config
	;;
--tag)
	[[ $# -eq 2 && -n $2 ]] || die "$usage"
	build "$2"
	;;
"")
	build ""
	;;
*)
	die "$usage"
	;;
esac
