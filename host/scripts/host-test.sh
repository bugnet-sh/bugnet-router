#!/usr/bin/env bash
# Runs one package's tests as root on the self host, beside the pinned binaries (ruling S7)
#
#   host-test.sh [--dry-run] <pkg> <regex>    from the folder of the module that holds <pkg>
#
# Here it builds the test binary for linux/amd64 and fetches the binaries of deploy/host/pins.conf
# Each binary is checked against its pin, in the cache here and again on the host
# One SSH connection carries the test binary, the package's folder and the binaries to the host
# deploy/host goes with them as ../deploy-host beside the package, for tests that run its scripts
# bugnet-run is built from the module's own bugnet-run checkout for the testvm guests
# There the binaries go to /var/tmp/bugnet-host-test/bin, owned by root, named by BUGNET_HOST_BIN
# The test binary runs as root with BUGNET_HOST_LIVE=1 in a copy of the package's folder
# What it sent and installed is removed whether the tests pass or fail
# BUGNET_HOST_SSH holds the ssh arguments with the destination last
# BUGNET_HOST_TEST_CACHE moves the cache from ~/.cache/bugnet-host-test
# BUGNET_HOST_TEST_TIMEOUT bounds the test binary's run, 30m unless set
# BUGNET_HOST_LONG=1 also runs the hour-long tests, which skip unless it reaches them
# --dry-run prints each step instead of taking it, and the script runs under macOS's bash 3.2
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
pins=$here/../../deploy/host/pins.conf
kernel_records=$here/../../deploy/kernel/builds
usage="usage: host-test.sh [--dry-run] <pkg> <regex>"
base=/var/tmp/bugnet-host-test
bin=$base/bin
lock=/run/lock/bugnet-host-test.lock
cache=${BUGNET_HOST_TEST_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/bugnet-host-test}
ssh_line=${BUGNET_HOST_SSH:-"-i $HOME/.ssh/bugnet_sandbox -o BatchMode=yes bugnet@62.210.129.131"}
timeout=${BUGNET_HOST_TEST_TIMEOUT:-30m}
long=${BUGNET_HOST_LONG:-0}

dry=0
stage=
scratch=()

die() {
	printf 'host-test.sh: %s\n' "$*" >&2
	exit 1
}

# run prints a command under --dry-run and runs it otherwise
run() {
	if ((dry)); then
		printf '+ %s\n' "$*"
	else
		"$@"
	fi
}

sha() {
	if command -v sha256sum >/dev/null; then
		sha256sum "$1"
	else
		shasum -a 256 "$1"
	fi | cut -d ' ' -f 1
}

# check fails unless a file's SHA-256 is the pinned one
check() {
	local got
	got=$(sha "$1")
	[[ $got == "$2" ]] || die "$1 has sha256 $got, not the pinned $2"
}

# pin prints one value of pins.conf, which is read as data and never run
pin() {
	local line
	line=$(grep -E "^$1=" "$pins" | tail -n 1) || die "pins.conf has no $1"
	line=${line#*=}
	line=${line#\"}
	printf '%s' "${line%\"}"
}

# scratch_dir makes a temp folder named after $2 in $1, or prints <$2> under --dry-run
scratch_dir() {
	if ((dry)); then
		printf '<%s>' "$2"
		return
	fi
	mkdir -p "$1"
	mktemp -d "$1/$2.XXXXXX"
}

local_cleanup() {
	local d
	if ((dry)); then
		return
	fi
	for d in ${scratch[@]+"${scratch[@]}"} ${stage:+"$stage"}; do
		rm -rf -- "$d"
	done
}

# fetch_fc puts the pinned firecracker and jailer in the cache, out of the checked release archive
fetch_fc() {
	local dir=$cache/firecracker-$fc_version rel=release-$fc_version-x86_64 tmp
	if ((!dry)) && [[ -f $dir/firecracker && -f $dir/jailer ]]; then
		check "$dir/firecracker" "$firecracker_sha"
		check "$dir/jailer" "$jailer_sha"
		return
	fi
	tmp=$(scratch_dir "$cache" .fc)
	scratch+=("$tmp")
	run curl -fsSL --proto =https -o "$tmp/fc.tgz" "$fc_url"
	run check "$tmp/fc.tgz" "$fc_tgz_sha"
	run tar -xzf "$tmp/fc.tgz" -C "$tmp" "$rel/firecracker-$fc_version-x86_64" \
		"$rel/jailer-$fc_version-x86_64"
	run check "$tmp/$rel/firecracker-$fc_version-x86_64" "$firecracker_sha"
	run check "$tmp/$rel/jailer-$fc_version-x86_64" "$jailer_sha"
	run mkdir -p "$dir"
	run mv "$tmp/$rel/firecracker-$fc_version-x86_64" "$dir/firecracker"
	run mv "$tmp/$rel/jailer-$fc_version-x86_64" "$dir/jailer"
}

# fetch_kernel puts the pinned guest kernel in the cache, from its tag's release (ruling R17)
fetch_kernel() {
	local dir=$cache/$kernel_tag record tmp
	record=$(sed -n 's/.*"vmlinux_sha256": *"\([0-9a-f]\{64\}\)".*/\1/p' \
		"$kernel_records/$kernel_tag.json") || true
	[[ $record == "$kernel_sha" ]] ||
		die "KERNEL_SHA256 in pins.conf is not the vmlinux_sha256 of builds/$kernel_tag.json"
	if ((!dry)) && [[ -f $dir/vmlinux ]]; then
		check "$dir/vmlinux" "$kernel_sha"
		return
	fi
	tmp=$(scratch_dir "$cache" .kernel)
	scratch+=("$tmp")
	run gh release download "$kernel_tag" -R "$kernel_repo" -p "$kernel_asset" -D "$tmp"
	run check "$tmp/$kernel_asset" "$kernel_sha"
	run mkdir -p "$dir"
	run mv "$tmp/$kernel_asset" "$dir/vmlinux"
}

# build writes the test binary, copies of the package's folder and deploy/host, and the binaries
build() {
	local dir=\<dir\> runner=\<run\>
	if ((!dry)); then
		dir=$(GOWORK=off GOOS=linux GOARCH=amd64 go list -f '{{.Dir}}' "$pkg")
		runner=$(GOWORK=off go list -m -f '{{.Dir}}' github.com/bugnet-sh/bugnet-run)
	fi
	run env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
		go test -c -o "$stage/pkg.test" "$pkg"
	run env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 \
		go build -C "$runner" -trimpath -o "$stage/bugnet-run" ./cmd/bugnet-run
	if ((!dry)) && [[ ! -x $stage/pkg.test ]]; then
		die "$pkg has no tests to build"
	fi
	run cp -R "$dir" "$stage/pkg"
	run cp -R "$here/../../deploy/host" "$stage/deploy-host"
	run cp "$cache/firecracker-$fc_version/firecracker" "$cache/firecracker-$fc_version/jailer" \
		"$cache/$kernel_tag/vmlinux" "$here/host-test.sh" "$stage/"
	if ((dry)); then
		printf '+ write %s/SHA256SUMS, regex, timeout and long\n' "$stage"
		return
	fi
	printf '%s  firecracker\n%s  jailer\n%s  vmlinux\n' "$firecracker_sha" "$jailer_sha" \
		"$kernel_sha" >"$stage/SHA256SUMS"
	printf '%s\n' "$regex" >"$stage/regex"
	printf '%s\n' "$timeout" >"$stage/timeout"
	printf '%s\n' "$long" >"$stage/long"
}

# remote_cmd unpacks the stage on the host, runs its --remote half and removes the stage
# shellcheck disable=SC2016
remote_cmd='d=$(mktemp -d /var/tmp/bugnet-host-test-stage.XXXXXX) || exit 1
if tar -xf - -C "$d"; then bash "$d/host-test.sh" --remote "$d"; s=$?; else s=1; fi
sudo -n rm -rf -- "$d"
exit $s'

send() {
	local args=()
	read -r -a args <<<"$ssh_line"
	if ((dry)); then
		printf '+ tar -C %s -cf - . | ssh %s host-test.sh --remote\n' "$stage" "$ssh_line"
		return
	fi
	# shellcheck disable=SC2029
	COPYFILE_DISABLE=1 tar --no-xattrs -C "$stage" -cf - . | ssh "${args[@]}" "$remote_cmd"
}

# lock lets one run at a time hold the shared bin folder on the host
lock() {
	exec 9>>"$lock"
	flock -n 9 || die "another host-test.sh run holds $lock"
}

remote_cleanup() {
	sudo -n rm -rf -- "$bin" || true
	sudo -n rmdir --ignore-fail-on-non-empty -- "$base" 2>/dev/null || true
}

# remote is the half that runs on the host, in the unpacked stage d
remote() {
	local d=$1 regex=$2 timeout=$3 long=$4 status=0
	run lock "$lock"
	if ((!dry)); then
		trap remote_cleanup EXIT
		trap 'exit 129' HUP INT TERM
		[[ ! -L $base ]] || die "$base is a symlink"
	fi
	run sudo -n install -d -m 0755 -o root -g root "$base" "$bin"
	if ((!dry)) && [[ $(stat -c %u "$base") != 0 || -L $bin ]]; then
		die "$base is not root's own folder"
	fi
	run sudo -n install -m 0755 -o root -g root "$d/firecracker" "$d/jailer" "$bin/"
	run sudo -n install -m 0644 -o root -g root "$d/vmlinux" "$bin/"
	run cd "$bin"
	run sha256sum --strict --quiet -c "$d/SHA256SUMS"
	run sudo -n install -m 0755 -o root -g root "$d/bugnet-run" "$bin/"
	run cd "$d/pkg"
	[[ $long == 0 || $long == 1 ]] || die "BUGNET_HOST_LONG must be 0 or 1"
	run sudo -n env BUGNET_HOST_LIVE=1 BUGNET_HOST_LONG="$long" BUGNET_HOST_BIN="$bin" \
		../pkg.test -test.run "$regex" -test.timeout "$timeout" -test.v </dev/null || status=$?
	if ((dry)); then
		run sudo -n rm -rf -- "$bin"
	fi
	return "$status"
}

case ${1:-} in
--dry-run)
	dry=1
	shift
	;;
--remote)
	[[ $# -eq 2 ]] || die "usage: host-test.sh --remote <stage>"
	remote "$2" "$(cat "$2/regex")" "$(cat "$2/timeout")" "$(cat "$2/long")"
	exit
	;;
esac
[[ $# -eq 2 && -n $1 && -n $2 ]] || die "$usage"
[[ $timeout =~ ^[0-9]+[smh]$ ]] || die "BUGNET_HOST_TEST_TIMEOUT must be a count and s, m or h"
[[ $long == 0 || $long == 1 ]] || die "BUGNET_HOST_LONG must be 0 or 1"
pkg=$1
regex=$2

fc_version=$(pin FC_VERSION)
fc_url=$(pin FC_URL)
fc_tgz_sha=$(pin FC_TGZ_SHA256)
firecracker_sha=$(pin FIRECRACKER_SHA256)
jailer_sha=$(pin JAILER_SHA256)
kernel_tag=$(pin KERNEL_TAG)
kernel_repo=$(pin KERNEL_REPO)
kernel_asset=$(pin KERNEL_ASSET)
kernel_sha=$(pin KERNEL_SHA256)

trap local_cleanup EXIT
stage=$(scratch_dir "${TMPDIR:-/tmp}" bugnet-host-test)
fetch_fc
fetch_kernel
build
send
if ((dry)); then
	remote "<host stage>" "$regex" "$timeout" "$long"
fi
