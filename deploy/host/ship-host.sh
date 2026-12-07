#!/usr/bin/env bash
# Ships the self host daemon to 62.210.129.131 over the admin SSH, or rolls it back (spec 8.2)
#
#   deploy/host/ship-host.sh [--dry-run] [--rollback | --first] [flags]
#     --version V     the release's name, default <UTC date>-<router commit>
#     --keys DIR      the server folder of bugnet-dev mtls init --host, the API's pair and CA
#     --env FILE      host.env lines, BUGNET_HOST_PING_URL, BUGNET_HOST_FAIL_URL, BUGNET_IMAGE_TOKEN
#     --relay DIR     the relay's pair as bugnet-certs writes it, fullchain.pem and key.pem
#     --allow-branch  ships a router checkout off deploy/prod, with a warning
#
# A ship builds bugnet-host and bugnet-hostctl for linux/amd64 from router/host and copies them,
# the Firecracker, jailer and guest kernel of pins.conf, deploy/host and the mining list as
# committed to /opt/bugnet/host/<version>/, whose SHA256SUMS the server checks
# It then switches current, installs the settings and units, cordons, waits for creates in
# flight, restarts the core, the relay and the log drain, records fc-shipped, waits for
# bugnet-hostctl status to read ok and uncordons
# --first has no core to cordon, it makes the pool with setup-host.sh --pool and starts the units
# --rollback switches current back to previous the same way, building and copying nothing
# Production ships run from the router on deploy/prod in lanes/c1, clean, like ship.sh
# --dry-run prints each step, reading the server over SSH and changing nothing anywhere
# BUGNET_HOST_SSH holds the ssh arguments with the destination last
# BUGNET_HOST_TEST_CACHE moves the cache of pinned binaries, which host-test.sh fills too
# BUGNET_HOST_ROOT moves every server path under a test folder, with --dry-run only
set -euo pipefail

usage="usage: ship-host.sh [--dry-run] [--rollback | --first] [--version V] [--keys DIR]
       [--env FILE] [--relay DIR] [--allow-branch]"
base=/opt/bugnet/host
current=$base/current
previous=$base/previous
etc=/etc/bugnet-host
state=/var/lib/bugnet-host
unit_dir=/etc/systemd/system
core_units=(bugnet-host.service bugnet-host-relay.socket bugnet-host-relay.service
	bugnet-host-logs.service)
restart_units=(bugnet-host.service bugnet-host-relay.service bugnet-host-logs.service)
timers=(bugnet-host-window.timer bugnet-host-ping.timer bugnet-host-fcwatch.timer)
# The lines host.env takes, the heartbeat's two addresses being needed (R54)
env_allowed="BUGNET_HOST_PING_URL BUGNET_HOST_FAIL_URL BUGNET_IMAGE_TOKEN"
env_needed="BUGNET_HOST_PING_URL BUGNET_HOST_FAIL_URL"
server_keys="host-ca.pem host-server.pem host-server-key.pem"
# The router's [self] ready_timeout, the longest a create may still run once cordoned
ready_timeout=60
# How long the restarted core may take to answer, its recovery adopting every VM first
hold_wait=600
status_wait=180
relay_wait=30
# systemd's default TimeoutStopSec twice, as the relay and log drain stop before the core
stop_wait=180
# The longest one control call runs, as bugnet-hostctl waits an hour on a core that never answers
call_wait=30
# A ship refuses a drain_by this close, its longest run from check to uncordon, six calls late too
window_guard=$((ready_timeout + 2 + stop_wait + hold_wait + relay_wait + status_wait + 60 +
	6 * call_wait))
# The window time a core saved this boot, read while no core answers status, on tmpfs
saved_window=/run/bugnet-host/window.json
# The cordon reasons a ship sets, while it runs and once its status wait failed
ship_reason=ship-host
fail_reason="ship-host status not ok"
# An earlier cordon a ship carries is cut to this many bytes, so the failed wait's fits in 200
held_max=170
# The server half's lock, in a folder root's alone to write, and its log, which outlives an SSH drop
lock=/run/bugnet-ship-host.lock
log=/var/log/bugnet-ship-host.log
version_re='^[A-Za-z0-9][A-Za-z0-9.-]{0,63}$'

dry=0
root=
# The Mac's scratch folder, the stage the server gets inside it, removed at exit
work=
stage=

die() {
	printf 'ship-host.sh: %s\n' "$*" >&2
	exit 1
}

say() {
	printf 'ship-host.sh: %s\n' "$*"
}

# run prints a command under --dry-run and runs it otherwise, never on the script's stdin
run() {
	if ((dry)); then
		printf '+ %s\n' "$*"
	else
		"$@" </dev/null
	fi
}

# hostctl runs one control call, ended after call_wait with 124, never on the script's stdin
hostctl() {
	timeout "$call_wait" "$@" </dev/null
}

sha() {
	if command -v sha256sum >/dev/null; then
		sha256sum "$1"
	else
		shasum -a 256 "$1"
	fi | cut -d ' ' -f 1
}

# clean_version trims a Firecracker version and drops a leading Firecracker v or v (R39)
clean_version() {
	printf '%s' "$1" | head -n 1 | tr -d '\r' |
		sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^Firecracker[[:space:]]*//' \
			-e 's/^v//'
}

# good_version refuses the two link names and the .new names a switch renames from
good_version() {
	[[ $1 =~ $version_re && $1 != current && $1 != previous && $1 != *.new ]]
}

#### The Mac's half

# pin prints one value of pins.conf, which is read as data and never run
pin() {
	local line
	line=$(grep -E "^$1=" "$pins" | tail -n 1) || die "pins.conf has no $1"
	line=${line#*=}
	line=${line#\"}
	printf '%s' "${line%\"}"
}

# checkouts refuses changes that would ship, and a router off deploy/prod without --allow-branch
checkouts() {
	local name dir bad='' new branch
	for name in router proto run; do
		dir=$parent/$name
		[[ -d $dir ]] || die "$dir is missing, ship-host.sh builds from the checkouts beside router"
		if [[ -n $(git -C "$dir" status --porcelain -uno) ]]; then
			bad="$bad $name has uncommitted changes,"
		fi
		if [[ $name == router ]]; then
			new=$(git -C "$dir" ls-files --others --exclude-standard -- host deploy/host \
				deploy/vps/config/mining-pools.txt)
		else
			new=$(git -C "$dir" ls-files --others --exclude-standard |
				grep -E '(\.go|(^|/)go\.(mod|sum))$') || true
		fi
		if [[ -n $new ]]; then
			bad="$bad $name has untracked files that would ship, $(printf '%s' "$new" |
				head -n 3 | tr '\n' ' ')"
		fi
	done
	[[ -z $bad ]] || die "${bad# } so nothing ships, commit or remove them first"
	branch=$(git -C "$router" branch --show-current)
	if [[ $branch != deploy/prod ]]; then
		((allow_branch)) || die "router is on ${branch:-a detached HEAD}, production ships" \
			"from deploy/prod in lanes/c1, or pass --allow-branch"
		printf 'ship-host.sh: WARNING: --allow-branch ships router from %s\n' \
			"${branch:-a detached HEAD}" >&2
	fi
}

# check_pins refuses an identity called over TCP with no pin, whose core serves no TCP (S13)
check_pins() {
	local missing
	missing=$(awk -F '"' '
		function flush() {
			if (id && from != "local" && (length(pin) != 64 || pin ~ /[^0-9a-f]/)) {
				printf "%s ", name
			}
			id = 0
		}
		/^\[\[identities\]\]/ { flush(); id = 1; name = ""; from = ""; pin = ""; next }
		/^\[/ { flush(); next }
		id && /^name *=/ { name = $2 }
		id && /^from *=/ { from = $2 }
		id && /^cert_sha256 *=/ { pin = $2 }
		END { flush() }' "$1")
	[[ -z $missing ]] || die "host.toml pins no certificate for ${missing% }, so the core" \
		"would serve no TCP, commit the pins bugnet-dev mtls init --host printed"
}

# check_mining_list fails unless the list holds IPv4 addresses or ranges, at most 10,000
check_mining_list() {
	local line n=0 re='^[0-9]{1,3}(\.[0-9]{1,3}){3}(/[0-9]{1,2})?$'
	[[ -f $1 ]] || die "$1 is missing"
	while IFS= read -r line || [[ -n $line ]]; do
		line=${line%%#*}
		line=${line//[[:space:]]/}
		if [[ -z $line ]]; then
			continue
		fi
		[[ $line =~ $re ]] || die "$1 holds $line, which is no IPv4 address or range"
		n=$((n + 1))
	done <"$1"
	((n <= 10000)) || die "$1 holds $n ranges, the slots take at most 10,000"
}

# read_env checks a file of host.env lines and prints their names, never a value
read_env() {
	local line name value names=''
	[[ -f $1 ]] || die "$1 is missing"
	while IFS= read -r line || [[ -n $line ]]; do
		if [[ -z ${line//[[:space:]]/} || $line == \#* ]]; then
			continue
		fi
		name=${line%%=*}
		[[ $line == *=* && $name =~ ^[A-Z][A-Z0-9_]*$ ]] ||
			die "$1 holds a line that is not NAME=value"
		[[ " $env_allowed " == *" $name "* ]] ||
			die "$1 names $name, host.env takes $env_allowed alone"
		value=${line#*=}
		case $value in
		'' | *[[:space:]]* | *\"* | *\'*) die "$1 gives $name an empty value or one with a space" \
			"or a quote" ;;
		esac
		[[ ,$names, != *,$name,* ]] || die "$1 names $name twice"
		names=${names:+$names,}$name
	done <"$1"
	[[ -n $names ]] || die "$1 holds no line"
	printf '%s' "$names"
}

# check_inputs checks the server pair, the relay pair and the host.env lines given
check_inputs() {
	local f
	if [[ -n $keys_dir ]]; then
		for f in $server_keys; do
			[[ -f $keys_dir/$f ]] || die "$keys_dir/$f is missing, give the server folder that" \
				"bugnet-dev mtls init --host wrote"
		done
	fi
	if [[ -n $relay_dir ]]; then
		for f in fullchain.pem key.pem; do
			[[ -f $relay_dir/$f ]] || die "$relay_dir/$f is missing, give the folder bugnet-certs" \
				"keeps for h1.hosts.bugnet.sh"
		done
	fi
	if [[ -n $env_file ]]; then
		env_names=$(read_env "$env_file")
	fi
}

# fetch_fc puts the pinned firecracker and jailer in the cache, out of the checked release archive
fetch_fc() {
	local dir=$cache/firecracker-$fc_tag rel=release-$fc_tag-x86_64 tmp=$work/fc
	if ((!dry)) && [[ -f $dir/firecracker && -f $dir/jailer ]]; then
		check "$dir/firecracker" "$firecracker_sha"
		check "$dir/jailer" "$jailer_sha"
		return
	fi
	run mkdir -p "$tmp"
	run curl -fsSL --proto =https -o "$tmp/fc.tgz" "$fc_url"
	run check "$tmp/fc.tgz" "$fc_tgz_sha"
	run tar -xzf "$tmp/fc.tgz" -C "$tmp" "$rel/firecracker-$fc_tag-x86_64" \
		"$rel/jailer-$fc_tag-x86_64"
	run check "$tmp/$rel/firecracker-$fc_tag-x86_64" "$firecracker_sha"
	run check "$tmp/$rel/jailer-$fc_tag-x86_64" "$jailer_sha"
	run mkdir -p "$dir"
	run mv "$tmp/$rel/firecracker-$fc_tag-x86_64" "$dir/firecracker"
	run mv "$tmp/$rel/jailer-$fc_tag-x86_64" "$dir/jailer"
}

# fetch_kernel puts the pinned guest kernel in the cache, from its tag's release (ruling R17)
fetch_kernel() {
	local dir=$cache/$kernel_tag record tmp=$work/kernel
	record=$(sed -n 's/.*"vmlinux_sha256": *"\([0-9a-f]\{64\}\)".*/\1/p' \
		"$router/deploy/kernel/builds/$kernel_tag.json") || true
	[[ $record == "$kernel_sha" ]] ||
		die "KERNEL_SHA256 in pins.conf is not the vmlinux_sha256 of builds/$kernel_tag.json"
	if ((!dry)) && [[ -f $dir/vmlinux ]]; then
		check "$dir/vmlinux" "$kernel_sha"
		return
	fi
	run mkdir -p "$tmp"
	run gh release download "$kernel_tag" -R "$kernel_repo" -p "$kernel_asset" -D "$tmp"
	run check "$tmp/$kernel_asset" "$kernel_sha"
	run mkdir -p "$dir"
	run mv "$tmp/$kernel_asset" "$dir/vmlinux"
}

# check fails unless a file's SHA-256 is the pinned one
check() {
	local got
	got=$(sha "$1")
	[[ $got == "$2" ]] || die "$1 has sha256 $got, not the pinned $2"
}

# build writes the two binaries, the pinned ones, the sums and the committed deploy files
build() {
	local f
	# CGO_ENABLED=0, since the relay's and the drain's seccomp filters assume no cgo (R36)
	run env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -C "$router/host" \
		-trimpath -o "$stage/" ./cmd/bugnet-host ./cmd/bugnet-hostctl
	run cp "$cache/firecracker-$fc_tag/firecracker" "$cache/firecracker-$fc_tag/jailer" \
		"$cache/$kernel_tag/vmlinux" "$stage/"
	if ((dry)); then
		printf '+ write %s/SHA256SUMS, bugnet-host bugnet-hostctl firecracker jailer vmlinux\n' \
			"$stage"
		printf '+ git -C %s archive HEAD deploy/host deploy/vps/config/mining-pools.txt' "$router"
		printf ' | tar -x -C %s\n' "$stage"
		printf '+ write %s/COMMITS, the commits of router, proto and run\n' "$stage"
	else
		{
			printf '%s  bugnet-host\n' "$(sha "$stage/bugnet-host")"
			printf '%s  bugnet-hostctl\n' "$(sha "$stage/bugnet-hostctl")"
			printf '%s  firecracker\n%s  jailer\n%s  vmlinux\n' "$firecracker_sha" \
				"$jailer_sha" "$kernel_sha"
		} >"$stage/SHA256SUMS"
		# the tree is clean, so HEAD's deploy files are the ones checked out
		git -C "$router" archive HEAD deploy/host deploy/vps/config/mining-pools.txt |
			tar -x -C "$stage"
		rm -f "$stage"/deploy/host/*_test.go
		printf '%s' "$commits" >"$stage/COMMITS"
	fi
	if [[ -n $keys_dir ]]; then
		run mkdir -m 0700 "$stage/keys"
		for f in $server_keys; do
			run cp "$keys_dir/$f" "$stage/keys/"
		done
	fi
	if [[ -n $relay_dir ]]; then
		run mkdir -m 0700 "$stage/relay"
		run cp "$relay_dir/fullchain.pem" "$relay_dir/key.pem" "$stage/relay/"
	fi
	if [[ -n $env_file ]]; then
		# the checked NAME=value lines alone, never printed
		if ((dry)); then
			printf '+ write %s/env.add (0600), the lines %s\n' "$stage" "${env_names//,/ }"
		else
			(umask 077 && grep -E '^[A-Z][A-Z0-9_]*=' "$env_file" >"$stage/env.add")
		fi
	fi
}

# unit_list prints a systemd folder's services, sockets and timers, the mounts being setup-host's
unit_list() {
	local u out=''
	for u in "$1"/*.service "$1"/*.socket "$1"/*.timer "$1"/*.slice; do
		if [[ -f $u ]]; then
			out=${out:+$out,}${u##*/}
		fi
	done
	printf '%s' "$out"
}

# on_server runs this script's server half over ssh, sent on stdin, with its flags and values
on_server() {
	local flags=''
	if ((dry)); then
		flags=' --dry-run'
	fi
	# shellcheck disable=SC2029 # the command is built here on purpose
	ssh "${args[@]}" "sudo -n bash -s -- --remote$flags $*" <"$self"
}

local_main() {
	local mode=ship version='' allow_branch=0 keys_dir='' env_file='' relay_dir='' env_names=-
	local here router parent pins args dest self commits remote k r units fc
	local fc_tag fc_url fc_tgz_sha firecracker_sha jailer_sha kernel_tag kernel_repo
	local kernel_asset kernel_sha cache
	while (($#)); do
		case $1 in
		--dry-run) dry=1 ;;
		--rollback | --first)
			[[ $mode == ship ]] || die "$usage"
			mode=${1#--}
			;;
		--version) version=${2:?--version needs a value} && shift ;;
		--keys) keys_dir=${2:?--keys needs a folder} && shift ;;
		--env) env_file=${2:?--env needs a file} && shift ;;
		--relay) relay_dir=${2:?--relay needs a folder} && shift ;;
		--allow-branch) allow_branch=1 ;;
		-h | --help)
			printf '%s\n' "$usage"
			return 0
			;;
		*) die "$usage" ;;
		esac
		shift
	done
	[[ -z ${BUGNET_HOST_ROOT:-} ]] || ((dry)) || die "BUGNET_HOST_ROOT works only with --dry-run"
	self=${BASH_SOURCE[0]}
	here=$(cd "$(dirname "$self")" && pwd)
	self=$here/ship-host.sh
	router=$(cd "$here/../.." && pwd)
	parent=$(dirname "$router")
	pins=$router/deploy/host/pins.conf
	read -r -a args <<<"${BUGNET_HOST_SSH:-"-i $HOME/.ssh/bugnet_sandbox -o BatchMode=yes \
bugnet@62.210.129.131"}"
	dest=${args[${#args[@]} - 1]}
	if [[ $mode == rollback ]]; then
		[[ -z $version$keys_dir$env_file$relay_dir ]] ||
			die "--rollback takes the previous release whole, with no --version, --keys, --env or" \
				"--relay"
		say "rolling $dest back to its previous release"
		on_server --check rollback - - - - 0 0 -
		on_server rollback - - - - 0 0 -
		return
	fi

	checkouts
	check_pins "$router/deploy/host/host.toml"
	check_mining_list "$router/deploy/vps/config/mining-pools.txt"
	check_inputs
	if [[ -z $version ]]; then
		version=$(date -u +%Y%m%d-%H%M)-$(git -C "$router" rev-parse --short HEAD)
	fi
	good_version "$version" || die "a version is letters, digits, . and -, never current," \
		"previous or a name ending in .new"
	fc_tag=$(pin FC_VERSION)
	fc_url=$(pin FC_URL)
	fc_tgz_sha=$(pin FC_TGZ_SHA256)
	firecracker_sha=$(pin FIRECRACKER_SHA256)
	jailer_sha=$(pin JAILER_SHA256)
	kernel_tag=$(pin KERNEL_TAG)
	kernel_repo=$(pin KERNEL_REPO)
	kernel_asset=$(pin KERNEL_ASSET)
	kernel_sha=$(pin KERNEL_SHA256)
	fc=$(clean_version "$fc_tag")
	cache=${BUGNET_HOST_TEST_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/bugnet-host-test}
	commits="bugnet-router:$(git -C "$router" rev-parse HEAD) \
$(git -C "$router" branch --show-current)
bugnet-proto:$(git -C "$parent/proto" rev-parse HEAD)
bugnet-run:$(git -C "$parent/run" rev-parse HEAD)
"
	units=$(unit_list "$router/deploy/host/systemd")
	k=0
	r=0
	[[ -z $keys_dir ]] || k=1
	[[ -z $relay_dir ]] || r=1
	say "shipping $version to $dest as $mode, Firecracker $fc"
	# the server's own checks first, so a refusal comes before any build or copy
	on_server --check "$mode" "$version" "$fc" - - "$k" "$r" "$env_names"

	if ((dry)); then
		work='<work>'
		stage='<stage>'
	else
		work=$(mktemp -d "${TMPDIR:-/tmp}/bugnet-ship-host.XXXXXX")
		trap 'rm -rf -- "$work"' EXIT
		stage=$work/stage
		mkdir "$stage"
	fi
	fetch_fc
	fetch_kernel
	build
	if ((dry)); then
		printf '+ tar -C %s -cf - . | ssh %s, unpacked in a temp folder for the server half\n' \
			"$stage" "${args[*]}"
		on_server "$mode" "$version" "$fc" - "$units" "$k" "$r" "$env_names"
		return
	fi
	say "copying the release to $dest"
	remote="$mode $version $fc \"\$d\" $units $k $r $env_names"
	# shellcheck disable=SC2016 # $d and $s expand on the server
	COPYFILE_DISABLE=1 tar --no-xattrs -C "$stage" -cf - . | ssh "${args[@]}" \
		'd=$(mktemp -d /var/tmp/bugnet-ship-host.XXXXXX) || exit 1
if tar -xf - -C "$d"; then
	sudo -n bash "$d/deploy/host/ship-host.sh" --remote '"$remote"'
	s=$?
else
	s=1
fi
sudo -n rm -rf -- "$d"
exit $s'
	if [[ -n $keys_dir ]]; then
		say "the server holds the API's pair now, delete the Mac's copy of" \
			"$keys_dir/host-server-key.pem"
	fi
	if [[ -n $relay_dir ]]; then
		say "the relay holds its pair now, delete the Mac's copy of $relay_dir/key.pem"
	fi
}

#### The server's half, run as root

enabled() {
	systemctl is-enabled -q "$1" >/dev/null 2>&1
}

active() {
	systemctl is-active -q "$1" >/dev/null 2>&1
}

# put writes stdin to a file whose content differs, by a temp file and a rename
put() {
	local path=$1 mode=$2 owner=$3 want have tmp
	want=$(
		cat
		printf x
	)
	want=${want%x}
	if [[ -f $root$path ]]; then
		have=$(
			cat "$root$path"
			printf x
		)
		if [[ ${have%x} == "$want" ]]; then
			return 0
		fi
	fi
	if ((dry)); then
		printf '+ write %s (%s %s)\n' "$path" "$mode" "$owner"
		printf '%s' "$want" | sed 's/^/  | /'
		return 0
	fi
	tmp=$(mktemp "$path.XXXXXX")
	printf '%s' "$want" >"$tmp"
	chmod "$mode" "$tmp"
	chown "$owner" "$tmp"
	mv -f "$tmp" "$path"
}

# link_target prints the release a link of the base folder names, empty for none
link_target() {
	local t
	if [[ ! -L $root$1 ]]; then
		return 0
	fi
	t=$(readlink "$root$1")
	good_version "$t" || die "$1 names $t, which is no release of $base"
	printf '%s' "$t"
}

# release_fc prints the Firecracker version a release on the server pins
release_fc() {
	local v
	v=$(sed -n 's/^FC_VERSION=//p' "$root$1/deploy/host/pins.conf" 2>/dev/null | tail -n 1) ||
		true
	v=$(clean_version "${v//\"/}")
	[[ $v =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "$1/deploy/host/pins.conf names no FC_VERSION"
	printf '%s' "$v"
}

# preflight refuses before any change when the server lacks what the release needs to start
preflight() {
	local n missing=''
	[[ -d $root$etc ]] || die "$etc is missing, run setup-host.sh first"
	[[ -d $root$state/relay ]] || die "$state/relay is missing, run setup-host.sh first (R37)"
	if ((!keys)); then
		for n in $server_keys; do
			[[ -f $root$state/keys/$n ]] || missing="$missing $n"
		done
		[[ -z $missing ]] || die "$state/keys lacks$missing, give --keys with the server folder" \
			"of bugnet-dev mtls init --host"
	fi
	if ((!relay)) && [[ ! -f $root$state/relay/gate.pem ]]; then
		die "$state/relay holds no gate.pem, give --relay with the relay's fullchain.pem and" \
			"key.pem, or the status never reads ok"
	fi
	for n in $env_needed; do
		if [[ ,$names, != *,$n,* ]] && ! grep -q "^$n=." "$root$etc/host.env" 2>/dev/null; then
			missing="$missing $n"
		fi
	done
	[[ -z $missing ]] || die "$etc/host.env lacks$missing, give --env with its lines"
}

# fc_note says when the Firecracker shipped changes, which leaves every template not ready (R65)
fc_note() {
	local shipped
	if [[ ! -f $root$state/fc-shipped ]]; then
		return 0
	fi
	shipped=$(clean_version "$(head -c 256 "$root$state/fc-shipped")")
	if [[ $shipped == "$fc" ]]; then
		return 0
	fi
	fc_changed=$shipped
	if ((!check)); then
		return 0
	fi
	say "Firecracker $fc replaces $shipped, so every template of every image version goes not" \
		"ready once the core restarts, while live VMs keep the Firecracker they run"
	say "build a new image version at once with scripts/image.sh build self, then list it in" \
		"[images] accept"
}

# install_release puts the stage's files in the release folder, root's alone to write
install_release() {
	local dir=$base/$version
	if [[ ! -d $root$base ]]; then
		run install -d -m 0755 -o root -g root "$base"
	fi
	run install -d -m 0755 -o root -g root "$dir"
	# executable by others, since the memory copier execs bugnet-host as nobody (R36)
	run install -m 0755 -o root -g root "$stage/bugnet-host" "$stage/bugnet-hostctl" \
		"$stage/firecracker" "$stage/jailer" "$dir/"
	run install -m 0644 -o root -g root "$stage/vmlinux" "$stage/SHA256SUMS" "$stage/COMMITS" \
		"$dir/"
	run cp -R "$stage/deploy" "$dir/deploy"
	run chown -R root:root "$dir/deploy"
	run chmod -R go-w "$dir/deploy"
}

check_sums() {
	if ((dry)); then
		printf '+ cd %s && sha256sum --strict --quiet -c SHA256SUMS\n' "$1"
		return 0
	fi
	(cd "$1" && sha256sum --strict --quiet -c SHA256SUMS) || die "the sums of $1 do not hold"
}

# switch points current at a release and previous at the one it leaves, each by a rename
switch() {
	run ln -sfn "$1" "$current.new"
	run mv -T "$current.new" "$current"
	if [[ -n $2 ]]; then
		run ln -sfn "$2" "$previous.new"
		run mv -T "$previous.new" "$previous"
	fi
}

# install_settings installs a release's host.toml, mining list and units, then reloads systemd
install_settings() {
	local dir=$1 u list=()
	# bnlogs reads host.toml through the group bugnet-host (R36)
	run install -m 0640 -o root -g bugnet-host "$dir/deploy/host/host.toml" "$etc/host.toml"
	# the list check-host.sh compares, the one each slot's rules drop (S4)
	run install -m 0644 -o root -g root "$dir/deploy/vps/config/mining-pools.txt" \
		"$etc/mining-pools.txt"
	IFS=, read -r -a list <<<"$units"
	u=bugnet-host-relay.socket
	if [[ -f $root$dir/deploy/host/systemd/$u ]] &&
		! cmp -s "$root$dir/deploy/host/systemd/$u" "$root$unit_dir/$u"; then
		socket_new=1
	fi
	for u in ${list[@]+"${list[@]}"}; do
		run install -m 0644 -o root -g root "$dir/deploy/host/systemd/$u" "$unit_dir/$u"
	done
	run systemctl daemon-reload
}

# install_keys installs the API's pair and the client CA from the server folder (R36, S23)
install_keys() {
	local k=$state/keys
	run install -d -m 0700 -o root -g root "$k"
	run install -m 0644 -o root -g root "$stage/keys/host-ca.pem" "$stage/keys/host-server.pem" \
		"$k/"
	run install -m 0600 -o root -g root "$stage/keys/host-server-key.pem" "$k/"
}

# merge_env replaces host.env's lines of the names given and keeps the others, never printed
merge_env() {
	local file=$etc/host.env tmp
	if ((dry)); then
		printf '+ write %s (0600 root:root), the lines %s, values not shown\n' "$file" \
			"${names//,/ }"
		return 0
	fi
	tmp=$(mktemp "$file.XXXXXX")
	{
		if [[ -f $file ]]; then
			grep -v -E "^(${names//,/|})=" "$file" || true
		fi
		cat "$stage/env.add"
	} >"$tmp"
	chmod 0600 "$tmp"
	chown root:root "$tmp"
	mv -f "$tmp" "$file"
}

# wait_creates waits while a VM record reads creating, at most the router's ready_timeout
wait_creates() {
	local end
	if ((dry)); then
		printf '+ wait up to %d s while a record in %s/vms reads creating\n' "$ready_timeout" \
			"$state"
		return 0
	fi
	# a create admitted just before the cordon writes its record a moment later
	sleep 2
	end=$((SECONDS + ready_timeout))
	while ((SECONDS < end)); do
		if ! grep -l -s -F '"state":"creating"' "$state"/vms/*.json >/dev/null; then
			return 0
		fi
		sleep 1
	done
	say "a create still runs after $ready_timeout s, the restart ends it and the router has" \
		"given up on it"
}

# cordon_parts prints each part of a cordon's reason, which the core joins by semicolon and space
cordon_parts() {
	local r=$1
	while [[ $r == *'; '* ]]; do
		printf '%s\n' "${r%%; *}"
		r=${r#*; }
	done
	if [[ -n $r ]]; then
		printf '%s\n' "$r"
	fi
}

# problems_of prints the problem lines of a status answer but its cordon's
problems_of() {
	sed -n 's/^problem: //p' <<<"$1" | grep -v '^cordoned: ' || true
}

# cordon_of prints the cordon's reason of a status answer, empty while it takes creates
cordon_of() {
	sed -n 's/^cordoned: //p' <<<"$1"
}

# own_part answers whether a cordon part is one a ship sets
own_part() {
	[[ $1 == "$ship_reason" || $1 == "$fail_reason" ]]
}

# auto_part answers whether the core sets a cordon part itself, so a restarted core reads it anew
auto_part() {
	# a stray VMM's hold is carried, since a restarted core reads its record ended (adv r4 I1)
	local vm_hold='^(VM [^ ]+ unread|status of [^ ]+): '
	# a failed disk is carried, since a new core misses its kernel line once the ring wraps (adv I1)
	case $1 in
	'recovery has not finished' | 'the Firecracker version is unread'* | \
		'the thin pool is full' | 'host table missing or changed: '* | window)
		return 0
		;;
	# recovery's holds, each cleared by the sweep once its check passes (adv r3 M1)
	'host table missing: '* | 'host table changed: it reads '* | 'host table unchecked: '* | \
		'jail tmpfs: '* | 'jail tmpfs unread: '* | 'chrony unsynced' | 'chrony unsynced: '* | \
		'origins not attached: '* | 'templates not read back: '* | 'orphans unread: '* | \
		"the sweep's status wait ran out, the next sweep waits again" | \
		*'the record did not read')
		return 0
		;;
	esac
	[[ $1 =~ $vm_hold ]]
}

# has_part answers whether a cordon's reason holds a part
has_part() {
	local p
	while IFS= read -r p; do
		if [[ $p == "$2" ]]; then
			return 0
		fi
	done < <(cordon_parts "$1")
	return 1
}

# kept_cordon prints the cordon parts a restart may forget, an operator's, an escape's, a disk's
kept_cordon() {
	local p out=''
	while IFS= read -r p; do
		if [[ -n $p ]] && ! own_part "$p" && ! auto_part "$p" && ! has_part "$out" "$p"; then
			out=${out:+$out; }$p
		fi
	done < <(cordon_parts "$1")
	printf '%s' "$out"
}

# reason_text keeps the printable ASCII of a cordon reason, at most $2 bytes, as the core takes it
reason_text() {
	printf '%s' "$1" | LC_ALL=C tr -cd '\040-\176' | head -c "$2"
}

# hold_reason prints the cordon a ship holds the core with, an earlier one kept
hold_reason() {
	printf '%s' "${held:-$ship_reason}"
}

# far answers whether a time is more than window_guard away
far() {
	local now at
	now=$(date -u +%s)
	at=$(date -u -d "$1" +%s) || die "the core's time $1 reads as no time"
	((at - now > window_guard))
}

# read_saved holds a ship off the window time a core saved, while no core answers status (adv M2)
read_saved() {
	local drain
	if [[ ! -f $root$saved_window ]]; then
		return 0
	fi
	drain=$(head -c 4096 "$root$saved_window" | sed -n 's/.*"drain_by":"\([^"]*\)".*/\1/p')
	if [[ -z $drain || $drain == 0001-* ]] || far "$drain"; then
		return 0
	fi
	# a rollback is the way back from a core that does not answer, and no window runs without one
	if [[ $mode == rollback ]]; then
		say "the window the core saved for $drain is past or within $window_guard s, a rollback" \
			"goes on and stops cordoned if the window comes due during it"
		return 0
	fi
	die "no core answers status, and the window it saved for $drain is past or within" \
		"$window_guard s, so nothing ships before the window's reboot, while ship-host.sh" \
		"--rollback goes on and brings up a core that runs the window"
}

# window_setting prints one value of host.toml's [window], empty when unread
window_setting() {
	awk -F '"' -v k="$1" '/^\[/ { w = $0 == "[window]" } w && $1 ~ "^" k " *= *$" { print $2 }' \
		"$root$etc/host.toml" 2>/dev/null | tail -n 1 || true
}

# weekly_window holds a ship off host.toml's weekly window, which a fix it makes pending runs
weekly_window() {
	local day at want=0 d h m now wd t at_re='^([01]?[0-9]|2[0-3]):([0-5][0-9])$'
	day=$(window_setting day)
	at=$(window_setting at)
	for d in sunday monday tuesday wednesday thursday friday saturday; do
		if [[ $d == "$day" ]]; then
			break
		fi
		want=$((want + 1))
	done
	if ((want > 6)) || [[ ! $at =~ $at_re ]]; then
		return 0
	fi
	h=${BASH_REMATCH[1]} m=${BASH_REMATCH[2]}
	now=$(date -u +%s)
	# the epoch's first day was a Thursday, day 4 of a week from Sunday
	wd=$(((now / 86400 + 4) % 7))
	t=$((now - now % 86400 + (want - wd + 7) % 7 * 86400 + 10#$h * 3600 + 10#$m * 60))
	if ((t <= now)); then
		t=$((t + 7 * 86400))
	fi
	if ((t - now > window_guard)); then
		return 0
	fi
	# fc-shipped or a reboot flag written during the ship makes a fix pending (adv r3 M3)
	if [[ $mode == rollback ]]; then
		say "the weekly patch window, $day $at UTC, comes within $window_guard s, a rollback goes" \
			"on and stops cordoned if the window comes due during it"
		return 0
	fi
	die "the weekly patch window, $day $at UTC, comes within $window_guard s, and a fix the" \
		"ship makes pending, a Firecracker it ships or a reboot it needs, would run it mid-ship," \
		"so ship once that time passed"
}

# read_core reads the running core before any change, its problem lines, cordon and window
read_core() {
	local ctl=$current/bugnet-hostctl out drain
	if ! active bugnet-host.service; then
		say "bugnet-host.service is not running, so no earlier cordon is read"
		read_saved
		return 0
	fi
	out=$(hostctl "$root$ctl" status 2>/dev/null) || true
	if ! grep -q '^version ' <<<"$out"; then
		# a core still recovering or hung would take no cordon, so a ship stops before its switch
		if [[ $mode == ship ]]; then
			die "the running core does not answer status, so nothing ships while it recovers or" \
				"hangs, wait until $ctl status answers, roll back with ship-host.sh --rollback," \
				"or stop it with systemctl stop bugnet-host.service, after which a ship starts it"
		fi
		say "the running core does not answer status, so no earlier cordon is read, and the" \
			"rollback opens sales once the new core reads ok, so read journalctl -u bugnet-host" \
			"for an escape, a stray VMM or an operator's cordon, and cordon the new core for it"
		read_saved
		return 0
	fi
	answered=1
	# a ship's cordon hides the window from the router, and its uncordon calls the window off
	if has_part "$(cordon_of "$out")" window; then
		die "the patch window cordons the core, so nothing ships before the window's reboot"
	fi
	drain=$(sed -n 's/^drain_by //p' <<<"$out")
	if [[ -n $drain ]] && ! far "$drain"; then
		die "the core's drain_by $drain comes within $window_guard s, so nothing ships before it" \
			"passes"
	fi
	before=$(problems_of "$out")
	held=$(reason_text "$(kept_cordon "$(cordon_of "$out")")" "$held_max")
}

# restart_core cordons the running core, waits for its creates, then restarts the three units
restart_core() {
	local ctl=$base/$old/bugnet-hostctl
	if [[ ! -x $root$ctl ]]; then
		ctl=$current/bugnet-hostctl
	fi
	if active bugnet-host.service; then
		if cordon_old "$ctl"; then
			wait_creates
			recheck_core "$ctl"
		fi
	else
		say "bugnet-host.service is not running, so nothing is cordoned"
	fi
	if ((socket_new)); then
		# a changed socket unit takes effect only once the socket itself restarts
		run systemctl restart bugnet-host-relay.socket "${restart_units[@]}"
	else
		run systemctl restart "${restart_units[@]}"
	fi
	hold_new
}

# way_back names what undoes this run, never a second rollback, which brings back the release left
way_back() {
	case $mode in
	ship) printf 'roll back with ship-host.sh --rollback' ;;
	rollback) printf 'ship a fixed release, since a second --rollback brings back %s' "$old" ;;
	*) printf 'ship a fixed release' ;;
	esac
}

# cordon_old cordons the running core, failing for one that answers no call and so takes no create
cordon_old() {
	local out rc=0
	if ((dry)); then
		run "$1" cordon --reason "$(hold_reason)"
		if ((!answered)); then
			printf '+ %s %s\n' "if that call is refused or gets no answer in $call_wait s, as" \
				"status got none, the core restarts uncordoned, with no wait for creates or re-read"
		fi
		return 0
	fi
	out=$(hostctl "$1" cordon --reason "$(hold_reason)" 2>&1) || rc=$?
	if ((rc == 0)); then
		if [[ -n $out ]]; then
			printf '%s\n' "$out"
		fi
		return 0
	fi
	# the core serves its API only once its control socket listens, so a refused dial means no API
	if ((!answered)) && [[ $out == *'does not answer on '* ]]; then
		say "the running core answers no call, so it serves no API, and it restarts uncordoned"
		return 1
	fi
	# a core that answered neither status nor the cordon in call_wait hangs, a restart its way out
	if ((!answered && rc == 124)); then
		say "the running core answered neither status nor its cordon within $call_wait s, so it" \
			"hangs, and it restarts uncordoned"
		return 1
	fi
	if ((rc == 124)); then
		out="no answer within $call_wait s"
	fi
	die "the running core took no cordon (${out//$'\n'/ }), and $current names $version now," \
		"so restart ${restart_units[*]} by hand and cordon the new core until its status reads" \
		"ok, or $(way_back)"
}

# recheck_core reads the old core again just before its restart, carrying a part raised since
recheck_core() {
	local out
	if ((dry)); then
		printf '+ %s status, a cordon part raised since the first read carried too\n' "$1"
		return 0
	fi
	out=$(hostctl "$1" status 2>/dev/null) || true
	if ! grep -q '^version ' <<<"$out"; then
		return 0
	fi
	if has_part "$(cordon_of "$out")" window; then
		window_due
	fi
	# an escape or disk part raised during the wait for creates, ahead of the kept reason's cut
	held=$(reason_text "$(kept_cordon "$(cordon_of "$out")${held:+; $held}")" "$held_max")
	# lines the old core raised during the wait are its own, not a certificate's, which --keys sets
	before=${before:+$before$'\n'}$(problems_of "$out" | grep -v '^certificate ' || true)
}

# window_due stops a ship the patch window came due in, leaving the cordon for its reboot
window_due() {
	die "the patch window came due during the ship, so the core stays cordoned and the" \
		"window's reboot clears that, while an uncordon would call the window off. The core" \
		"after that reboot runs $version uncordoned and unchecked, so read" \
		"$current/bugnet-hostctl status then, and cordon it until that reads ok"
}

# hold_new cordons the restarted core until its status is read, since a core forgets its cordons
hold_new() {
	local reason end
	reason=$(hold_reason)
	if ((dry)); then
		run "$current/bugnet-hostctl" cordon --reason "$reason"
		return 0
	fi
	# the socket answers once recovery adopted every VM and the first sweep ran
	end=$((SECONDS + hold_wait))
	while ((SECONDS < end)); do
		if hostctl "$current/bugnet-hostctl" cordon --reason "$reason" >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	die "the restarted core never answered on its control socket within $hold_wait s, so it is" \
		"not cordoned, cordon it with $current/bugnet-hostctl cordon --reason '$reason' once it" \
		"answers, read journalctl -u bugnet-host, then $(way_back)"
}

# first_start makes the pool before the core's first start, then starts the units (Task 11)
first_start() {
	run bash "$base/$version/deploy/host/setup-host.sh" --pool
	run systemctl enable --now "${core_units[@]}"
	# before the first status, so the heartbeat already carries what keeps it from ok
	timers_on
	# the release check runs once now in its own confined unit, so its line never holds the status
	run install -d -m 0755 -o root -g root "$state/release"
	run systemctl start bugnet-host-fcwatch.service || die "bugnet-host-fcwatch.service failed," \
		"read journalctl -u bugnet-host-fcwatch, fc-release.json is missing and the status cannot" \
		"read ok (R54)"
}

# timers_on enables and starts the window, heartbeat and release check timers (R54, S30)
timers_on() {
	local t
	for t in "${timers[@]}"; do
		if ! enabled "$t" || ! active "$t"; then
			run systemctl enable --now "${timers[@]}"
			return 0
		fi
	done
}

# put_relay hands the core the relay's first pair through certs put, from root's own copy (S23)
put_relay() {
	local tmp end
	if ((dry)); then
		run "$current/bugnet-hostctl" certs put "<root's copy>/fullchain.pem" \
			"<root's copy>/key.pem"
		return 0
	fi
	tmp=$(mktemp -d /run/bugnet-ship-host.XXXXXX)
	install -m 0600 -o root -g root "$stage/relay/fullchain.pem" "$stage/relay/key.pem" "$tmp/"
	# the core's socket answers a few seconds after its start
	end=$((SECONDS + relay_wait))
	while ((SECONDS < end)); do
		if hostctl "$current/bugnet-hostctl" certs put "$tmp/fullchain.pem" "$tmp/key.pem"; then
			rm -rf -- "$tmp"
			return 0
		fi
		sleep 1
	done
	rm -rf -- "$tmp"
	die "bugnet-hostctl certs put failed for $relay_wait s, so the relay has no certificate"
}

# unexpected prints the problem lines of a status answer a ship waits out
unexpected() {
	local l p
	while IFS= read -r l; do
		case $l in
		'problem: cordoned: '*)
			# every cordon part counts but the ship's own and the ones it carried
			while IFS= read -r p; do
				if ! own_part "$p" && ! has_part "$held" "$p"; then
					printf 'cordoned: %s\n' "$p"
				fi
			done < <(cordon_parts "${l#problem: cordoned: }")
			continue
			;;
		'problem: '*) l=${l#problem: } ;;
		*) continue ;;
		esac
		# an unread certificate, release check or fc-shipped and an old binary always count (R54)
		case $l in
		'certificate unreadable'* | 'Firecracker release check unreadable'* | \
			'fc-shipped unreadable'* | 'Firecracker v'*' runs, v'*' is shipped')
			printf '%s\n' "$l"
			continue
			;;
		esac
		# after a Firecracker change the templates wait for a new image version (R65)
		if [[ -n $fc_changed && $l == 'template missing: '* ]]; then
			continue
		fi
		# a line the old core had is no reason to wait
		if [[ -n $before ]] && grep -Fqx -- "$l" <<<"$before"; then
			continue
		fi
		printf '%s\n' "$l"
	done <<<"$1"
}

# wait_status waits for status to read ok with R54's lines gone, else leaves the core cordoned
wait_status() {
	local ctl=$current/bugnet-hostctl out='' left='' end reason
	if ((dry)); then
		printf '+ wait up to %d s for %s status to read ok\n' "$status_wait" "$ctl"
		return 0
	fi
	end=$((SECONDS + status_wait))
	while ((SECONDS < end)); do
		out=$(hostctl "$ctl" status 2>&1) || true
		# an answer of the core, not a failed dial
		if grep -q '^version ' <<<"$out"; then
			if has_part "$(cordon_of "$out")" window; then
				printf '%s\n' "$out" >&2
				window_due
			fi
			left=$(unexpected "$out")
			if [[ -z $left ]]; then
				printf '%s\n' "$out"
				return 0
			fi
		fi
		sleep 2
	done
	printf '%s\n' "$out" >&2
	# an earlier cordon's parts stay, so the next ship or rollback carries them again (adv I2)
	reason=${held:+$held; }$fail_reason
	hostctl "$ctl" cordon --reason "$reason" >/dev/null 2>&1 || true
	die "status did not read ok within $status_wait s${left:+, for ${left//$'\n'/, }}, so the" \
		"core stays cordoned for $reason, fix that, then $ctl uncordon" \
		"${held:+(which clears $held too) }or $(way_back)"
}

# taking reads status once more after the uncordon, which must take creates (review I1)
taking() {
	local out
	if ((dry)); then
		printf '+ %s status, which must read taking creates\n' "$current/bugnet-hostctl"
		return 0
	fi
	out=$(hostctl "$current/bugnet-hostctl" status 2>&1) || true
	grep -qx 'taking creates' <<<"$out" || die "the core still reads cordoned after the" \
		"uncordon, for $(cordon_of "$out")"
}

# still_held reads status once more, the carried cordon's every part still there (adv M3)
still_held() {
	local ctl=$current/bugnet-hostctl out cordon p lost=''
	if ((dry)); then
		printf '+ %s status, which must read cordoned for %s\n' "$ctl" "$held"
		return 0
	fi
	out=$(hostctl "$ctl" status 2>&1) || true
	cordon=$(cordon_of "$out")
	while IFS= read -r p; do
		if ! has_part "$cordon" "$p"; then
			lost=${lost:+$lost; }$p
		fi
	done < <(cordon_parts "$held")
	if [[ -z $lost ]]; then
		say "the core was cordoned before the ship, for $held, so it stays cordoned"
		return 0
	fi
	# a core restarted after the ship's cordon forgot it, so it is cordoned again before the stop
	if hostctl "$ctl" cordon --reason "$held" >/dev/null 2>&1; then
		die "the core lost the cordon the ship carried, for $lost, so it restarted during the" \
			"ship, it is cordoned for $held again, read journalctl -u bugnet-host"
	fi
	die "the core lost the cordon the ship carried, for $lost, and took no cordon again, so" \
		"cordon it with $ctl cordon --reason '$held' and read journalctl -u bugnet-host"
}

# open_sales uncordons the core and reads it take creates, unless an earlier cordon was carried
open_sales() {
	if [[ -n $held ]]; then
		still_held
		return 0
	fi
	if ((dry)); then
		run "$current/bugnet-hostctl" uncordon
	elif ! hostctl "$current/bugnet-hostctl" uncordon; then
		die "the uncordon got no answer, so read $current/bugnet-hostctl status, and uncordon" \
			"once it reads ok, or $(way_back)"
	fi
	taking
}

# lock_free stops a second ship in the server's checks, before its build and copy
lock_free() {
	exec 9>>"$lock"
	flock -n 9 || die "another ship-host.sh run holds $lock"
	exec 9>&-
}

# lock_and_log keeps a second ship out and logs every line, so a dropped SSH session ends nothing
lock_and_log() {
	exec 9>>"$lock"
	flock -n 9 || die "another ship-host.sh run holds $lock"
	(umask 077 && : >>"$log")
	exec > >(tee -p -a "$log") 2>&1
	say "$(date -u +%Y-%m-%dT%H:%M:%SZ) $mode, its lines also go to $log"
}

remote_main() {
	local mode version fc stage units keys relay names old prev fc_changed='' check=0 socket_new=0
	# the old core's problem lines, the parts of its cordon a ship carries, and whether it answered
	local before='' held='' answered=0

	while [[ ${1:-} == --dry-run || ${1:-} == --check ]]; do
		if [[ $1 == --dry-run ]]; then
			dry=1
		else
			check=1
		fi
		shift
	done
	(($# == 8)) || die "the server half takes 8 values, not $#"
	mode=$1 version=$2 fc=$3 stage=$4 units=$5 keys=$6 relay=$7 names=$8
	root=${BUGNET_HOST_ROOT:-}
	[[ -z $root ]] || ((dry)) || die "BUGNET_HOST_ROOT works only with --dry-run"
	((dry)) || ((EUID == 0)) || die "the server half runs as root"
	[[ $keys =~ ^[01]$ && $relay =~ ^[01]$ ]] || die "keys and relay are 0 or 1"
	[[ $names == - || $names =~ ^[A-Z_,]+$ ]] || die "the host.env names are bad"
	[[ $names != - ]] || names=''
	[[ $units == - || $units =~ ^[a-z0-9.,-]+$ ]] || die "the unit list is bad"
	if ((dry)); then
		stage='<stage>'
	elif ((check)); then
		lock_free
	else
		lock_and_log
	fi
	old=$(link_target "$current")
	prev=$(link_target "$previous")
	case $mode in
	first)
		# a first ship that stopped short runs again, a started core never
		if enabled bugnet-host.service || active bugnet-host.service; then
			die "bugnet-host.service is enabled or running already, so ship without --first"
		fi
		;;
	ship)
		if [[ -z $old ]] || ! enabled bugnet-host.service; then
			die "the core was never started from $current, so the first ship takes --first"
		fi
		;;
	rollback)
		if [[ -z $old ]] || ! enabled bugnet-host.service; then
			die "the core was never started from $current, so there is nothing to roll back"
		fi
		[[ -n $prev ]] || die "$previous names no previous version to roll back to"
		version=$prev
		fc=$(release_fc "$base/$prev")
		units=$(unit_list "$root$base/$prev/deploy/host/systemd")
		;;
	*) die "no mode $mode" ;;
	esac
	good_version "$version" || die "$version is no release name"
	[[ $fc =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "$fc is no Firecracker version"
	if [[ $mode != rollback && -e $root$base/$version ]]; then
		die "$base/$version exists, give another --version"
	fi
	preflight
	fc_note
	if [[ $mode != first ]]; then
		read_core
		weekly_window
	fi
	if ((check)); then
		return 0
	fi
	if [[ $mode != rollback ]]; then
		install_release
	fi
	check_sums "$base/$version"
	switch "$version" "$old"
	install_settings "$base/$version"
	if ((keys)); then
		install_keys
	fi
	if [[ -n $names ]]; then
		merge_env
	fi
	if [[ $mode == first ]]; then
		first_start
	else
		restart_core
	fi
	# after the restart, so the old core never reads a version it does not run (R54)
	put "$state/fc-shipped" 0644 root:root <<<"$fc"
	if ((relay)); then
		put_relay
	fi
	if [[ $mode != first ]]; then
		timers_on
	fi
	wait_status
	if [[ $mode != first ]]; then
		open_sales
	fi
	if ((dry)); then
		return 0
	fi
	say "$current names $version, Firecracker $fc"
	if [[ -n $fc_changed ]]; then
		say "Firecracker moved from $fc_changed, build a new image version with" \
			"scripts/image.sh build self now and list it in [images] accept"
	fi
}

main() {
	if [[ ${1:-} == --remote ]]; then
		shift
		remote_main "$@"
	else
		local_main "$@"
	fi
}

main "$@"
