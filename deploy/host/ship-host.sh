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
# BUGNET_HOST_CACHE moves the cache of pinned binaries, the one host-test.sh fills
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
status_wait=180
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

good_version() {
	[[ $1 =~ $version_re && $1 != current && $1 != previous ]]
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

# checkouts refuses a router, proto or run checkout with changes that would ship, or off
# deploy/prod unless --allow-branch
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

# check_pins refuses a host.toml with an identity called over TCP and no pin, whose core would
# serve no TCP (S13)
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

# unit_list prints the services, sockets and timers of deploy/host/systemd, the mounts being
# setup-host.sh's, which remounts one that changes
unit_list() {
	local u out=''
	for u in "$1"/*.service "$1"/*.socket "$1"/*.timer; do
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
	good_version "$version" || die "a version is letters, digits, . and -, never current or" \
		"previous"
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
	cache=${BUGNET_HOST_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/bugnet-host-test}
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
	local i
	if ((dry)); then
		printf '+ wait up to %d s while a record in %s/vms reads creating\n' "$ready_timeout" \
			"$state"
		return 0
	fi
	for ((i = 0; i < ready_timeout; i++)); do
		if ! grep -l -s -F '"state":"creating"' "$state"/vms/*.json >/dev/null; then
			return 0
		fi
		sleep 1
	done
	say "a create still runs after $ready_timeout s, the restart ends it and the router has" \
		"given up on it"
}

# restart_core keeps the running core's problem lines and cordon, cordons it, waits for its
# creates, then restarts the three units
restart_core() {
	local ctl=$base/$old/bugnet-hostctl out
	if [[ ! -x $root$ctl ]]; then
		ctl=$current/bugnet-hostctl
	fi
	if ! active bugnet-host.service; then
		say "bugnet-host.service is not running, so nothing is cordoned"
	elif ((dry)); then
		printf '+ %s status, its problem lines and cordon kept for the restarted core\n' "$ctl"
	else
		out=$("$ctl" status 2>/dev/null </dev/null) || true
		before=$(printf '%s\n' "$out" | sed -n 's/^problem: //p' | grep -v '^cordoned: ') || true
		held=$(kept_cordon "$(printf '%s\n' "$out" | sed -n 's/^cordoned: //p' | head -n 1)")
	fi
	if active bugnet-host.service; then
		run "$ctl" cordon --reason ship-host || die "the running core took no cordon, and" \
			"$current names $version now, restart it by hand or roll back with --rollback"
		wait_creates
	fi
	run systemctl restart "${restart_units[@]}"
	hold_new
}

# kept_cordon prints the part of a cordon's reason a ship keeps, an earlier ship's own left out,
# so a ship after a failed one opens sales again
kept_cordon() {
	local r=$1
	r=${r#ship-host status not ok}
	r=${r#ship-host}
	r=${r#; }
	printf '%s' "$r"
}

# hold_new cordons the restarted core until its status reads ok, an earlier cordon's reason kept,
# since a core forgets its cordons as it restarts
hold_new() {
	local reason=${held:-ship-host} i
	reason=${reason:0:200}
	if ((dry)); then
		run "$current/bugnet-hostctl" cordon --reason "$reason"
		return 0
	fi
	# the core's socket answers a few seconds after its start
	for ((i = 0; i < status_wait; i++)); do
		if "$current/bugnet-hostctl" cordon --reason "$reason" </dev/null >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	die "the restarted core never answered on its control socket, read journalctl -u" \
		"bugnet-host, then roll back with ship-host.sh --rollback"
}

# first_start makes the pool before the core's first start, then starts the units (Task 11)
first_start() {
	run bash "$base/$version/deploy/host/setup-host.sh" --pool
	run systemctl enable --now "${core_units[@]}"
	# before the first status, so the heartbeat already carries what keeps it from ok
	timers_on
	# the release check runs once now, so its line never holds the first status (R54)
	run install -d -m 0755 -o root -g root "$state/release"
	run "$current/bugnet-hostctl" fc-watch || die "bugnet-hostctl fc-watch failed, so" \
		"fc-release.json is missing and the status cannot read ok"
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
	local tmp i
	if ((dry)); then
		run "$current/bugnet-hostctl" certs put "<root's copy>/fullchain.pem" \
			"<root's copy>/key.pem"
		return 0
	fi
	tmp=$(mktemp -d /run/bugnet-ship-host.XXXXXX)
	install -m 0600 -o root -g root "$stage/relay/fullchain.pem" "$stage/relay/key.pem" "$tmp/"
	# the core's socket answers a few seconds after its start
	for ((i = 0; i < 30; i++)); do
		if "$current/bugnet-hostctl" certs put "$tmp/fullchain.pem" "$tmp/key.pem" </dev/null; then
			rm -rf -- "$tmp"
			return 0
		fi
		sleep 1
	done
	rm -rf -- "$tmp"
	die "bugnet-hostctl certs put failed for 30 s, so the relay has no certificate"
}

# unexpected prints the problem lines of a status answer the ship waits out, leaving out the
# cordons, the lines the old core had and, after a Firecracker change, missing templates (R65)
# The lines of an unread certificate, release check or fc-shipped and of an old binary still
# running always count (R54)
unexpected() {
	local l
	while IFS= read -r l; do
		case $l in
		'problem: cordoned: '*) continue ;;
		'problem: '*) l=${l#problem: } ;;
		*) continue ;;
		esac
		case $l in
		'certificate unreadable'* | 'Firecracker release check unreadable'* | \
			'fc-shipped unreadable'* | 'Firecracker v'*' runs, v'*' is shipped')
			printf '%s\n' "$l"
			continue
			;;
		esac
		if [[ -n $fc_changed && $l == 'template missing: '* ]]; then
			continue
		fi
		if [[ -n $before ]] && printf '%s\n' "$before" | grep -Fqx -- "$l"; then
			continue
		fi
		printf '%s\n' "$l"
	done <<<"$1"
}

# wait_status waits for status to read ok, the certificate and release lines gone among them
# (R54), and leaves cordoned a core whose status never does
wait_status() {
	local ctl=$current/bugnet-hostctl out='' left='' i
	if ((dry)); then
		printf '+ wait up to %d s for %s status to read ok\n' "$status_wait" "$ctl"
		return 0
	fi
	for ((i = 0; i < status_wait; i += 2)); do
		out=$("$ctl" status 2>&1 </dev/null) || true
		# an answer of the core, not a failed dial
		if printf '%s\n' "$out" | grep -q '^version '; then
			left=$(unexpected "$out")
			if [[ -z $left ]]; then
				printf '%s\n' "$out"
				return 0
			fi
		fi
		sleep 2
	done
	printf '%s\n' "$out" >&2
	"$ctl" cordon --reason "ship-host status not ok" </dev/null >/dev/null 2>&1 || true
	die "status did not read ok within $status_wait s${left:+, for ${left//$'\n'/, }}, so the" \
		"core stays cordoned, fix that, then uncordon it or roll back with ship-host.sh --rollback"
}

remote_main() {
	local mode version fc stage units keys relay names old prev fc_changed='' check=0
	# the old core's problem lines and its cordon's reason, read before the ship cordons it
	local before='' held=''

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
	if [[ $mode != first && -n $held ]]; then
		say "the core was cordoned before the ship, for $held, so it stays cordoned"
	elif [[ $mode != first ]]; then
		run "$current/bugnet-hostctl" uncordon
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
