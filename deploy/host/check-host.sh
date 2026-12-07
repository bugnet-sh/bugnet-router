#!/usr/bin/env bash
# shellcheck disable=SC2329 # the check functions run by name from the item list
# Reads back every setting setup-host.sh makes on the self host (spec 3.12), run as root
#
#   sudo ./check-host.sh                   every item, exit 1 when one fails
#   sudo ./check-host.sh kernel host-table the named items only
#
# It prints one ok, skip or fail line per item
# The pool reads skip until /var/lib/bugnet-host/thin.json exists, and the daemon's units, folders
# and route until /opt/bugnet/host/current exists, both made by ship-host.sh --first
# lab-removed, bugnet-groups and host-table read skip while the lab-open marker exists (ruling R1)
# Once /opt/bugnet/host/current exists an open lab fails them instead (ruling R18)
# Every installed file it compares needs its shipped copy beside this script, else the item fails
# BUGNET_HOST_ROOT moves every file the script reads under a test folder
set -uo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=${BUGNET_HOST_ROOT:-}
state=/var/lib/bugnet-host
marker=$state/lab-open
etc=/etc/bugnet-host
nftdir=$etc/nftables
current=/opt/bugnet/host/current
revert=bugnet-host-nft-revert
# every VM runs in a scope of its own under bugnet-vms.slice, never in the core's unit (R7)
vm_scopes=0::/bugnet.slice/bugnet-vms.slice/bugnet-vm-
units=(bugnet-host.service bugnet-host-relay.socket bugnet-host-relay.service
	bugnet-host-logs.service 'run-bugnet\x2dhost-jail.mount')
# The units only ship-host.sh installs, read once the daemon is shipped (R54)
ship_units=(bugnet-host-window.service bugnet-host-window.timer bugnet-host-ping.service
	bugnet-host-ping.timer bugnet-host-fcwatch.service bugnet-host-fcwatch.timer bugnet-vms.slice)
# The timers ship-host.sh enables, the patch window, the outside heartbeat, the release check
timers=(bugnet-host-window.timer bugnet-host-ping.timer bugnet-host-fcwatch.timer)
# The route a slot's address meets once its slot is torn down (R47), host.toml's slot_prefix
slots=10.12.0.0/16
old_templates='run-bugnet\x2dhost-templates.mount'
items=(kernel swap chrony smartd needrestart ufw-off nftables host-table nft-revert sysctls ksm
	thp kvm-halt-poll udev-thin watchdog users uid-ranges state-dirs templates-dir mount-jail
	mining-pools unit-files units daemon-dirs blackhole pool ipv6-listeners
	firecracker-outside-core bugnet-groups lab-removed unattended-upgrades)
failed=0
scratch=

ok() {
	if [[ -n ${2:-} ]]; then
		printf 'ok %s: %s\n' "$1" "$2"
	else
		printf 'ok %s\n' "$1"
	fi
}

fail() {
	printf 'fail %s: %s\n' "$1" "$2"
	failed=1
}

skip() {
	printf 'skip %s: %s\n' "$1" "$2"
}

cleanup() {
	if [[ -n $scratch ]]; then
		ip netns del "$scratch" 2>/dev/null
	fi
}

lab_is_open() {
	[[ -f $root$marker ]]
}

daemon_shipped() {
	[[ -e $root$current || -L $root$current ]]
}

# lab_skip reads skip for an open lab until the daemon is shipped, and fail from then on
lab_skip() {
	if daemon_shipped; then
		fail "$1" "the lab is still open and $current exists, run setup-host.sh --after-lab"
	else
		skip "$1" "$2"
	fi
}

# shipped_mismatch prints why an installed file is not its shipped copy, a missing one included
shipped_mismatch() {
	if [[ ! -f $here/$1 ]]; then
		printf 'the shipped copy %s is missing' "$here/$1"
	elif [[ ! -f $root$2 ]]; then
		printf '%s is missing' "$2"
	elif ! cmp -s "$here/$1" "$root$2"; then
		printf '%s differs from the shipped %s' "$2" "$1"
	else
		return 1
	fi
}

# table_listing prints the host table as the core hashes it, its rules and every static set
table_listing() {
	local pre=$1 kind name
	$pre nft -s -t list table inet bugnet_host || return 1
	$pre nft -s -t list table inet bugnet_host | awk '$1 == "set" || $1 == "map" { print $1, $2 }' |
		sort -k 2 | while read -r kind name; do
		if [[ $name != dev_sources ]]; then
			$pre nft -s list "$kind" inet bugnet_host "$name" || exit 1
		fi
	done
}

# scratch_listing loads a rules file into a scratch netns and lists its host table there
scratch_listing() {
	local out rc=0
	scratch=bnhost-check-$$
	ip netns add "$scratch" || return 1
	if ip netns exec "$scratch" nft -f "$1"; then
		out=$(table_listing "ip netns exec $scratch") || rc=1
	else
		rc=1
	fi
	ip netns del "$scratch"
	scratch=
	((rc == 0)) || return 1
	printf '%s\n' "$out"
}

hash_of() {
	printf '%s\n' "$1" | sha256sum | cut -c 1-64
}

check_kernel() {
	local r
	r=$(uname -r)
	case $r in
	6.8.*) ok kernel "$r" ;;
	*) fail kernel "$r runs, want 6.8 from linux-generic-hwe-22.04" ;;
	esac
}

check_swap() {
	local on fstab
	on=$(swapon --show=NAME --noheadings 2>/dev/null | tr '\n' ' ')
	fstab=$(awk '$1 !~ /^#/ && $3 == "swap"' "$root/etc/fstab" 2>/dev/null)
	if [[ -n $on ]]; then
		fail swap "on $on"
	elif [[ -n $fstab ]]; then
		fail swap "/etc/fstab still mounts $fstab"
	else
		ok swap
	fi
}

check_chrony() {
	local t leap off
	if ! systemctl is-active -q chrony.service; then
		fail chrony "chrony.service is not active"
		return
	fi
	t=$(chronyc -n tracking 2>/dev/null)
	leap=$(printf '%s\n' "$t" | sed -n 's/^Leap status *: *//p')
	off=$(printf '%s\n' "$t" | awk '/^System time/ { print $4 }')
	if [[ $leap != Normal ]]; then
		fail chrony "leap status ${leap:-unknown}, the clock is not synced"
	elif ! awk -v o="$off" 'BEGIN { exit !(o != "" && o + 0 < 0.5) }'; then
		fail chrony "the clock is ${off:-an unknown number of} seconds off"
	else
		ok chrony "synced, $off seconds off"
	fi
}

check_smartd() {
	local runner=/usr/share/smartmontools/smartd-runner
	if ! systemctl is-active -q smartmontools.service; then
		fail smartd "smartmontools.service is not active"
	elif [[ ! -x $root/etc/smartmontools/run.d/50bugnet-host ]]; then
		fail smartd "/etc/smartmontools/run.d/50bugnet-host is missing"
	elif ! grep -q "^DEVICESCAN .*-M exec $runner" "$root/etc/smartd.conf" 2>/dev/null; then
		fail smartd "/etc/smartd.conf does not run the run.d hooks"
	else
		ok smartd "warnings go to $state/smart.log"
	fi
}

check_needrestart() {
	# shellcheck disable=SC2016 # a Perl line, never expanded
	if grep -Fqx '$nrconf{override_rc}{qr(^bugnet-host)} = 0;' \
		"$root/etc/needrestart/conf.d/bugnet-host.conf" 2>/dev/null; then
		ok needrestart
	else
		fail needrestart "no rule keeps needrestart off the bugnet-host units"
	fi
}

check_ufw_off() {
	if ufw status 2>/dev/null | grep -q '^Status: active'; then
		fail ufw-off "ufw is active"
	elif systemctl is-enabled -q ufw.service 2>/dev/null; then
		fail ufw-off "ufw.service is enabled"
	else
		ok ufw-off
	fi
}

# check_nftables wants the host table included, and the lab's rules exactly while it is open
check_nftables() {
	local have want="$nftdir/bugnet_host.nft"
	if ! systemctl is-enabled -q nftables.service; then
		fail nftables "nftables.service is not enabled"
		return
	elif ! systemctl is-active -q nftables.service; then
		fail nftables "nftables.service is not active"
		return
	fi
	if lab_is_open; then
		want="$want $nftdir/lab.nft"
	fi
	have=$(sed -n 's/^include "\(.*\)"$/\1/p' "$root/etc/nftables.conf" 2>/dev/null | tr '\n' ' ')
	have=${have% }
	if [[ $have != "$want" ]]; then
		fail nftables "/etc/nftables.conf includes ${have:-nothing}, want $want"
	else
		ok nftables
	fi
}

# check_host_table compares the live and the boot listing with the shipped rules' own listing
check_host_table() {
	local why live want boot
	if lab_is_open; then
		lab_skip host-table "the lab is open, its labtap rules sit in the table until --after-lab"
		return
	fi
	if why=$(shipped_mismatch bugnet_host.nft "$nftdir/bugnet_host.nft"); then
		fail host-table "$why"
	elif ! live=$(table_listing ""); then
		fail host-table "table inet bugnet_host is not loaded"
	elif ! want=$(scratch_listing "$here/bugnet_host.nft"); then
		fail host-table "the shipped bugnet_host.nft does not load in a scratch netns"
	elif [[ $live != "$want" ]]; then
		fail host-table "live $(hash_of "$live"), the shipped rules list $(hash_of "$want")"
	elif ! boot=$(scratch_listing "$root/etc/nftables.conf"); then
		fail host-table "/etc/nftables.conf does not load in a scratch netns"
	elif [[ $boot != "$want" ]]; then
		fail host-table "/etc/nftables.conf lists $(hash_of "$boot"), the shipped rules \
$(hash_of "$want")"
	else
		ok host-table "sha256 $(hash_of "$live")"
	fi
}

check_nft_revert() {
	if systemctl is-active -q "$revert.timer" 2>/dev/null; then
		fail nft-revert "$revert.timer is armed, log in again over SSH and stop it"
	else
		ok nft-revert
	fi
}

check_sysctls() {
	local conf=$root/etc/sysctl.d/90-bugnet-host.conf why line key want have f bad='' n=0
	if why=$(shipped_mismatch sysctl.conf /etc/sysctl.d/90-bugnet-host.conf); then
		fail sysctls "$why"
		return
	fi
	while IFS= read -r line; do
		line=${line%%#*}
		key=${line%%=*}
		key=${key//[[:space:]]/}
		want=${line#*=}
		want=${want//[[:space:]]/}
		if [[ -z $key || $key == *'*'* ]]; then
			continue
		fi
		have=$(sysctl -n "$key" 2>/dev/null)
		if [[ $have != "$want" ]]; then
			bad="$bad $key is ${have:-unset}, want $want;"
		fi
		n=$((n + 1))
	done <"$conf"
	for f in "$root"/proc/sys/net/ipv4/conf/*/rp_filter; do
		if [[ -f $f && $(cat "$f") == 2 ]]; then
			bad="$bad $(basename "$(dirname "$f")") has loose rp_filter 2;"
		fi
	done
	if [[ -n $bad ]]; then
		fail sysctls "${bad# }"
	else
		ok sysctls "$n values, no interface with loose rp_filter"
	fi
}

check_ksm() {
	local v
	v=$(cat "$root/sys/kernel/mm/ksm/run" 2>/dev/null)
	if [[ $v == 0 ]]; then
		ok ksm
	else
		fail ksm "/sys/kernel/mm/ksm/run is ${v:-missing}, want 0"
	fi
}

check_thp() {
	local v
	v=$(cat "$root/sys/kernel/mm/transparent_hugepage/enabled" 2>/dev/null)
	if [[ $v == *'[madvise]'* ]]; then
		ok thp madvise
	else
		fail thp "transparent_hugepage is ${v:-missing}, want madvise"
	fi
}

check_kvm_halt_poll() {
	local v
	v=$(cat "$root/sys/module/kvm/parameters/halt_poll_ns" 2>/dev/null)
	if [[ $v == 0 ]]; then
		ok kvm-halt-poll
	else
		fail kvm-halt-poll "halt_poll_ns is ${v:-missing}, want 0"
	fi
}

# check_udev_thin wants the rule that keeps udev off the VMs' disks, as shipped (spec 3.6)
check_udev_thin() {
	local why
	if why=$(shipped_mismatch 56-bugnet-thin.rules /etc/udev/rules.d/56-bugnet-thin.rules); then
		fail udev-thin "$why"
	else
		ok udev-thin
	fi
}

check_watchdog() {
	local unit=$root/etc/systemd/system/bugnet-watchdog.service driver rt id st
	driver=$(sed -n 's|^ExecStart=/sbin/modprobe ||p' "$unit" 2>/dev/null)
	rt=$(systemctl show -p RuntimeWatchdogUSec --value 2>/dev/null)
	id=$(cat "$root/sys/class/watchdog/watchdog0/identity" 2>/dev/null)
	st=$(cat "$root/sys/class/watchdog/watchdog0/state" 2>/dev/null)
	if [[ -z $driver ]]; then
		fail watchdog "bugnet-watchdog.service names no driver"
	elif ! systemctl is-enabled -q bugnet-watchdog.service; then
		fail watchdog "bugnet-watchdog.service is not enabled, so $driver stays off after a boot"
	elif [[ ! -e $root/dev/watchdog ]]; then
		fail watchdog "/dev/watchdog is missing, $driver did not load"
	elif [[ $rt != 1min && $rt != 60s ]]; then
		fail watchdog "RuntimeWatchdogUSec is ${rt:-unset}, want 1min"
	elif [[ $st != active ]]; then
		fail watchdog "watchdog0 is ${st:-unknown}, systemd does not feed it"
	else
		ok watchdog "$driver, ${id:-no identity}, $rt"
	fi
}

check_users() {
	local u shell bad=
	if ! getent group bugnet-host >/dev/null; then
		bad="$bad no group bugnet-host;"
	fi
	for u in bnrelay bnlogs bnimage; do
		shell=$(getent passwd "$u" | cut -d : -f 7)
		if [[ -z $shell ]]; then
			bad="$bad no user $u;"
		elif [[ $shell != */nologin ]]; then
			bad="$bad $u logs in with $shell;"
		fi
	done
	if [[ -n $bad ]]; then
		fail users "${bad# }"
	else
		ok users "bnrelay bnlogs bnimage, group bugnet-host"
	fi
}

# The jail, helper and waiter uids sit in 200000 to 202999 and belong to no account
check_uid_ranges() {
	local bad
	bad=$(awk -F : '$3 >= 200000 && $3 < 203000 { printf "%s %s, ", FILENAME, $1 }' \
		"$root/etc/passwd" "$root/etc/group" 2>/dev/null)
	bad=$bad$(awk -F : '$2 < 203000 && $2 + $3 > 200000 { printf "%s %s, ", FILENAME, $1 }' \
		"$root/etc/subuid" "$root/etc/subgid" 2>/dev/null)
	if [[ -n $bad ]]; then
		fail uid-ranges "${bad%, } overlap 200000 to 202999"
	else
		ok uid-ranges "200000 to 202999 are free"
	fi
}

check_state_dirs() {
	local d want got bad=
	for d in "$state 750 root:bugnet-host" "$state/keys 700 root:root" \
		"$state/logs 750 bnlogs:bnlogs" "$state/relay 750 root:bnrelay"; do
		want=${d#* }
		got=$(stat -c '%a %U:%G' "$root${d%% *}" 2>/dev/null)
		if [[ $got != "$want" ]]; then
			bad="$bad ${d%% *} is ${got:-missing}, want $want;"
		fi
	done
	if [[ -n $bad ]]; then
		fail state-dirs "${bad# }"
	else
		ok state-dirs
	fi
}

check_mount() {
	local item=$1 where=$2 want=$3 deny=$4 fs opts o
	read -r fs opts < <(findmnt -n -o FSTYPE,OPTIONS --mountpoint "$where" 2>/dev/null)
	if [[ ${fs:-} != tmpfs ]]; then
		fail "$item" "$where is not a tmpfs mount"
		return
	fi
	for o in $want; do
		if [[ ,$opts, != *,$o,* ]]; then
			fail "$item" "$where lacks $o in $opts"
			return
		fi
	done
	for o in $deny; do
		if [[ ,$opts, == *,$o,* ]]; then
			fail "$item" "$where has $o in $opts"
			return
		fi
	done
	ok "$item" "$opts"
}

# check_templates_dir wants templates on the root disk and no templates tmpfs (ruling R5)
check_templates_dir() {
	local d=$state/templates got where
	got=$(stat -c '%a %U:%G' "$root$d" 2>/dev/null)
	where=$(findmnt -n -o TARGET,SOURCE,FSTYPE --target "$root$d" 2>/dev/null | tr -s ' ')
	if [[ $got != '700 root:root' ]]; then
		fail templates-dir "$d is ${got:-missing}, want 700 root:root"
	elif [[ ${where%% *} != / ]]; then
		fail templates-dir "$d is on ${where:-an unknown mount}, want the root filesystem"
	elif findmnt -n --mountpoint /run/bugnet-host/templates >/dev/null 2>&1; then
		fail templates-dir "the templates tmpfs is still mounted on /run/bugnet-host/templates"
	elif [[ -e $root/etc/systemd/system/$old_templates ]]; then
		fail templates-dir "/etc/systemd/system/$old_templates is still installed"
	else
		ok templates-dir "$d on $where"
	fi
}

check_mount_jail() {
	check_mount mount-jail /run/bugnet-host/jail "nosuid mode=711 size=12582912k" "nodev noexec"
}

# check_mining_pools wants the list each VM's slot rules drop, as shipped (S4)
check_mining_pools() {
	local why n
	if why=$(shipped_mismatch ../vps/config/mining-pools.txt "$etc/mining-pools.txt"); then
		fail mining-pools "$why"
		return
	fi
	n=$(grep -cvE '^[[:space:]]*(#|$)' "$root$etc/mining-pools.txt")
	ok mining-pools "$n ranges"
}

check_unit_files() {
	local u why bad='' all=("${units[@]}") note=''
	if daemon_shipped; then
		all+=("${ship_units[@]}")
	else
		note="the window, ping and fcwatch units wait for ship-host.sh --first"
	fi
	for u in "${all[@]}"; do
		if why=$(shipped_mismatch "systemd/$u" "/etc/systemd/system/$u"); then
			bad="$bad $why;"
		fi
	done
	if [[ -n $bad ]]; then
		fail unit-files "${bad# }"
	else
		ok unit-files "$note"
	fi
}

check_units() {
	local u bad=
	if ! daemon_shipped; then
		skip units "$current does not exist until ship-host.sh --first"
		return
	fi
	for u in bugnet-host.service bugnet-host-relay.socket bugnet-host-logs.service \
		"${timers[@]}"; do
		if ! systemctl is-enabled -q "$u" || ! systemctl is-active -q "$u"; then
			bad="$bad $u is $(systemctl is-enabled "$u" 2>/dev/null) and \
$(systemctl is-active "$u" 2>/dev/null);"
		fi
	done
	if [[ -n $bad ]]; then
		fail units "${bad# }"
	else
		ok units
	fi
}

# check_daemon_dirs wants the folders the core makes as it starts (R54)
check_daemon_dirs() {
	local got bad='' helpers=/sys/fs/cgroup/bugnet-host-helpers
	if ! daemon_shipped; then
		skip daemon-dirs "$current does not exist until ship-host.sh --first"
		return
	fi
	got=$(stat -c '%a %U:%G' "$root$state/images" 2>/dev/null)
	if [[ $got != '711 root:root' ]]; then
		bad="$bad $state/images is ${got:-missing}, want 711 root:root;"
	fi
	if [[ ! -d $root$helpers ]]; then
		bad="$bad $helpers is missing, the core makes it as it starts;"
	fi
	if [[ -n $bad ]]; then
		fail daemon-dirs "${bad# }"
	else
		ok daemon-dirs "$state/images, $helpers"
	fi
}

# check_blackhole wants the route the core unit adds before it starts (R47)
check_blackhole() {
	if ! daemon_shipped; then
		skip blackhole "$current does not exist until ship-host.sh --first"
		return
	fi
	if [[ -n $(ip route show type blackhole "$slots" 2>/dev/null) ]]; then
		ok blackhole "$slots"
	else
		fail blackhole "no blackhole route for $slots, so a torn down slot's address leaves eno1"
	fi
}

check_pool() {
	local st
	if [[ ! -f $root$state/thin.json ]]; then
		skip pool "$state/thin.json does not exist until ship-host.sh --first makes the pool"
		return
	fi
	st=$(dmsetup status --target thin-pool 2>/dev/null)
	if [[ -z $st ]]; then
		fail pool "no thin-pool device is active"
	elif [[ $st == *Fail* || $st == *' ro '* || $st == *out_of_data_space* ]]; then
		fail pool "$st"
	else
		ok pool
	fi
}

check_ipv6_listeners() {
	local l
	l=$(ss -Hltn6 2>/dev/null | awk '$4 ~ /:(443|7443)$/ { printf "%s ", $4 }')
	if [[ -n $l ]]; then
		fail ipv6-listeners "IPv6 sockets listen on ${l% }"
	else
		ok ipv6-listeners "none on 443 or 7443"
	fi
}

check_firecracker_outside_core() {
	local stray
	stray=$(ps -ww -eo pid=,comm=,cgroup= 2>/dev/null | awk -v vms="$vm_scopes" '
		$2 == "firecracker" && index($NF, vms) != 1 {
			printf "%spid %s in %s", sep, $1, $NF; sep = ", "
		}')
	if [[ -n $stray ]]; then
		fail firecracker-outside-core "$stray"
	else
		ok firecracker-outside-core
	fi
}

check_bugnet_groups() {
	local g bad=
	if lab_is_open; then
		lab_skip bugnet-groups "the lab is open, --after-lab takes bugnet out of kvm and lxd"
		return
	fi
	for g in kvm lxd; do
		if id -nG bugnet 2>/dev/null | tr ' ' '\n' | grep -qx "$g"; then
			bad="$bad $g"
		fi
	done
	if [[ -n $bad ]]; then
		fail bugnet-groups "bugnet is in${bad}"
	else
		ok bugnet-groups "bugnet is in neither kvm nor lxd"
	fi
}

# check_lab_removed wants the lab's tools and settings gone, its images and results may stay
check_lab_removed() {
	local p left=
	if lab_is_open; then
		lab_skip lab-removed "the lab is open, setup-host.sh --after-lab removes it"
		return
	fi
	for p in /opt/lab/bin /opt/lab/dl/firecracker /etc/sysctl.d/90-lab.conf "$nftdir/lab.nft"; do
		if [[ -e $root$p ]]; then
			left="$left $p"
		fi
	done
	if [[ -n $left ]]; then
		fail lab-removed "${left# } still there"
	else
		ok lab-removed
	fi
}

check_unattended_upgrades() {
	if ! dpkg-query -W -f='${Status}' unattended-upgrades 2>/dev/null |
		grep -q 'install ok installed'; then
		fail unattended-upgrades "the package is not installed"
	elif ! grep -Fqx 'APT::Periodic::Unattended-Upgrade "1";' \
		"$root/etc/apt/apt.conf.d/20auto-upgrades" 2>/dev/null; then
		fail unattended-upgrades "20auto-upgrades does not turn them on"
	else
		ok unattended-upgrades
	fi
}

if [[ $EUID -ne 0 && -z $root ]]; then
	printf 'check-host.sh: run it as root, with sudo\n' >&2
	exit 2
fi
trap cleanup EXIT
if (($# == 0)); then
	set -- "${items[@]}"
fi
for item in "$@"; do
	fn=check_${item//-/_}
	if ! declare -F "$fn" >/dev/null; then
		printf 'check-host.sh: no item %s, the items are %s\n' "$item" "${items[*]}" >&2
		exit 2
	fi
	"$fn"
done
exit "$failed"
