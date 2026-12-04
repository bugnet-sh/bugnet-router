#!/usr/bin/env bash
# Sets up the self host 62.210.129.131 (spec 3.12) and leaves alone what is already right
# It runs again safely, check-host.sh reads every item back, and it runs as root from this folder
#
#   sudo ./setup-host.sh [--dry-run]               the host settings, then one reboot for kernel 6.8
#   sudo ./setup-host.sh [--dry-run] --lab         lets the raw Firecracker lab's labtap taps pass
#   sudo ./setup-host.sh [--dry-run] --after-lab   closes the lab for good
#   sudo ./setup-host.sh [--dry-run] --pool        the sdb thin pool, once the daemon is shipped
#
# A change to the host table or to ufw first arms bugnet-host-nft-revert.timer, which puts the old
# rules back after 5 minutes unless a fresh SSH login works and stops it first (ruling R4)
# --dry-run prints each change instead of making it
# BUGNET_HOST_ROOT moves every file the script reads under a test folder, with --dry-run only
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
usage="usage: setup-host.sh [--dry-run] [--lab | --after-lab | --pool]"
etc=/etc/bugnet-host
nftdir=$etc/nftables
state=/var/lib/bugnet-host
marker=$state/lab-open
current=/opt/bugnet/host/current
revert=bugnet-host-nft-revert
core_cgroup=0::/system.slice/bugnet-host.service/
lab_taps='labtap*'
mining_src=${BUGNET_MINING_POOLS:-$here/../vps/config/mining-pools.txt}
daemon_units=(bugnet-host.service bugnet-host-relay.socket bugnet-host-relay.service
	bugnet-host-logs.service)
mounts=('run-bugnet\x2dhost-templates.mount' 'run-bugnet\x2dhost-jail.mount')

dry=0
mode=setup
root=
armed=0
reboot=0
apt_updated=0
put_changed=0
files_changed=0
scratch=

die() {
	printf 'setup-host.sh: %s\n' "$*" >&2
	exit 1
}

say() {
	printf 'setup-host.sh: %s\n' "$*"
}

cleanup() {
	if [[ -n $scratch ]]; then
		ip netns del "$scratch" 2>/dev/null || true
	fi
}

# run prints a command under --dry-run and runs it otherwise
run() {
	if ((dry)); then
		printf '+ %s\n' "$*"
	else
		"$@"
	fi
}

# put writes stdin to a file whose content differs, and sets put_changed
put() {
	local path=$1 mode=$2 owner=$3 want have tmp
	want=$(
		cat
		printf x
	)
	want=${want%x}
	put_changed=0
	if [[ -f $root$path ]]; then
		have=$(
			cat "$root$path"
			printf x
		)
		if [[ ${have%x} == "$want" ]]; then
			return 0
		fi
	fi
	put_changed=1
	if ((dry)); then
		printf '+ write %s (%s %s)\n' "$path" "$mode" "$owner"
		printf '%s' "$want" | sed 's/^/  | /'
		return 0
	fi
	mkdir -p "$(dirname "$path")"
	tmp=$(mktemp "$path.XXXXXX")
	printf '%s' "$want" >"$tmp"
	chmod "$mode" "$tmp"
	chown "$owner" "$tmp"
	mv -f "$tmp" "$path"
}

# drop removes a file that exists, and sets put_changed
drop() {
	put_changed=0
	if [[ -e $root$1 ]]; then
		run rm -f "$1"
		put_changed=1
	fi
}

# dir makes a directory with a mode and owner unless it has them already
dir() {
	local path=$1 mode=$2 owner=$3
	if [[ $(stat -c '%a %U:%G' "$root$path" 2>/dev/null) != "${mode#0} $owner" ]]; then
		run install -d -m "$mode" -o "${owner%:*}" -g "${owner#*:}" "$path"
	fi
}

installed() {
	dpkg-query -W -f='${Status}' "$1" 2>/dev/null | grep -q 'install ok installed'
}

apt_install() {
	local p missing=()
	for p in "$@"; do
		if ! installed "$p"; then
			missing+=("$p")
		fi
	done
	if ((${#missing[@]} == 0)); then
		return 0
	fi
	if ((!apt_updated)); then
		run apt-get update -q
		apt_updated=1
	fi
	run apt-get install -y "${missing[@]}"
}

enabled() {
	systemctl is-enabled -q "$1" 2>/dev/null
}

active() {
	systemctl is-active -q "$1" 2>/dev/null
}

lab_is_open() {
	[[ -f $root$marker ]]
}

# stray_firecracker prints the pids of firecracker processes outside the core's cgroup
stray_firecracker() {
	ps -ww -eo pid=,comm=,cgroup= 2>/dev/null | awk -v core="$core_cgroup" '
		$2 == "firecracker" && index($NF, core) != 1 { printf "%s%s", sep, $1; sep = " " }'
}

#### The host table

# mining_nft prints the host table's mining set from mining-pools.txt, at most 10,000 ranges
mining_nft() {
	local line i n=0 ips=() re='^[0-9]{1,3}(\.[0-9]{1,3}){3}(/[0-9]{1,2})?$'
	[[ -f $mining_src ]] || die "$mining_src is missing"
	while IFS= read -r line || [[ -n $line ]]; do
		line=${line%%#*}
		line=${line//[[:space:]]/}
		if [[ -z $line ]]; then
			continue
		fi
		[[ $line =~ $re ]] || die "$mining_src holds $line, which is no IPv4 address or range"
		ips+=("$line")
	done <"$mining_src"
	n=${#ips[@]}
	((n <= 10000)) || die "$mining_src holds $n ranges, the host table takes at most 10,000"
	printf '# Written by setup-host.sh from mining-pools.txt, the mining set of the host table\n'
	if ((n == 0)); then
		return 0
	fi
	printf 'add element inet bugnet_host mining {\n'
	for ((i = 0; i < n - 1; i++)); do
		printf '\t%s,\n' "${ips[i]}"
	done
	printf '\t%s\n}\n' "${ips[n - 1]}"
}

# lab_nft prints the rules that let the lab's taps through the host table
lab_nft() {
	local add='insert rule inet bugnet_host' v4='meta nfproto ipv4 counter'
	printf '# Written by setup-host.sh --lab for raw Firecracker, --after-lab removes it\n'
	printf '%s input iifname "%s" %s accept\n' "$add" "$lab_taps" "$v4"
	printf '%s forward iifname "eno1" oifname "%s" ct state established,related %s accept\n' \
		"$add" "$lab_taps" "$v4"
	printf '%s forward iifname "%s" oifname "eno1" %s accept\n' "$add" "$lab_taps" "$v4"
	printf '%s postrouting iifname "%s" oifname "eno1" %s masquerade\n' "$add" "$lab_taps" "$v4"
}

# nftables_conf prints /etc/nftables.conf, with the lab's rules while the lab is open
nftables_conf() {
	printf '#!/usr/sbin/nft -f\n'
	printf '# Written by setup-host.sh, the self host table and its mining set\n'
	printf 'include "%s"\n' "$nftdir/bugnet_host.nft" "$nftdir/mining.nft"
	if (($1)); then
		printf 'include "%s"\n' "$nftdir/lab.nft"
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

# expected_listing loads /etc/nftables.conf into a scratch netns and lists it the same way
expected_listing() {
	local out rc=0
	scratch=bnhost-check-$$
	ip netns add "$scratch" || return 1
	if ip netns exec "$scratch" nft -f /etc/nftables.conf; then
		out=$(table_listing "ip netns exec $scratch") || rc=1
	else
		rc=1
	fi
	ip netns del "$scratch" || true
	scratch=
	((rc == 0)) || return 1
	printf '%s\n' "$out"
}

# table_is_current tells whether the live host table is what /etc/nftables.conf loads
table_is_current() {
	local live want
	if ((EUID != 0)); then
		say "the live table needs root to read, taken as current"
		return 0
	fi
	live=$(table_listing "") || return 1
	want=$(expected_listing) || die "/etc/nftables.conf does not load in a scratch netns"
	[[ $live == "$want" ]]
}

revert_script() {
	cat <<EOF
#!/bin/bash
# Puts back the host rules saved by setup-host.sh when no fresh SSH login stopped the timer
nft delete table inet bugnet_host 2>/dev/null
if [ -s $state/nft-saved.nft ]; then nft -f $state/nft-saved.nft; fi
if [ -f $state/nft-saved-ufw ]; then ufw --force enable; fi
logger -t setup-host.sh "host rules reverted, no fresh SSH login stopped $revert.timer"
EOF
}

# arm_revert saves the live rules and starts a timer that puts them back in 5 minutes (ruling R4)
arm_revert() {
	if ((armed)); then
		return 0
	fi
	if active "$revert.timer"; then
		die "$revert.timer of an earlier run is armed, log in again over SSH and stop it first"
	fi
	if nft list table inet bugnet_host >/dev/null 2>&1; then
		put "$state/nft-saved.nft" 0600 root:root < <(nft -s list table inet bugnet_host)
	else
		drop "$state/nft-saved.nft"
	fi
	if ufw status 2>/dev/null | grep -q '^Status: active'; then
		put "$state/nft-saved-ufw" 0600 root:root < <(printf 'ufw was active\n')
	else
		drop "$state/nft-saved-ufw"
	fi
	put "$state/nft-revert.sh" 0700 root:root < <(revert_script)
	run systemd-run --unit="$revert" --collect --on-active=300 --timer-property=AccuracySec=1s \
		/bin/bash "$state/nft-revert.sh"
	armed=1
}

# install_rules writes the table files and /etc/nftables.conf once they load in the kernel
install_rules() {
	local lab=$1 table mining labrules tmp
	table=$(cat "$here/bugnet_host.nft")
	mining=$(mining_nft)
	labrules=$(lab_nft)
	if ((!dry)); then
		tmp=$(mktemp)
		printf '%s\n' "$table" "$mining" >"$tmp"
		if ((lab)); then
			printf '%s\n' "$labrules" >>"$tmp"
		fi
		if ! nft -c -f "$tmp"; then
			rm -f "$tmp"
			die "the new host rules do not load, nothing changed"
		fi
		rm -f "$tmp"
	fi
	files_changed=0
	put "$nftdir/bugnet_host.nft" 0644 root:root < <(printf '%s\n' "$table")
	files_changed=$((files_changed | put_changed))
	put "$nftdir/mining.nft" 0644 root:root < <(printf '%s\n' "$mining")
	files_changed=$((files_changed | put_changed))
	if ((lab)); then
		put "$nftdir/lab.nft" 0644 root:root < <(printf '%s\n' "$labrules")
		files_changed=$((files_changed | put_changed))
	else
		drop "$nftdir/lab.nft"
		files_changed=$((files_changed | put_changed))
	fi
	put /etc/nftables.conf 0755 root:root < <(nftables_conf "$lab")
	files_changed=$((files_changed | put_changed))
}

# load_rules loads /etc/nftables.conf when the live table differs, with a revert armed first
load_rules() {
	if ((!files_changed)) && table_is_current; then
		return 0
	fi
	arm_revert
	if active nftables.service; then
		run systemctl reload nftables.service
	else
		run systemctl start nftables.service
	fi
	if ((!dry)) && ! table_is_current; then
		die "the live host table differs from /etc/nftables.conf after the load"
	fi
}

ufw_off() {
	if ufw status 2>/dev/null | grep -q '^Status: active'; then
		arm_revert
		run ufw --force disable
	fi
	if enabled ufw.service; then
		run systemctl disable ufw.service
	fi
}

#### The steps of a plain run, in order

step_kernel() {
	apt_install linux-generic-hwe-22.04
	case $(uname -r) in
	6.8.*) ;;
	*) reboot=1 ;;
	esac
}

step_swap() {
	if [[ -n $(swapon --show --noheadings 2>/dev/null) ]]; then
		run swapoff -a
	fi
	if [[ -f $root/etc/fstab ]]; then
		put /etc/fstab 0644 root:root < <(awk '$1 !~ /^#/ && $3 == "swap" { next } { print }' \
			"$root/etc/fstab")
	fi
}

step_chrony() {
	apt_install chrony
	if ! enabled chrony.service || ! active chrony.service; then
		run systemctl enable --now chrony.service
	fi
}

step_state() {
	if ! getent group bugnet-host >/dev/null; then
		run groupadd --system bugnet-host
	fi
	dir "$state" 0750 root:bugnet-host
	dir "$state/keys" 0700 root:root
	dir "$etc" 0755 root:root
	dir "$nftdir" 0755 root:root
}

smart_hook() {
	cat <<EOF
#!/bin/sh
# Adds each smartd warning to the log the self host core reads into its problem lines
printf '%s %s %s %s\\n' "\$(date -u +%Y-%m-%dT%H:%M:%SZ)" "\$SMARTD_DEVICE" "\$SMARTD_FAILTYPE" \\
	"\$SMARTD_MESSAGE" >>$state/smart.log
EOF
}

step_smart() {
	local runner=/usr/share/smartmontools/smartd-runner
	apt_install smartmontools
	put /etc/smartmontools/run.d/50bugnet-host 0755 root:root < <(smart_hook)
	put /etc/smartd.conf 0644 root:root < <(printf '%s\n' \
		'# Written by setup-host.sh, every disk, warnings reach smart.log through run.d' \
		"DEVICESCAN -a -d removable -n standby,q -m root -M exec $runner")
	if ! enabled smartmontools.service || ! active smartmontools.service; then
		run systemctl enable --now smartmontools.service
	elif ((put_changed)); then
		run systemctl restart smartmontools.service
	fi
}

step_needrestart() {
	# shellcheck disable=SC2016 # a Perl line, never expanded
	put /etc/needrestart/conf.d/bugnet-host.conf 0644 root:root < <(printf '%s\n' \
		'# Written by setup-host.sh, needrestart never restarts the self host units' \
		'$nrconf{override_rc}{qr(^bugnet-host)} = 0;')
}

step_firewall() {
	local lab=0
	apt_install nftables
	if lab_is_open; then
		lab=1
	fi
	install_rules "$lab"
	if ! enabled nftables.service; then
		run systemctl enable nftables.service
	fi
	load_rules
	ufw_off
}

step_sysctl() {
	local line key want apply=0
	put /etc/modules-load.d/bugnet-host.conf 0644 root:root < <(printf 'nf_conntrack\n')
	put /etc/sysctl.d/90-bugnet-host.conf 0644 root:root <"$here/sysctl.conf"
	apply=$put_changed
	while IFS= read -r line; do
		line=${line%%#*}
		key=${line%%=*}
		key=${key//[[:space:]]/}
		want=${line#*=}
		want=${want//[[:space:]]/}
		if [[ -n $key && $key != *'*'* && $(sysctl -n "$key" 2>/dev/null) != "$want" ]]; then
			apply=1
		fi
	done <"$here/sysctl.conf"
	if ((apply)); then
		run modprobe nf_conntrack
		run systemctl restart systemd-sysctl.service
	fi
}

step_tunables() {
	local hp=$root/sys/module/kvm/parameters/halt_poll_ns
	put /etc/tmpfiles.d/bugnet-host.conf 0644 root:root < <(printf '%s\n' \
		'# Written by setup-host.sh, KSM off and THP on madvise at every boot' \
		'w /sys/kernel/mm/ksm/run - - - - 0' \
		'w /sys/kernel/mm/transparent_hugepage/enabled - - - - madvise')
	if [[ $(cat "$root/sys/kernel/mm/ksm/run" 2>/dev/null) != 0 ]] ||
		! grep -q '\[madvise\]' "$root/sys/kernel/mm/transparent_hugepage/enabled" 2>/dev/null; then
		run systemd-tmpfiles --create /etc/tmpfiles.d/bugnet-host.conf
	fi
	put /etc/modprobe.d/bugnet-kvm.conf 0644 root:root < <(printf '%s\n' \
		'# Written by setup-host.sh, vCPUs are shared, so KVM never polls a halted one' \
		'options kvm halt_poll_ns=0')
	if [[ -f $hp && $(cat "$hp") != 0 ]]; then
		run sh -c 'echo 0 >/sys/module/kvm/parameters/halt_poll_ns'
	fi
}

# board_watchdog tells whether a watchdog other than softdog is registered
board_watchdog() {
	local f
	for f in "$root"/sys/class/watchdog/watchdog*/identity; do
		if [[ -f $f && $(cat "$f") != "Software Watchdog" ]]; then
			return 0
		fi
	done
	return 1
}

# watchdog_unit loads the driver by name at boot, since modules-load.d skips deny-listed drivers
watchdog_unit() {
	cat <<EOF
# Written by setup-host.sh, Ubuntu deny-lists every watchdog driver, so modprobe loads it by name
[Unit]
Description=Bugnet watchdog driver for RuntimeWatchdogSec
DefaultDependencies=no
Before=sysinit.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/sbin/modprobe $1

[Install]
WantedBy=sysinit.target
EOF
}

step_watchdog() {
	local unit=/etc/systemd/system/bugnet-watchdog.service driver='' m
	if [[ -f $root$unit ]]; then
		driver=$(sed -n 's|^ExecStart=/sbin/modprobe ||p' "$root$unit")
	fi
	if [[ -z $driver ]]; then
		for m in iTCO_wdt sp5100_tco; do
			if ! run modprobe "$m" 2>/dev/null; then
				continue
			fi
			if board_watchdog; then
				driver=$m
				break
			fi
			run modprobe -r "$m" 2>/dev/null || true
		done
		driver=${driver:-softdog}
	fi
	put "$unit" 0644 root:root < <(watchdog_unit "$driver")
	if ((put_changed)); then
		run systemctl daemon-reload
	fi
	if ! enabled bugnet-watchdog.service; then
		run systemctl enable bugnet-watchdog.service
	fi
	drop /etc/modules-load.d/bugnet-host-watchdog.conf
	if [[ ! -e $root/dev/watchdog ]]; then
		run modprobe "$driver"
	fi
	put /etc/systemd/system.conf.d/bugnet-host.conf 0644 root:root < <(printf '%s\n' \
		'# Written by setup-host.sh, systemd resets the host after 60 seconds hung' \
		'[Manager]' 'RuntimeWatchdogSec=60s')
	if ((put_changed)); then
		run systemctl daemon-reexec
	fi
}

step_users() {
	local u
	for u in bnrelay bnlogs bnimage; do
		if ! id -u "$u" >/dev/null 2>&1; then
			run useradd --system --user-group --no-create-home --home-dir /nonexistent \
				--shell /usr/sbin/nologin "$u"
		fi
	done
	for u in bnlogs bnimage; do
		if ! id -nG "$u" 2>/dev/null | tr ' ' '\n' | grep -qx bugnet-host; then
			run usermod -a -G bugnet-host "$u"
		fi
	done
	dir "$state/logs" 0750 bnlogs:bnlogs
}

step_units() {
	local u changed=0 remount=()
	for u in "${daemon_units[@]}"; do
		put "/etc/systemd/system/$u" 0644 root:root <"$here/systemd/$u"
		changed=$((changed | put_changed))
	done
	for u in "${mounts[@]}"; do
		put "/etc/systemd/system/$u" 0644 root:root <"$here/systemd/$u"
		changed=$((changed | put_changed))
		if ((put_changed)); then
			remount+=("$u")
		fi
	done
	if ((changed)); then
		run systemctl daemon-reload
	fi
	for u in "${mounts[@]}"; do
		if ! enabled "$u" || ! active "$u"; then
			run systemctl enable --now "$u"
		elif [[ " ${remount[*]-} " == *" $u "* ]]; then
			run systemctl reload "$u"
		fi
	done
}

step_upgrades() {
	apt_install unattended-upgrades
	put /etc/apt/apt.conf.d/20auto-upgrades 0644 root:root < <(printf '%s\n' \
		'APT::Periodic::Update-Package-Lists "1";' 'APT::Periodic::Unattended-Upgrade "1";')
}

#### The modes

setup() {
	step_kernel
	step_swap
	step_chrony
	step_state
	step_smart
	step_needrestart
	step_firewall
	step_sysctl
	step_tunables
	step_watchdog
	step_users
	step_units
	step_upgrades
}

lab_open() {
	[[ -f $root$nftdir/bugnet_host.nft ]] ||
		die "the host table is not installed, run setup-host.sh first"
	install_rules 1
	load_rules
	put "$marker" 0644 root:root < <(printf 'open, setup-host.sh --after-lab closes it\n')
	say "the lab is open, taps named $lab_taps pass the host table until --after-lab"
}

lab_close() {
	local pids g
	pids=$(stray_firecracker)
	[[ -z $pids ]] ||
		die "firecracker $pids runs outside bugnet-host, stop it with /opt/lab/scripts/stopvms.sh"
	install_rules 0
	load_rules
	if [[ -e $root/opt/lab/bin ]]; then
		run rm -rf /opt/lab/bin
	fi
	for g in kvm lxd; do
		if id -nG bugnet 2>/dev/null | tr ' ' '\n' | grep -qx "$g"; then
			run gpasswd -d bugnet "$g"
		fi
	done
	if [[ -e $root$marker ]]; then
		run rm -f "$marker"
	fi
}

pool() {
	local hostctl=$current/bugnet-hostctl
	[[ -x $root$hostctl ]] || die "$hostctl is missing, ship it first with ship-host.sh --first"
	if [[ -f $root$state/thin.json ]]; then
		say "the thin pool exists, $state/thin.json"
		return 0
	fi
	run "$hostctl" pool init
}

finish() {
	if ((armed)); then
		say "the host rules changed and $revert.timer puts the old ones back in 5 minutes"
		say "log in again over SSH now, then run systemctl stop $revert.timer"
	fi
	if ((reboot)); then
		say "reboot then, linux-generic-hwe-22.04 is installed and $(uname -r) runs"
	fi
}

while (($#)); do
	case $1 in
	--dry-run) dry=1 ;;
	--lab | --after-lab | --pool)
		[[ $mode == setup ]] || die "$usage"
		mode=${1#--}
		;;
	-h | --help)
		printf '%s\n' "$usage"
		exit 0
		;;
	*) die "$usage" ;;
	esac
	shift
done
root=${BUGNET_HOST_ROOT:-}
[[ -z $root ]] || ((dry)) || die "BUGNET_HOST_ROOT works only with --dry-run"
((dry)) || ((EUID == 0)) || die "run it as root, with sudo"
export DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l
trap cleanup EXIT

case $mode in
setup) setup ;;
lab) lab_open ;;
after-lab) lab_close ;;
pool) pool ;;
esac
finish
