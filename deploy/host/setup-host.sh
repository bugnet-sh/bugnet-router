#!/usr/bin/env bash
# Sets up the self host 62.210.129.131 (spec 3.12) and leaves alone what is already right
# It runs again safely, check-host.sh reads every item back, and it runs as root from this folder
#
#   sudo ./setup-host.sh [--dry-run]               the host settings, then one reboot for kernel 6.8
#   sudo ./setup-host.sh [--dry-run] --lab         lets the raw Firecracker lab's labtap taps pass
#   sudo ./setup-host.sh [--dry-run] --after-lab   closes the lab for good
#   sudo ./setup-host.sh [--dry-run] --pool        the sdb thin pool, once the daemon is shipped
#
# --pool lays out [io] device of the host.toml beside it, wiping it unless both partitions exist
# It refuses a disk that holds swap, a volume or a mount with anything but lost+found in it
#
# A run that changes the host rules or ufw first saves the rule files and the live rules (ruling R4)
# It then arms bugnet-host-nft-revert.timer, before it writes anything else
# The timer puts them back after 5 minutes unless a fresh SSH login works and stops it first
# --dry-run prints each change instead of making it
# BUGNET_HOST_ROOT moves every file the script reads under a test folder, with --dry-run only
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
usage="usage: setup-host.sh [--dry-run] [--lab | --after-lab | --pool]"
etc=/etc/bugnet-host
nftdir=$etc/nftables
state=/var/lib/bugnet-host
marker=$state/lab-open
save=$state/nft-revert
current=/opt/bugnet/host/current
revert=bugnet-host-nft-revert
# every VM runs in a scope of its own under bugnet-vms.slice, never in the core's unit (R7)
vm_scopes=0::/bugnet.slice/bugnet-vms.slice/bugnet-vm-
lab_taps='labtap*'
mining_src=${BUGNET_MINING_POOLS:-$here/../vps/config/mining-pools.txt}
daemon_units=(bugnet-host.service bugnet-host-relay.socket bugnet-host-relay.service
	bugnet-host-logs.service)
mounts=('run-bugnet\x2dhost-jail.mount')
old_templates='run-bugnet\x2dhost-templates.mount'
# The pool's two partitions, by the links 56-bugnet-thin.rules makes from their GPT names
pool_meta=/dev/disk/by-id/bugnet-thin-meta
pool_data=/dev/disk/by-id/bugnet-thin-data
# The files the revert puts back, mining.nft so that its removal is undone too
managed=(/etc/nftables.conf "$nftdir/bugnet_host.nft" "$nftdir/mining.nft" "$nftdir/lab.nft"
	"$marker")

dry=0
mode=setup
root=
lab=0
pending=0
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

# unchanged tells whether a file already holds stdin
unchanged() {
	local want have
	want=$(
		cat
		printf x
	)
	[[ -f $root$1 ]] || return 1
	have=$(
		cat "$root$1"
		printf x
	)
	[[ $have == "$want" ]]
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

# ufw_active reads all of ufw's status, so grep never cuts its pipe short
ufw_active() {
	ufw status 2>/dev/null | grep '^Status: active' >/dev/null
}

# stray_firecracker prints the pids of firecracker processes outside the VM scopes
stray_firecracker() {
	ps -ww -eo pid=,comm=,cgroup= 2>/dev/null | awk -v vms="$vm_scopes" '
		$2 == "firecracker" && index($NF, vms) != 1 { printf "%s%s", sep, $1; sep = " " }'
}

# check_mining_list fails unless mining-pools.txt holds IPv4 addresses or ranges, at most 10,000
check_mining_list() {
	local line n=0 re='^[0-9]{1,3}(\.[0-9]{1,3}){3}(/[0-9]{1,2})?$'
	[[ -f $mining_src ]] || die "$mining_src is missing"
	while IFS= read -r line || [[ -n $line ]]; do
		line=${line%%#*}
		line=${line//[[:space:]]/}
		if [[ -z $line ]]; then
			continue
		fi
		[[ $line =~ $re ]] || die "$mining_src holds $line, which is no IPv4 address or range"
		n=$((n + 1))
	done <"$mining_src"
	((n <= 10000)) || die "$mining_src holds $n ranges, the slots take at most 10,000"
}

#### The host table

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

# wanted_rules prints the rules the host table should hold, the lab's too while it is open
wanted_rules() {
	cat "$here/bugnet_host.nft"
	if ((lab)); then
		lab_nft
	fi
}

# nftables_conf prints /etc/nftables.conf, with the lab's rules while the lab is open
nftables_conf() {
	printf '#!/usr/sbin/nft -f\n'
	printf '# Written by setup-host.sh, the self host table\n'
	printf 'include "%s"\n' "$nftdir/bugnet_host.nft"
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
	ip netns del "$scratch" || true
	scratch=
	((rc == 0)) || return 1
	printf '%s\n' "$out"
}

# live_matches tells whether the live host table lists as the wanted rules do
live_matches() {
	local live want
	if ((EUID != 0)) && [[ -z $root ]]; then
		say "the live table needs root to read, taken as current"
		return 0
	fi
	live=$(table_listing "") || return 1
	want=$(scratch_listing /dev/stdin < <(wanted_rules)) ||
		die "the new host rules do not load in a scratch netns"
	[[ $live == "$want" ]]
}

# boot_matches tells whether the live host table lists as /etc/nftables.conf does
boot_matches() {
	local live want
	live=$(table_listing "") || return 1
	want=$(scratch_listing "$root/etc/nftables.conf") || return 1
	[[ $live == "$want" ]]
}

# rules_pending tells whether a rule file, the live host table or ufw is not yet as wanted
rules_pending() {
	if ! unchanged "$nftdir/bugnet_host.nft" <"$here/bugnet_host.nft" ||
		! unchanged /etc/nftables.conf < <(nftables_conf "$lab") ||
		[[ -e $root$nftdir/mining.nft ]]; then
		return 0
	fi
	if ((lab)); then
		if ! unchanged "$nftdir/lab.nft" < <(lab_nft); then
			return 0
		fi
	elif [[ -e $root$nftdir/lab.nft ]]; then
		return 0
	fi
	if [[ $mode == setup ]] && ufw_active; then
		return 0
	fi
	! live_matches
}

revert_script() {
	local f
	printf '%s\n' '#!/bin/bash' \
		'# Puts back the host rules setup-host.sh saved when no fresh SSH login stopped the timer' \
		"save=$save"
	for f in "${managed[@]}"; do
		# shellcheck disable=SC2016 # $save expands when the revert runs
		printf 'if [ -f "$save/%s" ]; then mkdir -p %s && cp -p "$save/%s" %s; ' \
			"${f##*/}" "${f%/*}" "${f##*/}" "$f"
		printf 'else rm -f %s; fi\n' "$f"
	done
	# shellcheck disable=SC2016 # $save expands when the revert runs
	printf '%s\n' 'nft delete table inet bugnet_host 2>/dev/null' \
		'if [ -s "$save/ruleset.nft" ]; then nft -f "$save/ruleset.nft"; fi' \
		'if [ -f "$save/ufw-active" ]; then ufw --force enable; fi' \
		"logger -t setup-host.sh \"host rules reverted, no fresh SSH login stopped $revert.timer\""
}

# save_rules keeps the files the revert puts back, the live host table and whether ufw is on
save_rules() {
	local f
	if [[ -e $root$save ]]; then
		run rm -rf "$save"
	fi
	run install -d -m 0700 -o root -g root "$save"
	for f in "${managed[@]}"; do
		if [[ -f $root$f ]]; then
			run cp -p "$f" "$save/${f##*/}"
		fi
	done
	if nft list table inet bugnet_host >/dev/null 2>&1; then
		put "$save/ruleset.nft" 0600 root:root < <(nft -s list table inet bugnet_host)
	fi
	if ufw_active; then
		put "$save/ufw-active" 0600 root:root < <(printf 'ufw was active\n')
	fi
	put "$save/revert.sh" 0700 root:root < <(revert_script)
}

start_revert() {
	run systemd-run --unit="$revert" --collect --on-active=300 --timer-property=AccuracySec=1s \
		/bin/bash "$save/revert.sh"
}

# arm_revert saves the rules and starts the timer that puts them back in 5 minutes (ruling R4)
# Once armed it starts the timer again when it fired or was stopped before the rules changed
arm_revert() {
	local f
	if ((armed)); then
		if ((!dry)) && ! active "$revert.timer"; then
			say "$revert.timer is no longer armed, so it starts again before the rules change"
			start_revert
		fi
		return 0
	fi
	save_rules
	start_revert
	armed=1
	say "the host rules will change, $revert.timer puts the old ones back in 5 minutes"
	# An older setup-host.sh kept its revert files in the state folder itself
	for f in nft-saved.nft nft-saved-ufw nft-revert.sh; do
		drop "$state/$f"
	done
}

# plan_rules checks the wanted rules and arms the revert when anything is going to change
plan_rules() {
	if ((!dry)) && ! nft -c -f <(wanted_rules); then
		die "the new host rules do not load, nothing changed"
	fi
	if rules_pending; then
		pending=1
		arm_revert
	fi
}

# install_rules writes the table files and /etc/nftables.conf, with the revert armed first
install_rules() {
	if ((pending)); then
		arm_revert
	fi
	files_changed=0
	put "$nftdir/bugnet_host.nft" 0644 root:root <"$here/bugnet_host.nft"
	files_changed=$((files_changed | put_changed))
	if ((lab)); then
		put "$nftdir/lab.nft" 0644 root:root < <(lab_nft)
	else
		drop "$nftdir/lab.nft"
	fi
	files_changed=$((files_changed | put_changed))
	drop "$nftdir/mining.nft"
	files_changed=$((files_changed | put_changed))
	put /etc/nftables.conf 0755 root:root < <(nftables_conf "$lab")
	files_changed=$((files_changed | put_changed))
}

# load_rules loads /etc/nftables.conf when the live table is not as wanted, with the revert armed
load_rules() {
	if ((!files_changed)) && live_matches; then
		return 0
	fi
	arm_revert
	if active nftables.service; then
		run systemctl reload nftables.service
	else
		run systemctl start nftables.service
	fi
	if ((dry)); then
		return 0
	fi
	boot_matches || die "the live host table differs from /etc/nftables.conf after the load"
	say "the new host rules are loaded, prove a fresh SSH login now, then stop $revert.timer"
}

ufw_off() {
	if ufw_active; then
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

# step_state makes the state folders, templates among them on the root disk (ruling R5)
step_state() {
	if ! getent group bugnet-host >/dev/null; then
		run groupadd --system bugnet-host
	fi
	dir "$state" 0750 root:bugnet-host
	dir "$state/keys" 0700 root:root
	dir "$state/templates" 0700 root:root
	dir "$etc" 0755 root:root
	dir "$nftdir" 0755 root:root
}

# step_mining installs the mining-pool list each VM's slot rules drop (S4)
step_mining() {
	put "$etc/mining-pools.txt" 0644 root:root <"$mining_src"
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
	install_rules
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

# step_udev keeps udev from reading the thin pools' devices, whose bytes the VMs write (spec 3.6)
step_udev() {
	put /etc/udev/rules.d/56-bugnet-thin.rules 0644 root:root <"$here/56-bugnet-thin.rules"
	if ((put_changed)); then
		run udevadm control --reload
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
	# The relay sees this folder alone of the state folder, through its unit (R37)
	dir "$state/relay" 0750 root:bnrelay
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
	# Templates live on the root disk (ruling R5), so a templates tmpfs comes down for good
	if [[ -f $root/etc/systemd/system/$old_templates ]]; then
		run systemctl disable --now "$old_templates"
		drop "/etc/systemd/system/$old_templates"
		changed=1
	elif findmnt -n --mountpoint /run/bugnet-host/templates >/dev/null 2>&1; then
		run umount /run/bugnet-host/templates
	fi
	if [[ -d $root/run/bugnet-host/templates ]]; then
		run rmdir --ignore-fail-on-non-empty /run/bugnet-host/templates
	fi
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

# setup checks its inputs and arms the revert before the first step writes anything
setup() {
	check_mining_list
	apt_install nftables
	if lab_is_open; then
		lab=1
	fi
	plan_rules
	step_kernel
	step_swap
	step_chrony
	step_state
	step_mining
	step_smart
	step_needrestart
	step_firewall
	step_sysctl
	step_tunables
	step_udev
	step_watchdog
	step_users
	step_units
	step_upgrades
}

# lab_open is safe to run again, also after a reboot of the lab period (S1)
lab_open() {
	[[ -f $root$nftdir/bugnet_host.nft ]] ||
		die "the host table is not installed, run setup-host.sh first"
	lab=1
	plan_rules
	install_rules
	load_rules
	if ! lab_is_open; then
		put "$marker" 0644 root:root < <(printf 'open, setup-host.sh --after-lab closes it\n')
	fi
	say "the lab is open, taps named $lab_taps pass the host table until --after-lab"
}

# lab_close keeps /opt/lab/img and /opt/lab/results and removes the lab's tools and settings
lab_close() {
	local pids g
	pids=$(stray_firecracker)
	[[ -z $pids ]] ||
		die "firecracker $pids runs outside the VM scopes, stop it with /opt/lab/scripts/stopvms.sh"
	lab=0
	plan_rules
	install_rules
	load_rules
	if [[ -e $root/opt/lab/bin ]]; then
		run rm -rf /opt/lab/bin
	fi
	if [[ -e $root/opt/lab/dl/firecracker ]]; then
		run rm -rf /opt/lab/dl/firecracker
	fi
	if [[ -e $root/etc/sysctl.d/90-lab.conf ]]; then
		run rm -f /etc/sysctl.d/90-lab.conf
		run systemctl restart systemd-sysctl.service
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

# pool_disk prints [io] device of the host.toml beside this script, the pool's disk
pool_disk() {
	local d
	d=$(awk '/^\[/ { io = ($0 == "[io]") } io && $1 == "device" { gsub(/"/, "", $3); print $3 }' \
		"$here/host.toml")
	[[ $d =~ ^[a-z]+$ ]] || die "host.toml beside setup-host.sh names no [io] device such as sdb"
	printf '%s' "$d"
}

# grub_off drops a disk from grub-pc's install devices, so no grub upgrade writes the pool disk
grub_off() {
	local disk=$1 cur keep='' d want
	cur=$(debconf-show grub-pc 2>/dev/null | sed -n 's|^[* ]*grub-pc/install_devices: ||p') || true
	if [[ -z $cur ]]; then
		return 0
	fi
	want=$(readlink -f "$root/dev/$disk") || want=/dev/$disk
	for d in ${cur//,/ }; do
		if [[ $(readlink -f "$root$d" 2>/dev/null) != "$want" ]]; then
			keep=${keep:+$keep, }$d
		fi
	done
	if [[ $keep == "$cur" ]]; then
		return 0
	fi
	[[ -n $keep ]] || die "grub-pc boots from /dev/$disk alone, which the pool would wipe"
	run sh -c "echo 'grub-pc grub-pc/install_devices multiselect $keep' | debconf-set-selections"
}

# wipe_disk lays out the pool's partitions, the data one ending 1 MiB early (Task 11 concerns 2, 3)
wipe_disk() {
	local dev=/dev/$1 out name type mnt left mounts=() parts=() m f
	out=$(lsblk -lnpo NAME,TYPE,MOUNTPOINT "$dev") || die "lsblk cannot read $dev"
	while read -r name type mnt; do
		if [[ -z $name ]]; then
			continue
		fi
		case $type in
		disk | part) ;;
		*) die "$name is a $type over $dev, which the pool never wipes" ;;
		esac
		if [[ $mnt == '[SWAP]' ]]; then
			die "$name on $dev is swap, which the pool never wipes"
		elif [[ -n $mnt ]]; then
			[[ -d $root$mnt ]] || die "$name is mounted on $mnt, which cannot be read"
			left=$(
				shopt -s nullglob dotglob
				for f in "$root$mnt"/*; do
					[[ ${f##*/} == lost+found ]] || printf '%s ' "${f##*/}"
				done
			)
			[[ -z $left ]] || die "$name is mounted on $mnt and holds ${left% }, move it first"
			mounts+=("$mnt")
		fi
		if [[ $type == part ]]; then
			parts=("$name" ${parts[@]+"${parts[@]}"})
		fi
	done <<<"$out"
	grub_off "${dev#/dev/}"
	for m in ${mounts[@]+"${mounts[@]}"}; do
		run umount "$m"
		put /etc/fstab 0644 root:root < <(awk -v m="$m" '$1 ~ /^#/ || $2 != m' "$root/etc/fstab")
	done
	run wipefs -a ${parts[@]+"${parts[@]}"} "$dev"
	run sgdisk --zap-all "$dev"
	# the 1 MiB left at the end keeps a whole-disk probe at boot off every guest byte
	run sgdisk -n 1:1MiB:+1GiB -t 1:8300 -c 1:bugnet-thin-meta -n 2:0:-1M -t 2:8300 \
		-c 2:bugnet-thin-data "$dev"
	run partprobe "$dev"
	run udevadm settle
	if ((!dry)) && [[ ! -e $pool_meta || ! -e $pool_data ]]; then
		die "udev made no $pool_meta and $pool_data after the layout of $dev"
	fi
}

# pool makes the thin pool once, over the two partitions of the disk host.toml names
pool() {
	local hostctl=$current/bugnet-hostctl disk
	if [[ ! -x $root$hostctl ]]; then
		((dry)) || die "$hostctl is missing, ship it first with ship-host.sh --first"
		# a dry run before the first ship still shows what the layout wipes
		say "$hostctl is missing until ship-host.sh --first, which runs this step"
	fi
	if [[ -f $root$state/thin.json ]]; then
		say "the thin pool exists, $state/thin.json"
		return 0
	fi
	disk=$(pool_disk)
	# The rule holds before the partitions appear, so udev never probes them
	step_udev
	if [[ -e $root$pool_meta && -e $root$pool_data ]]; then
		say "/dev/$disk is laid out already, its two partitions get a new pool"
	else
		wipe_disk "$disk"
	fi
	run wipefs -a "$pool_meta" "$pool_data"
	run "$hostctl" pool init --meta "$pool_meta" --data "$pool_data"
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
if [[ $mode != pool ]] && active "$revert.timer"; then
	die "$revert.timer of an earlier run is armed, log in again over SSH and stop it first"
fi

case $mode in
setup) setup ;;
lab) lab_open ;;
after-lab) lab_close ;;
pool) pool ;;
esac
finish
