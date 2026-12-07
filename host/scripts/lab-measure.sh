#!/usr/bin/env bash
# Measures the self host on lab daemon VMs and writes results-<mode>.json (plan Task 3b, spec 3.12)
#
#   lab-measure.sh <mode> [--out DIR] [--version V] [--size S] [--max N] [--keep]
#
#   template-size  non-zero and on-disk bytes of each template of the version
#   touched        per size, a VM's memory from create through the saga's boot steps to idle
#   density-s      idle 2x2 sandboxes made until the start line refuses one, share_template true
#   density-c      the same under share_template false
#   honest         a 2x2's detector inputs through a load test, pip, npm, a git clone, a crawler
#   honest-summary the honest results again from a run's files, named by --tag
#   counters       the cost of the core's counter reads at the lab VMs alive now
#   helper         the cost of one agent call, the helper's start included
#   overhead       per size, host memory past the guest's own once the guest fills its memory
#   clean          destroys every lab VM and writes no results file
#
# Every VM is a lab VM bugnet-hostctl lab makes, never raw Firecracker (spec 3.12)
# A density run past the lab's own caps needs host.toml's [lab] and lab identity raised by a ship
# The boot steps are the saga's, setup with its gate and sampler, then harden as for self
# --keep leaves a density run's VMs alive for counters, which clean ends
# --size limits touched and overhead to one size, --max bounds a density run's VMs
# --tag names an honest run's files, --phases picks its phases, loadtest,pip,npm,git,crawler
# Runs as root on the self host with the core up, BUGNET_HOSTCTL moves bugnet-hostctl
set -euo pipefail

usage="usage: lab-measure.sh <mode> [--out DIR] [--version V] [--size S] [--max N] [--keep]
       [--tag T] [--phases P,Q]
       modes template-size, touched, density-s, density-c, honest, honest-summary, counters,
       helper, overhead, clean"
hostctl=${BUGNET_HOSTCTL:-/opt/bugnet/host/current/bugnet-hostctl}
etc=/etc/bugnet-host
state=/var/lib/bugnet-host
vms=$state/vms
cgroot=/sys/fs/cgroup
core_cg=$cgroot/system.slice/bugnet-host.service
helpers_cg=$cgroot/bugnet-host-helpers
cache_cg=$cgroot/bugnet-host-cache.scope
runner=/usr/local/lib/bugnet/bugnet-run
small=2x2
all_sizes=(canary 2x2 2x4 4x8 4x12)
# The router's default harden ranges, internal/config/hardening.go, which self's rule takes
deny_ranges='["10.0.0.0/8","172.16.0.0/12","192.168.0.0/16","100.64.0.0/10","fc00::/7",
"169.254.0.0/16","fe80::/10","fd00:ec2::254/128"]'
# The flood rule's share of a cap and the caps it reads, as the core has them
cap_share=0.9
# The honest run's crawler, sent to the guest as base64
crawler='import re, sys, time, threading, queue, urllib.request, urllib.parse
end = time.time() + float(sys.argv[1])
q, seen, per, hosts, lock = queue.Queue(), set(), {}, set(), threading.Lock()
pages = [0]
for s in sys.argv[2:]:
    q.put(s)
    seen.add(s)
href = re.compile(rb"href=\"(https?://[^\"#]+)\"")
def work():
    while time.time() < end:
        try:
            u = q.get(timeout=1)
        except queue.Empty:
            continue
        h = urllib.parse.urlsplit(u).hostname or ""
        with lock:
            if per.get(h, 0) >= 5:
                continue
            per[h] = per.get(h, 0) + 1
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 lab-crawler"})
            with urllib.request.urlopen(req, timeout=8) as r:
                body = r.read(1 << 20)
        except Exception:
            continue
        with lock:
            pages[0] += 1
            hosts.add(h)
            for m in href.findall(body):
                v = m.decode("latin-1")
                if v not in seen and len(seen) < 50000:
                    seen.add(v)
                    q.put(v)
ts = [threading.Thread(target=work, daemon=True) for _ in range(32)]
for t in ts:
    t.start()
for t in ts:
    t.join()
print("pages", pages[0], "hosts", len(hosts))
'
crawl_seeds="https://en.wikipedia.org/wiki/List_of_most-visited_websites \
https://news.ycombinator.com/ https://github.com/trending https://www.bbc.com/news"
# stats turns an array of numbers into its count, min, p50, p95, max and mean
stats_jq='def stats: if length == 0 then null else sort | {n: length, min: .[0],
p50: .[((length - 1) * 0.5 | floor)], p95: .[((length - 1) * 0.95 | ceil)], max: .[-1],
mean: ((add / length) * 10 | round / 10)} end;'

mode=
out=.
version=2026.12.1
only_size=
max_vms=512
keep=0
tag=run
phases=loadtest,pip,npm,git,crawler
new_id=
create_err=
create_ms=0
harden=

die() {
	printf 'lab-measure.sh: %s\n' "$*" >&2
	exit 1
}

say() {
	printf 'lab-measure.sh: %s %s\n' "$(date -u +%T)" "$*" >&2
}

now_ms() {
	date +%s%3N
}

# make_vm makes a lab VM, its id in new_id and its time in create_ms, a refusal in create_err
make_vm() {
	local t0 o
	t0=$(now_ms)
	if o=$("$hostctl" lab create --size "$1" --version "$version" 2>&1); then
		new_id=$(head -n 1 <<<"$o")
		create_ms=$(($(now_ms) - t0))
		return 0
	fi
	new_id=
	create_err=$(tail -n 1 <<<"$o")
	return 1
}

destroy() {
	"$hostctl" lab destroy "$1" >/dev/null
}

# guest runs a shell line in a VM through the agent, its output on stdout
guest() {
	"$hostctl" lab exec "$1" -- /bin/sh -c "$2"
}

# harden_spec is the harden spec self's rule gives, with the mining list the host ships
harden_spec() {
	local pools
	pools=$(grep -v '^#' "$etc/mining-pools.txt" | grep . | jq -R . | jq -sc .)
	jq -cn --argjson p "$pools" --argjson d "$deny_ranges" \
		'{v: 1, mail_ports: [25, 465, 587], deny_ranges: $d, pools: $p, allow: [],
		no_gateway: true}'
}

# boot runs the saga's boot steps, setup with the gate and the sampler and then harden
boot() {
	local key seed spec
	key=$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '=')
	seed=$(head -c 32 /dev/urandom | base64)
	spec=$(jq -cn --arg k "$key" --arg s "$seed" '{v: 1, gate_key: $k, gate_listen: ":29417",
		deny_ports: [22, 2022, 29417], sample: true, seed: $s}')
	[[ -n $harden ]] || harden=$(harden_spec)
	guest "$1" "mkdir -p /tmp/bugnet && printf '%s' '$spec' >/tmp/bugnet/setup-spec.json &&
		$runner setup --spec /tmp/bugnet/setup-spec.json" >/dev/null
	guest "$1" "printf '%s' '$harden' >/tmp/bugnet/harden-spec.json &&
		$runner harden --spec /tmp/bugnet/harden-spec.json" >/dev/null
}

record() {
	jq -r "$2" "$vms/$1.json"
}

cgdir() {
	printf '%s/%s' "$cgroot" "$(record "$1" .cgroup)"
}

# mem prints a VM cgroup's memory in MiB, real being what admission counts (R5)
mem() {
	local d
	d=$(cgdir "$1")
	awk -v cur="$(cat "$d/memory.current")" -v peak="$(cat "$d/memory.peak" 2>/dev/null || echo 0)" '
		{ v[$1] = $2 }
		END {
			m = 1048576
			real = cur - v["active_file"] - v["inactive_file"] + v["file_dirty"] + v["file_writeback"]
			if (real < 0) real = 0
			printf "{\"current\":%.1f,\"real\":%.1f,\"anon\":%.1f,\"file\":%.1f,\"shmem\":%.1f,",
				cur / m, real / m, v["anon"] / m, v["file"] / m, v["shmem"] / m
			printf "\"kernel\":%.1f,\"dirty\":%.1f,\"peak\":%.1f}\n", v["kernel"] / m,
				(v["file_dirty"] + v["file_writeback"]) / m, peak / m
		}' "$d/memory.stat"
}

# host_status prints the core's used MiB, budget, MemAvailable and CPU pressure as JSON
host_status() {
	local re rep
	re='^memory used ([0-9]+) MiB of a budget of ([0-9]+) MiB, ([0-9]+) MiB available, '
	re+='cpu some ([0-9.]+)%.*'
	rep='{"used":\1,"budget":\2,"available":\3,"cpu_some":\4}'
	{ "$hostctl" status 2>/dev/null || true; } | sed -En "s/$re/$rep/p"
}

# cpu_us prints a cgroup's CPU time in microseconds
cpu_us() {
	awk '$1 == "usage_usec" { print $2 }' "$1/cpu.stat"
}

# wait_idle waits up to $1 s for every VM named after it to be paused with no dirty pages
wait_idle() {
	local limit=$1 t0 id busy
	shift
	t0=$(date +%s)
	while (($(date +%s) - t0 < limit)); do
		busy=0
		for id in "$@"; do
			if [[ $(record "$id" .paused) != true || $(mem "$id" | jq '.dirty >= 1') == true ]]; then
				busy=1
				break
			fi
		done
		((busy)) || break
		sleep 2
	done
	echo $(($(date +%s) - t0))
}

# wait_flushed waits up to $1 s for the host's dirty and writeback pages to fall under 128 MiB
wait_flushed() {
	local limit=$1 t0
	t0=$(date +%s)
	while (($(date +%s) - t0 < limit)); do
		(($(awk '$1 == "Dirty:" || $1 == "Writeback:" { s += $2 } END { print int(s / 1024) }' \
			/proc/meminfo) < 128)) && break
		sleep 1
	done
	echo $(($(date +%s) - t0))
}

# lab_vms prints the ids of the lab VMs alive, a record still being written left out
lab_vms() {
	local f
	for f in "$vms"/vm-*.json; do
		[[ -e $f ]] || continue
		jq -r 'select(.deployment == "lab" and .state == "running") | .id' "$f" 2>/dev/null || true
	done
}

share_template() {
	awk -F '=' '/^share_template/ { gsub(/[ \t]/, "", $2); print $2 }' "$etc/host.toml"
}

# write puts a mode's results beside the daemon's version, the kernel and the time
write() {
	local m=$1 body=$2 file
	file=$out/results-$m.json
	jq --arg m "$m" --arg at "$(date -u +%FT%TZ)" --arg kernel "$(uname -r)" \
		--arg daemon "$({ "$hostctl" status 2>/dev/null || true; } | grep -m 1 '^version' || true)" \
		'{mode: $m, at: $at, daemon: $daemon, host_kernel: $kernel} + .' <<<"$body" >"$file"
	say "wrote $file"
}

#### Modes

mode_template_size() {
	local rows='[]' t size d
	while IFS= read -r t; do
		size=$(jq -r .size <<<"$t")
		d=$state/templates/$version/$size
		rows=$(jq -c --argjson t "$t" --arg mem "$(du -B1 "$d/mem" | cut -f1)" \
			--arg dir "$(du -sB1 "$d" | cut -f1)" \
			--arg app "$(du -sB1 --apparent-size "$d" | cut -f1)" \
			'. + [{size: $t.size, memory_mib: $t.memory_mib,
			non_zero_mib: ($t.non_zero_bytes / 1048576 * 10 | round / 10),
			mem_file_disk_mib: ($mem | tonumber / 1048576 * 10 | round / 10),
			dir_disk_mib: ($dir | tonumber / 1048576 * 10 | round / 10),
			dir_apparent_mib: ($app | tonumber / 1048576 | round)}]' <<<"$rows")
	done < <("$hostctl" template list | jq -c --arg v "$version" 'select(.version == $v)')
	write template-size "$(jq -n --argjson r "$rows" --arg v "$version" \
		--arg cache "$(cat "$cache_cg/memory.current")" --arg min "$(cat "$cache_cg/memory.min")" \
		'{version: $v, templates: $r, total_disk_mib: ([$r[].dir_disk_mib] | add),
		total_non_zero_mib: ([$r[].non_zero_mib] | add),
		cache_scope_mib: ($cache | tonumber / 1048576 | round), cache_scope_min: $min}')"
}

mode_touched() {
	local rows='[]' s id at_create boot_ms series idle_s idle t0 destroy_ms sizes
	if [[ -n $only_size ]]; then
		sizes=("$only_size")
	else
		sizes=("${all_sizes[@]}")
	fi
	for s in "${sizes[@]}"; do
		say "touched $s"
		if ! make_vm "$s"; then
			rows=$(jq -c --arg s "$s" --arg e "$create_err" '. + [{size: $s, refused: $e}]' \
				<<<"$rows")
			continue
		fi
		id=$new_id
		at_create=$(mem "$id")
		t0=$(now_ms)
		boot "$id"
		boot_ms=$(($(now_ms) - t0))
		series='[]'
		for _ in $(seq 20); do
			series=$(jq -c --argjson m "$(mem "$id")" '. + [$m]' <<<"$series")
			sleep 1
		done
		idle_s=$(wait_idle 300 "$id")
		idle=$(mem "$id")
		t0=$(now_ms)
		destroy "$id"
		destroy_ms=$(($(now_ms) - t0))
		rows=$(jq -c --arg s "$s" --argjson c "$create_ms" --argjson b "$boot_ms" \
			--argjson at "$at_create" --argjson se "$series" --argjson i "$idle" \
			--argjson is "$idle_s" --argjson d "$destroy_ms" \
			'. + [{size: $s, create_ms: $c, boot_ms: $b, at_create: $at,
			start_window_real_max: ([$se[].real] | max), start_window_dirty_max: ([$se[].dirty] | max),
			start_window_real_first4: ([$se[:4][].real] | max), idle_after_s: $is, idle: $i,
			destroy_ms: $d, series_real: [$se[].real]}]' <<<"$rows")
	done
	write "touched${only_size:+-$only_size}" "$(jq -n --argjson r "$rows" \
		--arg st "$(share_template)" \
		'{share_template: ($st == "true"), sizes: $r}')"
}

# mode_density makes idle 2x2 sandboxes with the boot steps until a create is refused once idle
mode_density() {
	local want=$1 name=$2 ids=() creates=() boots=() settled=0 t0 before after mems id
	local destroys=() waits=() refusal='' failed=0 failures='[]' paced=0
	[[ $(share_template) == "$want" ]] ||
		die "host.toml ships share_template $(share_template), $name needs $want"
	before=$(host_status)
	t0=$(date +%s)
	while ((${#ids[@]} < max_vms)); do
		# each new guest zeroes its inode tables, so creates wait for the disk to take the writes
		paced=$((paced + $(wait_flushed 120)))
		if make_vm "$small"; then
			ids+=("$new_id")
			creates+=("$create_ms")
			local b0
			b0=$(now_ms)
			boot "$new_id"
			boots+=($(($(now_ms) - b0)))
			settled=0
			failed=0
			((${#ids[@]} % 10)) || say "$name ${#ids[@]} VMs, $(host_status)"
			continue
		fi
		if [[ $create_err != *"no room"* ]]; then
			# a failed create is a result too, five in a row end the run
			failures=$(jq -c --arg e "$create_err" --argjson n "${#ids[@]}" \
				'. + [{at_vms: $n, error: $e}]' <<<"$failures")
			say "$name create failed at ${#ids[@]} VMs: $create_err"
			failed=$((failed + 1))
			((failed < 5)) || break
			continue
		fi
		refusal=$create_err
		# a refusal right after every VM went idle is the start line, else the boots were in flight
		((settled)) && break
		say "$name refused at ${#ids[@]} VMs, waiting for idle: $create_err"
		waits+=("$(wait_idle 300 "${ids[@]}")")
		settled=1
	done
	waits+=("$(wait_idle 300 "${ids[@]}")")
	after=$(host_status)
	mems='[]'
	for id in "${ids[@]}"; do
		mems=$(jq -c --argjson m "$(mem "$id")" --arg p "$(record "$id" .paused)" \
			'. + [$m + {paused: ($p == "true")}]' <<<"$mems")
	done
	if ((!keep)); then
		for id in "${ids[@]}"; do
			local d0
			d0=$(now_ms)
			destroy "$id"
			destroys+=($(($(now_ms) - d0)))
		done
	fi
	write "$name" "$(jq -n "$stats_jq"' {share_template: ($want == "true"), size: $size,
		vms: ($m | length), paused: ([$m[] | select(.paused)] | length), refusal: $refusal,
		minutes: $min, before: $before, after: $after,
		real_mib: ([$m[].real] | stats), current_mib: ([$m[].current] | stats),
		anon_mib: ([$m[].anon] | stats), shmem_mib: ([$m[].shmem] | stats),
		file_mib: ([$m[].file] | stats), real_total_mib: ([$m[].real] | add),
		create_ms: ($c | stats), boot_ms: ($b | stats), destroy_ms: ($d | stats),
		idle_waits_s: $w, paced_s: $paced, failed_creates: $failures, kept: $keep}' \
		--arg want "$want" --arg size "$small" --argjson m "$mems" --arg refusal "$refusal" \
		--argjson min "$((($(date +%s) - t0) / 60))" --argjson before "${before:-null}" \
		--argjson after "${after:-null}" --argjson keep "$keep" --argjson paced "$paced" \
		--argjson failures "$failures" \
		--argjson c "$(printf '%s\n' "${creates[@]}" | jq -sc .)" \
		--argjson b "$(printf '%s\n' "${boots[@]}" | jq -sc .)" \
		--argjson d "$(printf '%s\n' "${destroys[@]}" | jq -sc 'map(select(. != null))')" \
		--argjson w "$(printf '%s\n' "${waits[@]}" | jq -sc .)")"
}

# sample_slot appends one line of a slot's counters, its seen set and its CPU every 10 s
sample_slot() {
	local ns=$1 cg=$2 file=$3 c s
	while :; do
		c=$(nsenter --net="/run/netns/$ns" nft -j list counters table inet bugnet_slot |
			jq -c '[.nftables[] | select(.counter) | .counter | {(.name): [.packets, .bytes]}] |
			add')
		s=$(nsenter --net="/run/netns/$ns" nft -j list set inet bugnet_slot seen |
			jq '[.nftables[] | select(.set) | (.set.elem // []) | length] | add // 0')
		printf '{"t":%s,"c":%s,"seen":%s,"cpu_us":%s}\n' "$(date +%s.%3N)" "$c" "$s" \
			"$(cpu_us "$cg")" >>"$file"
		sleep 10
	done
}

# honest_summary turns a run's slot samples, phases and probe calls into the detector's inputs
honest_summary() {
	local tag=$1 pps mbit
	pps=$(awk -F '=' '/^vm_pps/ { gsub(/[ \t]/, "", $2); print $2 }' "$etc/host.toml")
	mbit=$(awk -F '=' '/^vm_mbit/ { gsub(/[ \t]/, "", $2); print $2 }' "$etc/host.toml")
	python3 -I - "$out/honest-$tag-samples.jsonl" "$out/honest-$tag-phases.jsonl" "$pps" "$mbit" \
		"$cap_share" "$out/honest-$tag-probe.jsonl" <<'PY'
import json, sys
samples = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
phases = [json.loads(l) for l in open(sys.argv[2]) if l.strip()]
pps_cap, mbit_cap, share = float(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5])
try:
    probe = [json.loads(l) for l in open(sys.argv[6]) if l.strip()]
except OSError:
    probe = []
def lat(a, b):
    ms = sorted(x["ms"] for x in probe if a <= x["t"] <= b)
    if not ms:
        return None
    q = lambda f: ms[min(len(ms) - 1, int(round(f * (len(ms) - 1))))]
    return {"n": len(ms), "p50": q(0.5), "p95": q(0.95), "p99": q(0.99), "max": ms[-1]}
def c(s, n, i=0):
    return s["c"].get(n, [0, 0])[i]
steps = []
for p, s in zip(samples, samples[1:]):
    dt = s["t"] - p["t"]
    if dt <= 0:
        continue
    d = lambda n, i=0: c(s, n, i) - c(p, n, i)
    steps.append({
        "from": p["t"], "to": s["t"], "dt": dt, "seen": s["seen"],
        "unanswered": d("syn_out") - d("synack_in"), "drops": d("drop_deny") + d("drop_mail"),
        "mining": d("drop_mining"), "forged": d("drop_mac") + d("drop_src"),
        "limited": d("drop_limit"), "invalid": d("drop_invalid"), "rest": d("drop_rest"),
        "new_per_s": d("conns_new") / dt, "pps_out": d("pkts_out") / dt,
        "mbit_out": d("pkts_out", 1) * 8 / dt / 1e6, "pps_in": d("pkts_in") / dt,
        "mbit_in": d("pkts_in", 1) * 8 / dt / 1e6,
        "cpu_pct": (s["cpu_us"] - p["cpu_us"]) / 1e4 / dt,
    })
def window_max(st, key, secs):
    best = 0
    for e in st:
        tot = sum(x[key] for x in st if e["to"] - secs <= x["from"] and x["to"] <= e["to"])
        best = max(best, tot)
    return best
def cap_run(st):
    run = best = 0.0
    for x in st:
        at = x["pps_out"] >= share * pps_cap or x["mbit_out"] >= share * mbit_cap
        run = run + x["dt"] if at else 0.0
        best = max(best, run)
    return best
def summary(st):
    if not st:
        return None
    return {
        "seconds": round(st[-1]["to"] - st[0]["from"]),
        "distinct_5m_max": max(x["seen"] for x in st),
        "unanswered_1m_max": window_max(st, "unanswered", 60),
        "drops_10m_max": window_max(st, "drops", 600),
        "mining_10m_max": window_max(st, "mining", 600),
        "forged_1m_max": window_max(st, "forged", 60),
        "limited_total": sum(x["limited"] for x in st),
        "invalid_total": sum(x["invalid"] for x in st),
        "at_cap_run_s": round(cap_run(st)),
        "distinct_while_at_cap_min": min([x["seen"] for x in st
            if x["pps_out"] >= share * pps_cap or x["mbit_out"] >= share * mbit_cap] or [None],
            key=lambda v: 1e9 if v is None else v),
        "new_conns_per_s_max": round(max(x["new_per_s"] for x in st), 1),
        "pps_out_max": round(max(x["pps_out"] for x in st)),
        "mbit_out_max": round(max(x["mbit_out"] for x in st), 1),
        "pps_in_max": round(max(x["pps_in"] for x in st)),
        "mbit_in_max": round(max(x["mbit_in"] for x in st), 1),
        "cpu_pct_max": round(max(x["cpu_pct"] for x in st), 1),
    }
out = {"caps": {"vm_pps": pps_cap, "vm_mbit": mbit_cap, "share": share},
       "samples": len(samples), "all": summary(steps), "phases": []}
for ph in phases:
    st = [x for x in steps if x["to"] > ph["from"] and x["from"] < ph["to"] + 10]
    out["phases"].append({"name": ph["name"], "rc": ph["rc"], "tail": ph["tail"],
                          "seconds": round(ph["to"] - ph["from"]), "inputs": summary(st),
                          "other_vm_exec_ms": lat(ph["from"], ph["to"])})
print(json.dumps(out))
PY
}

# probe_loop times an exec in another VM every 2 s, the SELF13 reading while the run works
probe_loop() {
	local id=$1 file=$2 t0 rc
	while :; do
		t0=$(now_ms)
		rc=0
		guest "$id" true >/dev/null 2>&1 || rc=$?
		printf '{"t":%s,"ms":%s,"rc":%s}\n' "$(date +%s.%3N)" "$(($(now_ms) - t0))" "$rc" >>"$file"
		sleep 2
	done
}

# mode_honest runs the honest phases in one 2x2, a canary beside it answering an exec every 2 s
mode_honest() {
	local id probe ns sampler prober name cmd t0 rc d0 destroy_ms
	local -a names
	IFS=',' read -r -a names <<<"$phases"
	make_vm "$small" || die "no VM for the honest run: $create_err"
	id=$new_id
	boot "$id"
	make_vm canary || die "no probe VM for the honest run: $create_err"
	probe=$new_id
	boot "$probe"
	ns=bn$(record "$id" .slot)
	: >"$out/honest-$tag-samples.jsonl"
	: >"$out/honest-$tag-phases.jsonl"
	: >"$out/honest-$tag-probe.jsonl"
	sample_slot "$ns" "$(cgdir "$id")" "$out/honest-$tag-samples.jsonl" &
	sampler=$!
	probe_loop "$probe" "$out/honest-$tag-probe.jsonl" &
	prober=$!
	trap 'kill "$sampler" "$prober" 2>/dev/null || true' EXIT
	sleep 25
	local -A cmds=(
		[loadtest]="cd /root && head -c 26214400 /dev/urandom >blob &&
			{ timeout 75 curl -s -o /dev/null --parallel --parallel-max 64 \
			'https://speed.cloudflare.com/__down?bytes=100&n=[1-200000]' || true; } &&
			{ timeout 150 curl -s -o /dev/null --parallel --parallel-max 8 -T blob \
			'https://speed.cloudflare.com/__up?n=[1-100000]' || true; } && rm -f blob"
		[pip]="python3 -m venv /root/venv && /root/venv/bin/pip install -q --no-cache-dir \
			numpy pandas scipy scikit-learn matplotlib requests flask django sqlalchemy boto3"
		[npm]="mkdir -p /root/np && cd /root/np && npm init -y >/dev/null &&
			npm install --no-audit --no-fund --loglevel=error express react react-dom next \
			typescript webpack eslint jest lodash axios @babel/core"
		[git]="git clone -q --depth 1 https://github.com/torvalds/linux /root/linux &&
			du -sh /root/linux"
		[crawler]="printf '%s' '$(base64 -w0 <<<"$crawler")' | base64 -d >/root/crawl.py &&
			python3 /root/crawl.py 240 $crawl_seeds"
	)
	for name in "${names[@]}"; do
		[[ -n ${cmds[$name]:-} ]] || die "no honest phase $name"
		cmd=${cmds[$name]}
		say "honest $tag $name"
		t0=$(date +%s.%3N)
		rc=0
		guest "$id" "$cmd" >"$out/honest-$tag-$name.out" 2>&1 || rc=$?
		jq -cn --arg n "$name" --argjson a "$t0" --argjson b "$(date +%s.%3N)" --argjson rc "$rc" \
			--arg tail "$(tail -n 3 "$out/honest-$tag-$name.out")" \
			'{name: $n, from: $a, to: $b, rc: $rc, tail: $tail}' >>"$out/honest-$tag-phases.jsonl"
		# a quiet minute between phases so each window shows its own phase
		sleep 60
	done
	kill "$sampler" "$prober" 2>/dev/null || true
	trap - EXIT
	d0=$(now_ms)
	destroy "$id"
	destroy_ms=$(($(now_ms) - d0))
	destroy "$probe"
	write "honest-$tag" "$(honest_summary "$tag" |
		jq --argjson d "$destroy_ms" '. + {destroy_ms: $d}')"
}

mode_counters() {
	local ids slots=() id n t0 c0 u0 wall cpu calls=() core0 core1 inb0 i ci
	mapfile -t ids < <(lab_vms)
	for id in "${ids[@]}"; do
		slots+=("$(record "$id" .slot)")
	done
	n=${#slots[@]}
	local paused
	paused=$(for id in "${ids[@]}"; do record "$id" .paused; done | grep -c true || true)
	# one pass of the core's per-slot read, two nft calls inside each slot's netns
	c0=$(child_cpu_ms)
	t0=$(now_ms)
	for i in "${slots[@]}"; do
		nsenter --net="/run/netns/bn$i" nft -j list counters table inet bugnet_slot >/dev/null
		nsenter --net="/run/netns/bn$i" nft -j list set inet bugnet_slot seen >/dev/null
	done
	wall=$(($(now_ms) - t0))
	cpu=$(child_cpu_ms)
	cpu=$((cpu - c0))
	# the host table read the core makes each second while a VM is paused, and the core's CPU
	core0=$(cpu_us "$core_cg")
	inb0=$(child_cpu_ms)
	u0=$(date +%s%N)
	for _ in $(seq 60); do
		t0=$(now_ms)
		nft -j list counters table inet bugnet_host >/dev/null
		calls+=($(($(now_ms) - t0)))
		sleep 1
	done
	core1=$(cpu_us "$core_cg")
	ci=$(child_cpu_ms)
	local span_s
	span_s=$(awk -v a="$u0" -v b="$(date +%s%N)" 'BEGIN { printf "%.1f", (b - a) / 1e9 }')
	write counters "$(jq -n "$stats_jq"' {vms: $n, paused: $p, slot_pass_ms: $w,
		slot_pass_cpu_ms: $cpu,
		per_slot_cpu_ms: (if $n > 0 then ($cpu / $n * 100 | round / 100) else null end),
		cpu_pct_at_300_every_10s: (if $n > 0 then ($cpu / $n * 300 / 10000 * 100 * 100 |
			round / 100) else null end),
		cpu_pct_at_512_every_10s: (if $n > 0 then ($cpu / $n * 512 / 10000 * 100 * 100 |
			round / 100) else null end),
		host_table_read_ms: ($calls | stats), host_table_cpu_ms_per_read: ($ci / 60),
		core_cpu_pct: (($core1 - $core0) / 1e4 / $span), span_s: $span}' \
		--argjson n "$n" --argjson p "$paused" --argjson w "$wall" --argjson cpu "$cpu" \
		--argjson calls "$(printf '%s\n' "${calls[@]}" | jq -sc .)" \
		--argjson ci "$((ci - inb0))" --argjson core0 "$core0" --argjson core1 "$core1" \
		--argjson span "$span_s")"
}

# child_cpu_ms prints the CPU the script's waited children used, in milliseconds
child_cpu_ms() {
	awk -v hz="$(getconf CLK_TCK)" '{ printf "%d\n", ($16 + $17) * 1000 / hz }' "/proc/$$/stat"
}

mode_helper() {
	local id calls=() base=() t0 h0 h1 c0 c1 n=100 peak
	make_vm "$small" || die "no VM for the helper run: $create_err"
	id=$new_id
	boot "$id"
	# the socket and the core alone, status needing no helper
	for _ in $(seq "$n"); do
		t0=$(now_ms)
		"$hostctl" status >/dev/null 2>&1 || true
		base+=($(($(now_ms) - t0)))
	done
	h0=$(cpu_us "$helpers_cg")
	c0=$(cpu_us "$core_cg")
	for _ in $(seq "$n"); do
		t0=$(now_ms)
		guest "$id" true >/dev/null
		calls+=($(($(now_ms) - t0)))
	done
	h1=$(cpu_us "$helpers_cg")
	c1=$(cpu_us "$core_cg")
	# one helper's memory, read while a call holds it open, less the folder's own at rest
	local rest held
	rest=$(cat "$helpers_cg/memory.current")
	guest "$id" "sleep 4" >/dev/null &
	sleep 2
	held=$(cat "$helpers_cg/memory.current")
	wait
	peak=$((held - rest))
	destroy "$id"
	write helper "$(jq -n "$stats_jq"' {calls: $n, exec_true_ms: ($e | stats),
		status_ms: ($s | stats),
		helper_cpu_ms_per_call: (($h1 - $h0) / 1000 / $n * 100 | round / 100),
		core_cpu_ms_per_call: (($c1 - $c0) / 1000 / $n * 100 | round / 100),
		helper_held_mib: ($peak / 1048576 * 10 | round / 10)}' --argjson n "$n" \
		--argjson e "$(printf '%s\n' "${calls[@]}" | jq -sc .)" \
		--argjson s "$(printf '%s\n' "${base[@]}" | jq -sc .)" --argjson h0 "$h0" \
		--argjson h1 "$h1" --argjson c0 "$c0" --argjson c1 "$c1" --argjson peak "$peak")"
}

# mode_overhead fills a guest's memory with its own pages and then its page cache (LR dirty)
mode_overhead() {
	local rows='[]' s id d gmib touch fill rc oom0 oom1 sizes st
	if [[ -n $only_size ]]; then
		sizes=("$only_size")
	else
		sizes=(canary "$small" 4x8)
	fi
	for s in "${sizes[@]}"; do
		say "overhead $s"
		if ! make_vm "$s"; then
			rows=$(jq -c --arg s "$s" --arg e "$create_err" '. + [{size: $s, refused: $e}]' \
				<<<"$rows")
			continue
		fi
		id=$new_id
		boot "$id"
		d=$(cgdir "$id")
		gmib=$("$hostctl" template list | jq -r --arg v "$version" --arg s "$s" \
			'select(.version == $v and .size == $s) | .memory_mib')
		touch=$((gmib - 192))
		fill=$((gmib < 2048 ? gmib : 2048))
		oom0=$(awk '$1 == "oom_kill" { print $2 }' "$d/memory.events")
		rc=0
		# the guest takes all it has free but 96 MiB, its own kernel's share left out of touch
		guest "$id" "python3 -c 'import re
m = re.search(r\"MemAvailable: +([0-9]+)\", open(\"/proc/meminfo\").read())
b = bytearray(min(int(m.group(1)) * 1024 - (96 << 20), $touch << 20))
for i in range(0, len(b), 4096): b[i] = 1
print(len(b))' && dd if=/dev/zero of=/root/fill bs=1M count=$fill conv=fsync status=none &&
			sync" >/dev/null 2>&1 || rc=$?
		oom1=$(awk '$1 == "oom_kill" { print $2 }' "$d/memory.events" 2>/dev/null || echo gone)
		st=$(awk '{ printf "\"%s\":%.0f,", $1, $2 }' "$d/memory.stat" 2>/dev/null | sed 's/,$//')
		rows=$(jq -c --arg s "$s" --argjson g "$gmib" --argjson t "$touch" --argjson f "$fill" \
			--argjson rc "$rc" --arg o0 "$oom0" --arg o1 "$oom1" \
			--arg cur "$(cat "$d/memory.current" 2>/dev/null || echo 0)" \
			--arg peak "$(cat "$d/memory.peak" 2>/dev/null || echo 0)" \
			--arg max "$(cat "$d/memory.max" 2>/dev/null || echo 0)" \
			--arg wt "$(cat "$d/waiter/memory.peak" 2>/dev/null || echo 0)" \
			--argjson st "{${st}}" \
			'def mib: tonumber / 1048576 * 10 | round / 10;
			. + [{size: $s, guest_mib: $g, touched_mib: $t, fill_mib: $f, rc: $rc,
			oom_kill: (if $o1 == "gone" then "gone" else ($o1 | tonumber) - ($o0 | tonumber) end),
			current_mib: ($cur | mib), peak_mib: ($peak | mib), max_mib: ($max | mib),
			past_guest_peak_mib: (($peak | mib) - $g), waiter_peak_mib: ($wt | mib),
			kernel_mib: (($st.kernel // 0) | tostring | mib),
			pagetables_mib: (($st.pagetables // 0) | tostring | mib),
			sec_pagetables_mib: (($st.sec_pagetables // 0) | tostring | mib),
			shmem_mib: (($st.shmem // 0) | tostring | mib),
			anon_mib: (($st.anon // 0) | tostring | mib),
			file_mib: (($st.file // 0) | tostring | mib)}]' <<<"$rows")
		destroy "$id" || true
	done
	write "overhead${only_size:+-$only_size}" "$(jq -n --argjson r "$rows" \
		--arg base "$(awk -F '=' '/^overhead_base_mib/ { gsub(/[ \t]/, "", $2); print $2 }' \
		"$etc/host.toml")" \
		--arg div "$(awk -F '=' '/^overhead_divisor/ { gsub(/[ \t]/, "", $2); print $2 }' \
		"$etc/host.toml")" '{overhead_base_mib: $base, overhead_divisor: $div, sizes: $r}')"
}

mode_clean() {
	local id n=0
	while IFS= read -r id; do
		destroy "$id" && n=$((n + 1))
	done < <(lab_vms)
	say "destroyed $n lab VMs"
}

#### Main

[[ $# -ge 1 ]] || {
	printf '%s\n' "$usage" >&2
	exit 2
}
mode=$1
shift
while [[ $# -gt 0 ]]; do
	case $1 in
	--out) out=${2:?--out needs a folder} && shift ;;
	--version) version=${2:?--version needs a version} && shift ;;
	--size) only_size=${2:?--size needs a size} && shift ;;
	--max) max_vms=${2:?--max needs a count} && shift ;;
	--keep) keep=1 ;;
	--tag) tag=${2:?--tag needs a name} && shift ;;
	--phases) phases=${2:?--phases needs a list} && shift ;;
	*)
		printf '%s\n' "$usage" >&2
		exit 2
		;;
	esac
	shift
done
case $mode in
template-size | touched | density-s | density-c | honest | honest-summary | counters | helper | \
	overhead | clean) ;;
*)
	printf '%s\n' "$usage" >&2
	exit 2
	;;
esac
[[ $max_vms =~ ^[1-9][0-9]*$ ]] || die "--max is a count, not $max_vms"
((EUID == 0)) || die "runs as root on the self host"
[[ -x $hostctl ]] || die "$hostctl is missing"
mkdir -p "$out"
case $mode in
template-size) mode_template_size ;;
touched) mode_touched ;;
density-s) mode_density true density-s ;;
density-c) mode_density false density-c ;;
honest) mode_honest ;;
honest-summary) write "honest-$tag" "$(honest_summary "$tag")" ;;
counters) mode_counters ;;
helper) mode_helper ;;
overhead) mode_overhead ;;
clean) mode_clean ;;
esac
