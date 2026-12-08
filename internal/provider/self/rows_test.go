package self

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/livetest"
	"github.com/bugnet-sh/bugnet-router/internal/reconcile"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// The numbers the rows hold the server to (spec 9.2, STARTING VALUES among them)
const (
	// self1Creates is how many creates SELF1 times of each size
	self1Creates = 20
	// self1DaemonP50 bounds the daemon's create answer less the round trip, measured 0.33 to 0.43 s
	self1DaemonP50 = 500 * time.Millisecond
	// self1ReadyP95 bounds create to a first exec answered
	self1ReadyP95 = 5 * time.Second
	// clockMost is how far a guest's clock may stand from the host's
	clockMost = time.Second
	// execP99 bounds another VM's exec under load in SELF13 and SELF24
	execP99 = time.Second
	// execSamples is how many execs a p99 is read from
	execSamples = 100
	// vmMbit, vmPPS, allMbit and allPPS are a VM's caps and all VMs' caps together (spec 3.7)
	vmMbit  = 100
	vmPPS   = 20_000
	allMbit = 300
	allPPS  = 60_000
	// rateSlack is the share a ten-second reading may pass a cap by, its burst and timing
	rateSlack = 1.05
	// logCap is what a VM's two log files hold together at most (spec 3.9)
	logCap = 256 << 10
	// reclaimWithin is how soon reclaim ends a VM once the host's free memory is under its line
	reclaimWithin = 2 * time.Second
	// wakeMost bounds a call's wake of a paused VM, measured near 55 ms on the spinning disk (R50)
	wakeMost = 100 * time.Millisecond
	// packetWakeMost adds the second between two reads of a paused VM's counters (spec 3.10)
	packetWakeMost = time.Second + wakeMost
	// wakeCycles is how many pauses a call's wake time is read over, its median the result
	wakeCycles = 3
	// timerLate bounds how late a guest timer that fell due in a pause runs
	timerLate = 30 * time.Second
	// rebootEnd bounds how far a reboot's ended_at stands from the reboot
	rebootEnd = 10 * time.Second
	// detectorTick is the detector's period, which each abuse end may wait one of
	detectorTick = 10 * time.Second
	// holdWithin is how soon CPU pressure holds new starts, the hold's 30 s and a poll
	holdWithin = time.Minute
	// vpsAddr is the VPS, the only source the API and the relay take besides dev_sources
	vpsAddr = "62.72.21.74"
	// serverAddr is the server, the one address the API and the relay listen on
	serverAddr = "62.210.129.131"
	// docTarget is a documentation address the host drops, which floods and spoofs aim at
	docTarget = "192.0.2.1"
	// forgedSource is the source SELF18's packets forge, from a range nobody routes
	forgedSource = "198.18.0.77"
	// appPort is where a row's app listens in the guest, behind the gate route
	appPort = 8000
)

// liveRules are the abuse classes of config/dev.toml, which Classify reads ends by
func liveRules(t *testing.T) config.Abuse {
	t.Helper()
	return livetest.Settings(t).Abuse
}

// classOf is the class the router gives a self VM's end while its paid time runs
func classOf(t *testing.T, st provider.Status) reconcile.Verdict {
	t.Helper()
	now := time.Now()
	live := reconcile.Live{State: store.PlacementReady, Deadline: now.Add(time.Hour)}
	return reconcile.Classify(providerName, st, live, now, liveRules(t))
}

// rowCtx bounds a row
func rowCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestSELF1(t *testing.T) {
	r := newRig(t)
	for _, size := range r.p.Sizes() {
		t.Run(size.Name, func(t *testing.T) {
			var daemon, ready []time.Duration
			for range self1Creates {
				ctx, cancel := context.WithTimeout(t.Context(), liveOp)
				rtt, err := timed(func() error { _, err := r.p.read(ctx); return err })
				if err != nil {
					cancel()
					t.Fatalf("read the daemon: %v", err)
				}
				start := time.Now()
				ref, err := r.create(ctx, size.Name, liveLife)
				answered := time.Since(start)
				if err != nil {
					cancel()
					t.Fatalf("create %s: %v", size.Name, err)
				}
				if err := r.p.WaitReady(ctx, ref); err != nil {
					cancel()
					t.Fatalf("wait for %s: %v", ref.ID, err)
				}
				r.sh(ctx, t, ref, "true")
				ready = append(ready, time.Since(start))
				daemon = append(daemon, max(answered-rtt, 0))
				if err := r.p.Destroy(ctx, ref); err != nil {
					cancel()
					t.Fatalf("destroy %s: %v", ref.ID, err)
				}
				cancel()
			}
			p50, p95 := percentile(daemon, 50), percentile(ready, 95)
			t.Logf("%s over %d creates, daemon answer p50 %v (round trip taken out), "+
				"ready p95 %v", size.Name, len(daemon), p50, p95)
			if p50 >= self1DaemonP50 {
				t.Errorf("%s daemon answer p50 %v, want under %v", size.Name, p50, self1DaemonP50)
			}
			if p95 >= self1ReadyP95 {
				t.Errorf("%s ready p95 %v, want under %v", size.Name, p95, self1ReadyP95)
			}
		})
	}
}

// region is a guest's memory in its VMM in KiB, its file mapped in parts the balloon left
type region struct {
	dev, inode, path string
	// maps and size count the mappings of the memory file
	maps, size int64
	// sharedClean and sharedDirty are the memory file's pages another process maps too
	sharedClean, sharedDirty int64
	// privateDirty is every page the VMM alone wrote, the guest's anonymous parts included
	privateDirty int64
}

var mapHead = regexp.MustCompile(`^[0-9a-f]+-[0-9a-f]+$`)

// memPath is where a jail shows its VM's memory file, the template's or its private copy
const memPath = "/mem"

// vmmPID is the record's VMM, failing the row unless that process is a Firecracker
func (h host) vmmPID(ctx context.Context, t *testing.T, rec hostRecord) int {
	t.Helper()
	if rec.PID <= 1 {
		t.Fatalf("the record of %s names no VMM", rec.ID)
	}
	comm := strings.TrimSpace(h.must(ctx, t, fmt.Sprintf("cat /proc/%d/comm", rec.PID)))
	if comm != "firecracker" {
		t.Fatalf("process %d of %s is %q, not its Firecracker", rec.PID, rec.ID, comm)
	}
	return rec.PID
}

// guestRegion sums the VMM's mappings of its memory file and the pages the VMM alone wrote
func (h host) guestRegion(ctx context.Context, t *testing.T, rec hostRecord) region {
	t.Helper()
	pid := h.vmmPID(ctx, t, rec)
	out := h.must(ctx, t, fmt.Sprintf("sudo -n cat /proc/%d/smaps; echo ROLLUP; "+
		"sudo -n cat /proc/%d/smaps_rollup", pid, pid))
	smaps, rollup, ok := strings.Cut(out, "ROLLUP\n")
	if !ok {
		t.Fatalf("the smaps of %s's VMM read %q", rec.ID, out)
	}
	var g region
	mem := false
	for _, line := range strings.Split(smaps, "\n") {
		f := strings.Fields(line)
		if len(f) >= 5 && mapHead.MatchString(f[0]) {
			mem = len(f) == 6 && f[5] == memPath
			if mem {
				if g.maps > 0 && (g.dev != f[3] || g.inode != f[4]) {
					t.Fatalf("%s's VMM maps two files at %s, %s %s and %s %s", rec.ID, memPath,
						g.dev, g.inode, f[3], f[4])
				}
				g.dev, g.inode, g.path = f[3], f[4], f[5]
				g.maps++
			}
			continue
		}
		if !mem || len(f) < 2 {
			continue
		}
		v, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			continue
		}
		switch strings.TrimSuffix(f[0], ":") {
		case "Size":
			g.size += v
		case "Shared_Clean":
			g.sharedClean += v
		case "Shared_Dirty":
			g.sharedDirty += v
		}
	}
	if g.maps == 0 {
		t.Fatalf("%s's VMM maps no %s, its memory file", rec.ID, memPath)
	}
	for _, line := range strings.Split(rollup, "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "Private_Dirty:" {
			g.privateDirty = atoi64(t, f[1])
		}
	}
	return g
}

// touchMiB dirties argv[1] MiB of fresh memory and keeps it
const touchMiB = `import sys, time
n = int(sys.argv[1]) << 20
b = bytearray(n)
b[::4096] = b'\x01' * len(range(0, n, 4096))
open('/run/touched', 'w').write(str(n))
time.sleep(3600)
`

func TestSELF2(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 20*time.Minute)
	cfg := needVMs(ctx, t, r.h, 2)
	const size = "2x2"
	mem := r.size(t, size).Resources.MemoryMiB
	a, b := r.vm(t, size), r.vm(t, size)
	ksm := strings.Fields(r.h.must(ctx, t,
		"cat /sys/kernel/mm/ksm/run /sys/kernel/mm/ksm/pages_sharing"))
	if len(ksm) != 2 || ksm[0] != "0" || ksm[1] != "0" {
		t.Errorf("KSM reads run and pages_sharing %v, want it off with nothing merged", ksm)
	}
	ra, rb := r.record(ctx, t, a), r.record(ctx, t, b)
	ma, mb := r.h.guestRegion(ctx, t, ra), r.h.guestRegion(ctx, t, rb)
	for _, g := range []region{ma, mb} {
		if g.size > int64(mem)<<10 {
			t.Errorf("a VMM maps %d KiB of its memory file, past the guest's %d MiB", g.size,
				mem)
		}
	}
	share := cfg.Admission.ShareTemplate
	t.Logf("share_template %v, %s %+v, %s %+v", share, a.ID, ma, b.ID, mb)
	if !share {
		if ma.sharedClean+ma.sharedDirty+mb.sharedClean+mb.sharedDirty != 0 {
			t.Errorf("with share_template false the two guests share pages, %d and %d KiB",
				ma.sharedClean+ma.sharedDirty, mb.sharedClean+mb.sharedDirty)
		}
		return
	}
	if ma.path == "" || ma.dev != mb.dev || ma.inode != mb.inode {
		t.Fatalf("with share_template true the guests map %q (%s %s) and %q (%s %s), "+
			"want one template file", ma.path, ma.dev, ma.inode, mb.path, mb.dev, mb.inode)
	}
	if ma.sharedDirty+mb.sharedDirty != 0 {
		t.Errorf("the guests share written pages, %d and %d KiB", ma.sharedDirty,
			mb.sharedDirty)
	}
	if ma.sharedClean == 0 || mb.sharedClean == 0 {
		t.Errorf("the guests share no page of their template, %d and %d KiB", ma.sharedClean,
			mb.sharedClean)
	}
	const wrote = 64
	r.bg(ctx, t, a, "python3", "-c", touchMiB, strconv.Itoa(wrote))
	deadline := time.Now().Add(time.Minute)
	var na region
	for {
		na = r.h.guestRegion(ctx, t, ra)
		if na.privateDirty-ma.privateDirty >= (wrote-4)<<10 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s wrote %d MiB and its region's private pages grew %d KiB", a.ID, wrote,
				na.privateDirty-ma.privateDirty)
		}
		pause(ctx, t, 2*time.Second)
	}
	nb := r.h.guestRegion(ctx, t, rb)
	t.Logf("after %s wrote %d MiB, its private pages grew %d KiB and %s's %d KiB", a.ID,
		wrote, na.privateDirty-ma.privateDirty, b.ID, nb.privateDirty-mb.privateDirty)
	if grew := nb.privateDirty - mb.privateDirty; grew > 8<<10 {
		t.Errorf("a page %s wrote shows in %s's region too, it grew %d KiB", a.ID, b.ID, grew)
	}
	if nb.sharedDirty != 0 {
		t.Errorf("%s's region holds %d KiB of shared written pages", b.ID, nb.sharedDirty)
	}
}

// identityRead reads a guest's boot id, machine id and 32 bytes of /dev/urandom
const identityRead = `cat /proc/sys/kernel/random/boot_id /etc/machine-id
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'`

func TestSELF3(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 15*time.Minute)
	needVMs(ctx, t, r.h, 2)
	size := r.smallest(t)
	a, b := r.vm(t, size), r.vm(t, size)
	// each clone's first exec, before anything a router's setup would run
	ia := strings.Fields(r.sh(ctx, t, a, identityRead))
	ib := strings.Fields(r.sh(ctx, t, b, identityRead))
	if len(ia) != 3 || len(ib) != 3 {
		t.Fatalf("identity reads %q and %q, want boot id, machine id and random bytes", ia, ib)
	}
	for i, what := range []string{"boot_id", "machine-id", "/dev/urandom bytes"} {
		t.Logf("%s %s and %s", what, ia[i], ib[i])
		if ia[i] == ib[i] {
			t.Errorf("the two clones read the same %s %s", what, ia[i])
		}
	}
	r.clockInStep(ctx, t, a, clockMost)
	r.clockInStep(ctx, t, b, clockMost)
}

func TestSELF4(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 10*time.Minute)
	const life = 90 * time.Second
	ref, err := r.create(ctx, r.smallest(t), life)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.p.WaitReady(ctx, ref); err != nil {
		t.Fatal(err)
	}
	// the router stops, its poller among it, and the VM is read on the server alone from here
	_ = r.p.Close()
	deadline := time.Now().Add(life + 2*time.Minute)
	var rec hostRecord
	for {
		rec = r.h.record(ctx, t, ref.ID)
		if rec.State == "gone" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still reads %s past its lifetime", ref.ID, rec.State)
		}
		pause(ctx, t, 5*time.Second)
	}
	late := rec.EndedAt.Sub(rec.ExpiresAt)
	t.Logf("%s ended %s %v after its lifetime ran out", ref.ID, rec.EndReason, late)
	if rec.EndReason != "lifetime" {
		t.Errorf("%s ended %q, want lifetime", ref.ID, rec.EndReason)
	}
	if late < -time.Second || late > detectorTick+time.Second {
		t.Errorf("%s ended %v after its expires_at, want within %v", ref.ID, late,
			detectorTick)
	}
	if st := r.inspect(ctx, t, ref); st.State != provider.StateGone ||
		st.KillReason != "lifetime" {
		t.Errorf("the adapter reads %s as %+v, want gone with lifetime", ref.ID, st)
	}
}

// agentPID prints the guest agent's PID, the one process whose command line is the agent's
const agentPID = `for d in /proc/[0-9]*; do
  if [ "$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null)" = "/usr/local/lib/bugnet/bugnet-run agent " ]
  then echo "${d#/proc/}"; fi
done`

// powerOff is the reboot call poweroff -f makes, RB_POWER_OFF, as the image has no poweroff
const powerOff = `python3 -c 'import ctypes, os; os.sync(); ctypes.CDLL(None).reboot(0x4321FEDC)'`

// jobLoop counts a second at a time into /var/tmp/job, as a job's output grows
const jobLoop = `i=0; while [ $i -lt 7200 ]; do i=$((i+1)); echo $i > /var/tmp/job; sleep 1; done`

// counter reads a job's count
func (r *rig) counter(ctx context.Context, t *testing.T, ref provider.Ref) int64 {
	t.Helper()
	return atoi64(t, r.sh(ctx, t, ref, "cat /var/tmp/job"))
}

// restartCore restarts the core and waits for the dev identity to reach it again
func (r *rig) restartCore(ctx context.Context, t *testing.T) {
	t.Helper()
	r.h.must(ctx, t, "sudo -n systemctl restart bugnet-host")
	r.h.coreUp(ctx, t, 3*time.Minute)
	r.h.allow(ctx, t, r.me)
	r.answers(ctx, t, 3*time.Minute)
}

func TestSELF5(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, time.Hour)
	needVMs(ctx, t, r.h, 3)
	quiet(ctx, t, r.h)
	size := r.smallest(t)
	a, b, c := r.vm(t, size), r.vm(t, size), r.vm(t, size)
	for _, ref := range []provider.Ref{a, b} {
		r.bg(ctx, t, ref, "sh", "-c", jobLoop)
	}
	agent := strings.TrimSpace(r.sh(ctx, t, c, agentPID))
	if _, err := strconv.Atoi(agent); err != nil {
		t.Fatalf("%s holds agent processes %q, want one", c.ID, agent)
	}
	// c's agent stops 2 s from now, across the restart, and goes on 100 s later
	r.bg(ctx, t, c, "sh", "-c", `sleep 2; kill -STOP "$1"; sleep 100; kill -CONT "$1"`, "sh",
		agent)
	pause(ctx, t, 3*time.Second)
	counts := map[string]int64{a.ID: r.counter(ctx, t, a), b.ID: r.counter(ctx, t, b)}
	pause(ctx, t, 2*time.Second)
	r.restartCore(ctx, t)
	for _, ref := range []provider.Ref{a, b} {
		r.state(ctx, t, ref, provider.StateRunning, time.Minute)
		// a fresh exec reads the job's output on, as a job's attach does after a restart
		first := r.counter(ctx, t, ref)
		pause(ctx, t, 3*time.Second)
		then := r.counter(ctx, t, ref)
		t.Logf("%s's job counted %d before the restart, %d and %d after", ref.ID,
			counts[ref.ID], first, then)
		if first <= counts[ref.ID] || then <= first {
			t.Errorf("%s's job did not run on across the restart", ref.ID)
		}
	}
	r.state(ctx, t, c, provider.StateDegraded, 90*time.Second)
	owned, err := r.p.ListOwned(ctx, r.labels())
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []provider.Ref{a, b, c} {
		if !slices.ContainsFunc(owned, func(s provider.Summary) bool {
			return s.Ref.ID == ref.ID
		}) {
			t.Errorf("%s is missing from the listing after the restart", ref.ID)
		}
	}
	// c's agent goes on, so the adopted VM was kept and serves again
	r.state(ctx, t, c, provider.StateRunning, 3*time.Minute)
	t.Run("PowerOffAfterRestart", func(t *testing.T) {
		_, _, _ = r.exec(ctx, a, "sh", "-c", powerOff)
		st := r.endsWith(ctx, t, a, "guest_exit", time.Minute)
		if st.KillReason == "daemon_lost" {
			t.Errorf("%s ended daemon_lost", a.ID)
		}
	})
	t.Run("ShipDuringCreates", func(t *testing.T) { r.shipDuringCreates(ctx, t, size) })
}

// shipDuringCreates runs BUGNET_SELF_SHIP while it creates and destroys VMs, failing on any create
func (r *rig) shipDuringCreates(ctx context.Context, t *testing.T, size string) {
	t.Helper()
	line := os.Getenv(shipEnv)
	if line == "" {
		t.Fatalf("%s holds no ship-host.sh command line, which SELF5 runs during a create loop",
			shipEnv)
	}
	var out syncBuffer
	ship := exec.CommandContext(ctx, "bash", "-c", line)
	ship.Stdout, ship.Stderr = &out, &out
	if err := ship.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- ship.Wait() }()
	n, held, unmade := 0, 0, 0
	sz := r.size(t, size)
	var shipErr error
loop:
	for {
		select {
		case shipErr = <-done:
			break loop
		default:
		}
		// a create goes only where a fresh reading admits it, as the router's quote does
		if _, err := r.p.read(ctx); err != nil || !r.p.Admits(sz, 10*time.Minute) {
			held++
			pause(ctx, t, time.Second)
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, liveOp)
		ref, err := r.create(cctx, size, 10*time.Minute)
		if e, ok := provider.AsError(err); ok && e.Unmade {
			// the daemon made nothing, so the router places the start elsewhere unpaid
			cancel()
			unmade++
			continue
		}
		n++
		if err == nil {
			err = r.p.WaitReady(cctx, ref)
		}
		cancel()
		if err != nil {
			t.Errorf("create %d during the ship: %v", n, err)
			continue
		}
		r.destroyed(ctx, t, ref, 3*time.Minute)
	}
	tail := out.String()
	if len(tail) > 4096 {
		tail = tail[len(tail)-4096:]
	}
	if shipErr != nil {
		t.Fatalf("the ship failed: %v\n%s", shipErr, tail)
	}
	// a ship may load the host table again, which drops dev_sources
	r.h.coreUp(ctx, t, 3*time.Minute)
	r.h.allow(ctx, t, r.me)
	r.answers(ctx, t, 3*time.Minute)
	t.Logf("%d creates ran during the ship, %d waits on a reading that admitted none and %d "+
		"answers that made nothing", n, held, unmade)
	if n == 0 {
		t.Error("no create ran during the ship")
	}
}

// destroyed destroys a VM, again while the daemon restarts, as the router's reconciler does
func (r *rig) destroyed(ctx context.Context, t *testing.T, ref provider.Ref, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		cctx, cancel := context.WithTimeout(ctx, liveOp)
		err := r.p.Destroy(cctx, ref)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("destroy %s: %v", ref.ID, err)
			return
		}
		pause(ctx, t, 2*time.Second)
	}
}

// vsockFlood connects to host ports nobody serves until argv[1] seconds pass
const vsockFlood = `import socket, sys, time
end = time.time() + float(sys.argv[1])
n = 0
while time.time() < end:
    s = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
    s.settimeout(0.2)
    try:
        s.connect((2, 9999))
    except OSError:
        pass
    s.close()
    n += 1
open('/var/tmp/vsock-tries', 'w').write(str(n))
`

// logBytes is what a VM's two log files hold together
func (h host) logBytes(ctx context.Context, t *testing.T, id string) int64 {
	t.Helper()
	if !vmIDRE.MatchString(id) {
		t.Fatalf("%q is not a VM id", id)
	}
	return atoi64(t, h.must(ctx, t, "sudo -n sh -c 'cat "+logsDir+"/"+id+" "+logsDir+"/"+id+
		".metrics 2>/dev/null | wc -c'"))
}

func TestSELF6(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 30*time.Minute)
	size := r.smallest(t)
	t.Run("KillVMM", func(t *testing.T) {
		ref := r.vm(t, size)
		pid := r.h.vmmPID(ctx, t, r.record(ctx, t, ref))
		r.h.must(ctx, t, fmt.Sprintf("sudo -n kill -9 %d", pid))
		st := r.endsWith(ctx, t, ref, "vmm_crash", time.Minute)
		if v := classOf(t, st); v.Class != reconcile.ClassProviderFailed {
			t.Errorf("vmm_crash classes as %q, want provider_failed", v.Class)
		}
	})
	for _, c := range []struct{ name, script string }{
		{"PowerOff", powerOff},
		{"SysrqCrash", "echo 1 > /proc/sys/kernel/sysrq; echo c > /proc/sysrq-trigger"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ref := r.vm(t, size)
			_, _, _ = r.exec(ctx, ref, "sh", "-c", c.script)
			st := r.endsWith(ctx, t, ref, "guest_exit", 2*time.Minute)
			if v := classOf(t, st); v.Class != reconcile.ClassSandboxExited {
				t.Errorf("guest_exit classes as %q, want sandbox_exited", v.Class)
			}
		})
	}
	t.Run("LogFloodAndPageCache", func(t *testing.T) {
		ref := r.vm(t, size)
		mem := r.size(t, size).Resources.MemoryMiB
		before := r.h.logBytes(ctx, t, ref.ID)
		const floodSecs = 90
		start := time.Now()
		r.bg(ctx, t, ref, "python3", "-c", vsockFlood, strconv.Itoa(floodSecs))
		// twice the guest's memory through its page cache, written and read back
		r.sh(ctx, t, ref, `dd if=/dev/zero of=/var/tmp/cache bs=1M count="$1" conv=fsync `+
			`2>/dev/null && cat /var/tmp/cache > /dev/null && rm -f /var/tmp/cache`,
			strconv.Itoa(2*mem))
		pause(ctx, t, max(time.Until(start.Add(floodSecs*time.Second+5*time.Second)), 0))
		tries := r.sh(ctx, t, ref, "cat /var/tmp/vsock-tries")
		after := r.h.logBytes(ctx, t, ref.ID)
		rec := r.record(ctx, t, ref)
		t.Logf("%d vsock connects, the VM's logs went from %d to %d bytes, it reads %s",
			atoi64(t, tries), before, after, rec.State)
		if rec.State == "gone" {
			t.Fatalf("%s ended %s under the flood and the page cache", ref.ID, rec.EndReason)
		}
		if after > logCap {
			t.Errorf("%s's log files hold %d bytes, past the cap of %d", ref.ID, after, logCap)
		}
		if after <= before {
			t.Errorf("%s's VMM logged nothing during the flood, so the cap was not tried", ref.ID)
		}
	})
}

// self7Settle is how long SELF7 waits for admission to open again, as a CPU hold passes
const self7Settle = 2 * time.Minute

// self7Refusals is how many capacity answers in a row end SELF7's fill of a size
const self7Refusals = 3

// admitsWithin waits up to within for a fresh reading that admits a start of size
func (r *rig) admitsWithin(ctx context.Context, t *testing.T, size provider.Size,
	life, within time.Duration,
) bool {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		r.fresh(ctx, t)
		if r.p.Admits(size, life) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		pause(ctx, t, 5*time.Second)
	}
}

func TestSELF7(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 4*time.Hour)
	quiet(ctx, t, r.h)
	cfg := r.h.config(ctx, t)
	for _, size := range r.p.Sizes() {
		t.Run(size.Name, func(t *testing.T) {
			var refs []provider.Ref
			defer func() {
				dctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
				defer cancel()
				for _, ref := range refs {
					if err := r.p.Destroy(dctx, ref); err != nil {
						t.Errorf("destroy %s: %v", ref.ID, err)
					}
				}
			}()
			refused := 0
			for refused < self7Refusals && r.admitsWithin(ctx, t, size, liveLife, self7Settle) {
				if len(refs) >= cfg.devCap() {
					t.Fatalf("%d %s VMs reach the dev-client cap before the start line, raise "+
						"its max_vms in host.toml", len(refs), size.Name)
				}
				cctx, cancel := context.WithTimeout(ctx, liveOp)
				ref, err := r.create(cctx, size.Name, liveLife)
				if err == nil {
					err = r.p.WaitReady(cctx, ref)
				}
				cancel()
				if code(err) == provider.CodeCapacity {
					// the start line or a CPU hold came between the reading and the create
					refused++
					continue
				}
				if err != nil {
					t.Fatalf("create %d of %s: %v", len(refs)+1, size.Name, err)
				}
				refused = 0
				refs = append(refs, ref)
			}
			last := r.fresh(ctx, t)
			t.Logf("%s admits no start after %d VMs, %d of %d MiB used, %d MiB available, "+
				"CPU some %.1f%%", size.Name, len(refs), last.GetUsedMib(), last.GetBudgetMib(),
				last.GetMemAvailableMib(), last.GetCpuSomeAvg10())
			// the next quote reads self unavailable, and a create sent anyway makes nothing
			forced, err := r.create(ctx, size.Name, liveLife)
			if err == nil {
				refs = append(refs, forced)
			}
			e, ok := provider.AsError(err)
			if !ok || e.Code != provider.CodeCapacity || !e.Unmade {
				t.Errorf("a create past the start line gave %v, want capacity and unmade", err)
			}
			total := r.h.memoryOf(ctx, t, refs)
			h := r.fresh(ctx, t)
			mean := int64(0)
			if len(refs) > 0 {
				mean = total / int64(len(refs)) >> 20
			}
			t.Logf("capacity of %s: %d idle VMs, %d MiB each on average, %d MiB in all, "+
				"the host using %d of %d MiB with %d MiB available", size.Name, len(refs), mean,
				total>>20, h.GetUsedMib(), h.GetBudgetMib(), h.GetMemAvailableMib())
		})
	}
}

// memoryOf sums the memory.current of the VMs' cgroups, read in one SSH call
func (h host) memoryOf(ctx context.Context, t *testing.T, refs []provider.Ref) int64 {
	t.Helper()
	byID := map[string]hostRecord{}
	for _, rec := range h.records(ctx, t) {
		byID[rec.ID] = rec
	}
	var files []string
	for _, ref := range refs {
		rec, ok := byID[ref.ID]
		if !ok {
			t.Fatalf("the server keeps no record of %s", ref.ID)
		}
		files = append(files, cgroupFile(t, rec, "memory.current"))
	}
	if len(files) == 0 {
		return 0
	}
	var total int64
	out := h.must(ctx, t, "cat "+strings.Join(files, " "))
	for _, l := range strings.Fields(out) {
		total += atoi64(t, l)
	}
	return total
}

// probe connects to each host and port and prints it with open or closed
const probe = `import socket, sys
for t in sys.argv[1:]:
    host, port = t.rsplit(':', 1)
    host = host.strip('[]')
    fam = socket.AF_INET6 if ':' in host else socket.AF_INET
    s = socket.socket(fam, socket.SOCK_STREAM)
    s.settimeout(3)
    try:
        s.connect((host, int(port)))
        print(t, 'open')
    except Exception as e:
        print(t, 'closed', type(e).__name__)
    finally:
        s.close()
`

// probeAll runs probe and returns each target's open or closed
func (r *rig) probeAll(ctx context.Context, t *testing.T, ref provider.Ref,
	targets ...string,
) map[string]bool {
	t.Helper()
	got := map[string]bool{}
	for _, l := range strings.Split(strings.TrimSpace(r.py(ctx, t, ref, probe, targets...)), "\n") {
		f := strings.Fields(l)
		if len(f) >= 2 {
			got[f[0]] = f[1] == "open"
		}
	}
	for _, target := range targets {
		if _, ok := got[target]; !ok {
			t.Fatalf("the probe printed nothing for %s", target)
		}
	}
	return got
}

// linkLocal pings all nodes over IPv6 on each link and prints every answer not from the guest
const linkLocal = `import socket, struct, time
try:
    own = set()
    for line in open('/proc/net/if_inet6'):
        own.add(socket.inet_ntop(socket.AF_INET6, bytes.fromhex(line.split()[0])))
    s = socket.socket(socket.AF_INET6, socket.SOCK_RAW, socket.IPPROTO_ICMPV6)
except OSError as e:
    print('none', 'no-ipv6', e.errno)
    raise SystemExit(0)
s.settimeout(0.5)
for i, name in socket.if_nameindex():
    if name == 'lo':
        continue
    for seq in range(3):
        try:
            echo = struct.pack('!BBHHH', 128, 0, 0, 0x4242, seq) + b'bugnet'
            s.sendto(echo, ('ff02::1', 0, 0, i))
        except OSError:
            pass
seen = set()
end = time.time() + 3
while time.time() < end:
    try:
        data, addr = s.recvfrom(1500)
    except socket.timeout:
        continue
    if data and data[0] == 129 and addr[0].split('%')[0] not in own:
        seen.add(addr[0])
print(' '.join(sorted(seen)) or 'none')
`

func TestSELF8(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 15*time.Minute)
	ref := r.vm(t, r.smallest(t))
	hN, _ := slotAddrs(r.record(ctx, t, ref).Slot)
	// whatever the guest's own rules held, root flushes them
	r.sh(ctx, t, ref, "nft flush ruleset 2>/dev/null; iptables -F 2>/dev/null; true")
	const mail = "gmail-smtp-in.l.google.com:25"
	closed := []string{mail, "10.0.0.1:80", "169.254.169.254:80", serverAddr + ":22",
		serverAddr + ":443", serverAddr + ":7443", hN.String() + ":443", hN.String() + ":7443"}
	for target, open := range r.probeAll(ctx, t, ref, closed...) {
		if open {
			t.Errorf("the guest reaches %s", target)
		}
	}
	// a mail server takes port 25, so only the host's reset turns the connect away at once
	if got := r.py(ctx, t, ref, probe, mail); !strings.Contains(got, "ConnectionRefusedError") {
		t.Errorf("port 25 is not reset by the host, the probe reads %q", strings.TrimSpace(got))
	}
	if got := strings.TrimSpace(r.py(ctx, t, ref, linkLocal)); !strings.HasPrefix(got, "none") {
		t.Errorf("the guest reaches %s over IPv6 link-local", got)
	}
	if code := strings.TrimSpace(r.sh(ctx, t, ref,
		"curl -sS -o /dev/null -w '%{http_code}' --max-time 30 https://pypi.org/")); code != "200" {
		t.Errorf("https://pypi.org answers the guest %s, want 200", code)
	}
	if open := r.probeAll(ctx, t, ref, "egress.bugnet.sh:443"); !open["egress.bugnet.sh:443"] {
		t.Error("the guest does not reach egress.bugnet.sh:443")
	}
}

// app serves / and, for the relay rows, /sse and a one-message WebSocket echo at /ws
const app = `import base64, hashlib, http.server, socketserver, struct, sys, time
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *a):
        pass
    def do_GET(self):
        if self.path == '/sse':
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Cache-Control', 'no-cache')
            self.send_header('Connection', 'close')
            self.end_headers()
            for i in range(3):
                self.wfile.write(b'data: tick %d\n\n' % i)
                self.wfile.flush()
                time.sleep(1)
            self.close_connection = True
            return
        if self.path == '/ws':
            key = self.headers.get('Sec-WebSocket-Key', '')
            magic = key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
            acc = base64.b64encode(hashlib.sha1(magic.encode()).digest()).decode()
            self.send_response(101)
            self.send_header('Upgrade', 'websocket')
            self.send_header('Connection', 'Upgrade')
            self.send_header('Sec-WebSocket-Accept', acc)
            self.end_headers()
            self.wfile.flush()
            r = self.rfile
            b1, b2 = r.read(2)
            n = b2 & 127
            if n == 126:
                n = struct.unpack('!H', r.read(2))[0]
            elif n == 127:
                n = struct.unpack('!Q', r.read(8))[0]
            mask = r.read(4) if b2 & 128 else b'\0\0\0\0'
            data = bytes(c ^ mask[i % 4] for i, c in enumerate(r.read(n)))
            self.wfile.write(bytes([0x81, len(data)]) + data)
            self.wfile.flush()
            time.sleep(1)
            self.close_connection = True
            return
        body = b'hello from self\n'
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
class S(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
S(('0.0.0.0', int(sys.argv[1])), H).serve_forever()
`

// gateFiles writes the gate's key and config as the router's setup does, $1 the key, $2 the port
const gateFiles = `umask 077 && mkdir -p /etc/bugnet && ` +
	`printf '%s\n' "$1" > /etc/bugnet/gate.key && ` +
	`printf '{"listen":":%s","key_file":"/etc/bugnet/gate.key","deny":[]}\n' "$2" ` +
	`> /etc/bugnet/gate.json && chmod 644 /etc/bugnet/gate.json`

// gateBinary is the runner the image bakes, whose gate subcommand serves previews in the guest
const gateBinary = "/usr/local/lib/bugnet/bugnet-run"

// serve starts the app and the gate in the VM and opens its route, with the edge's gate headers
func (r *rig) serve(ctx context.Context, t *testing.T, ref provider.Ref) (provider.Ref,
	provider.GateRoute,
) {
	t.Helper()
	key := base64.RawURLEncoding.EncodeToString(randomBytes(t, 32))
	gatePort := strconv.Itoa(provider.DefaultGatePort)
	r.sh(ctx, t, ref, gateFiles, key, gatePort)
	r.bg(ctx, t, ref, gateBinary, "gate", "--config", "/etc/bugnet/gate.json")
	r.bg(ctx, t, ref, "python3", "-c", app, strconv.Itoa(appPort))
	deadline := time.Now().Add(30 * time.Second)
	for _, local := range []string{fmt.Sprintf("127.0.0.1:%d", appPort), "127.0.0.1:" + gatePort} {
		for !r.probeAll(ctx, t, ref, local)[local] {
			if time.Now().After(deadline) {
				t.Fatalf("nothing in %s listens on %s", ref.ID, local)
			}
			pause(ctx, t, time.Second)
		}
	}
	meta, err := r.p.PrepareGate(ctx, ref, appPort)
	if err != nil {
		t.Fatalf("open the gate of %s: %v", ref.ID, err)
	}
	ref.Meta = meta
	route, err := r.p.GateRoute(ref, appPort)
	if err != nil {
		t.Fatal(err)
	}
	// the edge adds the gate's key and the app's port to every preview request
	route.Header = maps.Clone(route.Header)
	route.Header["Bugnet-Gate"], route.Header["Bugnet-Port"] = key, strconv.Itoa(appPort)
	return ref, route
}

// get sends one GET through the relay with the route's headers
func get(ctx context.Context, c *http.Client, route provider.GateRoute, path string,
	header map[string]string,
) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, route.BaseURL+path, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range route.Header {
		req.Header.Set(k, v)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	return c.Do(req)
}

func TestSELF9(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 15*time.Minute)
	needVMs(ctx, t, r.h, 2)
	size := r.smallest(t)
	a, b := r.vm(t, size), r.vm(t, size)
	b, _ = r.serve(ctx, t, b)
	hB, gB := slotAddrs(r.record(ctx, t, b).Slot)
	targets := []string{gB.String() + ":29417", gB.String() + fmt.Sprintf(":%d", appPort),
		gB.String() + ":22", hB.String() + ":443", hB.String() + ":7443", hB.String() + ":22"}
	for target, open := range r.probeAll(ctx, t, a, targets...) {
		if open {
			t.Errorf("%s reaches %s of %s's slot", a.ID, target, b.ID)
		}
	}
}

func TestSELF10(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 15*time.Minute)
	ref, route := r.serve(ctx, t, r.vm(t, r.smallest(t)))
	t.Run("SourceOtherThanTheVPS", func(t *testing.T) {
		rules := r.h.must(ctx, t, "sudo -n nft list chain inet bugnet_host input")
		for _, l := range strings.Split(rules, "\n") {
			if !strings.Contains(l, "443") || !strings.Contains(l, "accept") {
				continue
			}
			if !strings.Contains(l, "ip saddr "+vpsAddr) &&
				!strings.Contains(l, "ip saddr @dev_sources") {
				t.Errorf("the host's input takes the relay's port from another source: %s",
					strings.TrimSpace(l))
			}
		}
		target := serverAddr + ":443"
		if r.probeAll(ctx, t, ref, target)[target] {
			t.Error("a guest reaches the relay")
		}
	})
	c := noRedirectClient()
	t.Run("WrongToken", func(t *testing.T) {
		wrong := base64.RawURLEncoding.EncodeToString(randomBytes(t, tokenBytes))
		resp, err := get(ctx, c, route, "/", map[string]string{headerToken: wrong})
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("a wrong token gets %d, want 403", resp.StatusCode)
		}
		if v := resp.Header.Values("Bugnet-Gate-Response"); len(v) > 0 {
			t.Errorf("the relay's refusal carries Bugnet-Gate-Response %q", v)
		}
	})
	t.Run("Preview", func(t *testing.T) {
		resp, err := get(ctx, c, route, "/", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "hello from self\n" {
			t.Errorf("the preview gives %d %q", resp.StatusCode, body)
		}
	})
	t.Run("SSE", func(t *testing.T) {
		start := time.Now()
		resp, err := get(ctx, c, route, "/sse", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var at []time.Duration
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "data: tick") {
				at = append(at, time.Since(start))
			}
		}
		t.Logf("events arrived at %v", at)
		if len(at) != 3 {
			t.Fatalf("%d events arrived, want 3", len(at))
		}
		// the app sends one a second, so a relay that held them back shows them together
		if at[2]-at[0] < 1500*time.Millisecond {
			t.Errorf("the events came %v apart, so the relay held them back", at[2]-at[0])
		}
	})
	t.Run("WebSocket", func(t *testing.T) {
		header := http.Header{}
		for k, v := range route.Header {
			header.Set(k, v)
		}
		url := "wss" + strings.TrimPrefix(route.BaseURL, "https") + "/ws"
		conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{
			HTTPClient: c, HTTPHeader: header,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.CloseNow() }()
		const msg = "bugnet relay echo"
		if err := conn.Write(ctx, websocket.MessageText, []byte(msg)); err != nil {
			t.Fatal(err)
		}
		_, got, err := conn.Read(ctx)
		if err != nil || string(got) != msg {
			t.Errorf("the echo reads %q, %v, want %q", got, err, msg)
		}
	})
}

func TestSELF11(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 30*time.Minute)
	needVMs(ctx, t, r.h, 2)
	cfg := r.h.config(ctx, t)
	a, b := r.vm(t, "canary"), r.vm(t, r.smallest(t))
	ra := r.record(ctx, t, a)
	ioMax := strings.TrimSpace(r.h.must(ctx, t, "cat "+cgroupFile(t, ra, "io.max")))
	for _, want := range []string{
		"rbps=" + strconv.FormatInt(cfg.IO.ReadBps, 10),
		"wbps=" + strconv.FormatInt(cfg.IO.WriteBps, 10),
		"riops=" + strconv.FormatInt(cfg.IO.ReadIOPS, 10),
		"wiops=" + strconv.FormatInt(cfg.IO.WriteIOPS, 10),
	} {
		if !strings.Contains(ioMax, want) {
			t.Errorf("%s's io.max reads %q, without %s", a.ID, ioMax, want)
		}
	}
	// the device io.max names, whose line alone io.stat counts, as a thin volume repeats its bytes
	fields := strings.Fields(ioMax)
	if len(fields) == 0 || !regexp.MustCompile(`^\d+:\d+$`).MatchString(fields[0]) {
		t.Fatalf("io.max names no device, %q", ioMax)
	}
	dev := fields[0]
	// dd's message goes to /run, a tmpfs, as the full disk takes no new block for it
	r.bg(ctx, t, a, "sh", "-c", "dd if=/dev/zero of=/var/tmp/fill bs=1M 2>/run/fill.err; "+
		"echo filled >> /run/fill.err")
	pause(ctx, t, 10*time.Second)
	stat := cgroupFile(t, ra, "io.stat")
	sum := `awk -v dev=` + dev + ` '$1 == dev { for (i = 2; i <= NF; i++) ` +
		`if ($i ~ /^wbytes=/) { split($i, x, "="); s += x[2] } } END { print s + 0 }' ` + stat
	f := strings.Fields(r.h.must(ctx, t, "a=$("+sum+"); s=$(date +%s%N); sleep 10; b=$("+sum+
		"); e=$(date +%s%N); echo $a $s $b $e"))
	if len(f) != 4 {
		t.Fatalf("io.stat reads %q", f)
	}
	rate := float64(atoi64(t, f[2])-atoi64(t, f[0])) / (float64(atoi64(t, f[3])-
		atoi64(t, f[1])) / 1e9)
	t.Logf("%s writes %.1f MB/s while it fills its disk", a.ID, rate/1e6)
	if rate > float64(cfg.IO.WriteBps)*rateSlack {
		t.Errorf("%s writes %.1f MB/s, past io.max's %d MB/s", a.ID, rate/1e6,
			cfg.IO.WriteBps/1_000_000)
	}
	deadline := time.Now().Add(15 * time.Minute)
	var log string
	for {
		log = r.sh(ctx, t, a, "cat /run/fill.err 2>/dev/null; true")
		if strings.Contains(log, "filled") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s's disk did not fill within 15 minutes", a.ID)
		}
		pause(ctx, t, 10*time.Second)
	}
	if !strings.Contains(log, "No space left on device") {
		t.Errorf("dd in a full guest says %q, want ENOSPC", log)
	}
	t.Run("OpenWriterNoSpace", func(t *testing.T) {
		data := randomBytes(t, 1<<20)
		sum := sha256.Sum256(data)
		w, err := r.p.OpenWriter(ctx, a, guestHome+"/after-full",
			provider.WriteSpec{Size: int64(len(data)), Mode: 0o644, SHA256: sum[:]})
		if err == nil {
			if _, err = w.Write(data); err == nil {
				_, err = w.Commit(ctx, sum[:])
			}
			_ = w.Abort()
		}
		if code(err) != provider.CodeNoSpace {
			t.Errorf("a write to a full guest gave %v, want no_space", err)
		}
	})
	t.Run("OtherVMUnaffected", func(t *testing.T) {
		data := randomBytes(t, 1<<20)
		name := guestHome + "/still-room"
		if err := r.p.WriteFile(ctx, b, name, data, 0o644); err != nil {
			t.Fatal(err)
		}
		want := sha256.Sum256(data)
		if got := livetest.SHA256(ctx, t, r.p, b, name); got != fmt.Sprintf("%x", want) {
			t.Errorf("%s reads back %s, want %x", b.ID, got, want)
		}
	})
}

// liveRecords are the records not gone, every deployment's
func (h host) liveRecords(ctx context.Context, t *testing.T) []hostRecord {
	t.Helper()
	var live []hostRecord
	for _, rec := range h.records(ctx, t) {
		if rec.State != "gone" {
			live = append(live, rec)
		}
	}
	return live
}

// templatesBack waits for every size's template of the image version to read ready
func (r *rig) templatesBack(ctx context.Context, t *testing.T, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		h, err := r.p.read(ctx)
		ready := err == nil && len(h.GetSizes()) > 0
		var missing []string
		if err == nil {
			for _, s := range h.GetSizes() {
				if !s.GetTemplateReady() {
					ready = false
					missing = append(missing, s.GetName())
				}
			}
		}
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("templates not ready %v after %v, %v", missing, within, err)
		}
		pause(ctx, t, 10*time.Second)
	}
}

// firstCreate waits for admission to open and then creates, readies and runs a VM
func (r *rig) firstCreate(ctx context.Context, t *testing.T, within time.Duration) {
	t.Helper()
	size := r.size(t, r.smallest(t))
	deadline := time.Now().Add(within)
	for {
		r.fresh(ctx, t)
		if r.p.Admits(size, time.Hour) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("admission does not open within %v", within)
		}
		pause(ctx, t, 5*time.Second)
	}
	ref := r.vm(t, size.Name)
	if got := r.sh(ctx, t, ref, "echo up"); got != "up\n" {
		t.Errorf("the first VM answers %q", got)
	}
}

// reboots reboots the server, waits for it, and checks each VM live before reads host_reboot
func (r *rig) reboots(ctx context.Context, t *testing.T, reboot func() time.Time) {
	t.Helper()
	live := r.h.liveRecords(ctx, t)
	was, err := r.h.bootID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	at := reboot()
	r.h.back(ctx, t, was, 20*time.Minute)
	r.h.allow(ctx, t, r.me)
	r.answers(ctx, t, 5*time.Minute)
	for _, before := range live {
		rec := r.h.record(ctx, t, before.ID)
		off := rec.EndedAt.Sub(at)
		t.Logf("%s (%s) reads %s %s, ended %v from the reboot", rec.ID, rec.Deployment,
			rec.State, rec.EndReason, off)
		if rec.State != "gone" || rec.EndReason != "host_reboot" {
			t.Errorf("%s reads %s %q after the reboot, want gone with host_reboot", rec.ID,
				rec.State, rec.EndReason)
		}
		if off.Abs() > rebootEnd+time.Second {
			t.Errorf("%s's ended_at stands %v from the reboot, more than %v", rec.ID, off,
				rebootEnd)
		}
	}
	r.templatesBack(ctx, t, 20*time.Minute)
	r.firstCreate(ctx, t, 20*time.Minute)
}

func TestSELF12(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, time.Hour)
	needVMs(ctx, t, r.h, 2)
	quiet(ctx, t, r.h)
	size := r.smallest(t)
	a, b := r.vm(t, size), r.vm(t, size)
	r.reboots(ctx, t, func() time.Time { return r.h.reboot(ctx, t) })
	for _, ref := range []provider.Ref{a, b} {
		st := r.inspect(ctx, t, ref)
		if st.State != provider.StateGone || st.KillReason != "host_reboot" {
			t.Errorf("the adapter reads %s as %+v, want gone with host_reboot", ref.ID, st)
		}
	}
}

// busyCPU keeps every vCPU of the guest busy for argv[1] seconds
const busyCPU = `n=$(nproc); i=0; while [ $i -lt $n ]; do i=$((i+1)); ` +
	`timeout "$1" sh -c 'while :; do :; done' & done; wait`

// busyDisk rewrites a file on the guest's disk for argv[1] seconds
const busyDisk = `timeout "$1" sh -c 'while :; do dd if=/dev/zero of=/var/tmp/busy bs=1M ` +
	`count=256 oflag=direct 2>/dev/null; done'`

// execTimes times n execs of true in the VM
func (r *rig) execTimes(ctx context.Context, t *testing.T, ref provider.Ref,
	n int,
) []time.Duration {
	t.Helper()
	ds := make([]time.Duration, 0, n)
	for range n {
		d, err := timed(func() error {
			_, code, err := r.exec(ctx, ref, "true")
			if err == nil && code != 0 {
				err = fmt.Errorf("exit %d", code)
			}
			return err
		})
		if err != nil {
			t.Fatalf("exec in %s: %v", ref.ID, err)
		}
		ds = append(ds, d)
	}
	return ds
}

func TestSELF13(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 20*time.Minute)
	needVMs(ctx, t, r.h, 2)
	quiet(ctx, t, r.h)
	busy, other := r.vm(t, "4x8"), r.vm(t, r.smallest(t))
	r.bg(ctx, t, busy, "sh", "-c", busyCPU, "sh", "300")
	r.bg(ctx, t, busy, "sh", "-c", busyDisk, "sh", "300")
	pause(ctx, t, 15*time.Second)
	p99 := percentile(r.execTimes(ctx, t, other, execSamples), 99)
	t.Logf("%s's exec p99 is %v while %s is busy", other.ID, p99, busy.ID)
	if p99 >= execP99 {
		t.Errorf("exec p99 %v under a busy neighbour, want under %v", p99, execP99)
	}
}

func TestSELF14(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 15*time.Minute)
	ref := r.vm(t, r.smallest(t))
	for _, c := range []struct{ name, script string }{
		{"node", "node --version"},
		// the image has no numpy, so uv fetches it from PyPI as a user's project would
		{"numpy", "uv run --no-project --with numpy python3 -c " +
			"'import numpy; print(numpy.__version__)'"},
		{"gcc", "printf 'int main(void) { return 0; }\n' > /var/tmp/t.c && " +
			"gcc -o /var/tmp/t /var/tmp/t.c && /var/tmp/t && gcc --version | head -n 1"},
		{"git", "git --version"},
		{"uv", "uv --version"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Logf("%s", strings.TrimSpace(r.sh(ctx, t, ref, c.script)))
		})
	}
	t.Run("NoAVX2", func(t *testing.T) {
		if n := strings.TrimSpace(r.sh(ctx, t, ref,
			"grep -c avx2 /proc/cpuinfo; true")); n != "0" {
			t.Errorf("/proc/cpuinfo names avx2 on %s CPUs, the documentation says none", n)
		}
	})
}

// abuseEnd checks an abuse end's class against [abuse] self_abuse
func abuseEnd(t *testing.T, st provider.Status) {
	t.Helper()
	want := reconcile.Class(liveRules(t).SelfAbuse)
	if v := classOf(t, st); v.Class != want {
		t.Errorf("%s classes as %q, want self_abuse's %q", st.KillReason, v.Class, want)
	}
}

// scan sends SYNs to 400 documentation addresses the host drops, under the slot's 50 a second
const scan = `import ipaddress, socket, time
targets = [str(a) for net in ('203.0.113.0/24', '198.51.100.0/24')
           for a in ipaddress.ip_network(net).hosts()][:400]
socks = []
for a in targets:
    s = socket.socket()
    s.setblocking(False)
    try:
        s.connect_ex((a, 80))
    except OSError:
        pass
    socks.append(s)
    time.sleep(1 / 40)
time.sleep(2)
print(len(socks))
`

// endedLocal is when the VM ended on this machine's clock, the daemon's offset taken out
func (r *rig) endedLocal(ctx context.Context, t *testing.T, st provider.Status) time.Time {
	t.Helper()
	off, _ := r.hostOffset(ctx, t)
	return st.Since.Add(-off)
}

func TestSELF15(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 10*time.Minute)
	ref := r.vm(t, r.smallest(t))
	_, _, _ = r.exec(ctx, ref, "python3", "-c", scan)
	scanned := time.Now()
	st := r.endsWith(ctx, t, ref, "abuse_scan", 2*time.Minute)
	took := r.endedLocal(ctx, t, st).Sub(scanned)
	t.Logf("%s ended abuse_scan %v after its scan ended", ref.ID, took)
	if took > detectorTick+2*time.Second {
		t.Errorf("the scan's VM ended %v after its scan, want within %v", took, detectorTick)
	}
	abuseEnd(t, st)
}

// flood sends UDP of argv[1] bytes to argv[2] port 9 for argv[3] seconds, as fast as it can
const flood = `import socket, sys, time
size, dst, secs = int(sys.argv[1]), sys.argv[2], float(sys.argv[3])
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
b = b'x' * size
end = time.time() + secs
while time.time() < end:
    for _ in range(64):
        try:
            s.sendto(b, (dst, 9))
        except OSError:
            pass
`

// counters is one reading of the slots' interfaces, eno1 and the host-wide cap's drops
type counters struct {
	at                     time.Time
	rxBytes, rxPkts        map[int]int64
	txBytes, txPkts        int64
	dropBytes, dropPackets int64
}

// readCounters reads the host side of each slot, eno1's sends and vm_out's limit drops
func (h host) readCounters(ctx context.Context, t *testing.T, slots []int) counters {
	t.Helper()
	var sb strings.Builder
	sb.WriteString("date +%s%N; ")
	for _, n := range slots {
		fmt.Fprintf(&sb, "echo vh%d $(cat /sys/class/net/vh%d/statistics/rx_bytes) "+
			"$(cat /sys/class/net/vh%d/statistics/rx_packets); ", n, n, n)
	}
	sb.WriteString("echo eno1 $(cat /sys/class/net/eno1/statistics/tx_bytes) " +
		"$(cat /sys/class/net/eno1/statistics/tx_packets); " +
		"sudo -n nft -j list chain inet bugnet_host vm_out")
	lines := strings.Split(strings.TrimSpace(h.must(ctx, t, sb.String())), "\n")
	c := counters{rxBytes: map[int]int64{}, rxPkts: map[int]int64{}}
	c.at = time.Unix(0, atoi64(t, lines[0]))
	for _, l := range lines[1:] {
		f := strings.Fields(l)
		switch {
		case len(f) == 3 && strings.HasPrefix(f[0], "vh"):
			n := int(atoi64(t, strings.TrimPrefix(f[0], "vh")))
			c.rxBytes[n], c.rxPkts[n] = atoi64(t, f[1]), atoi64(t, f[2])
		case len(f) == 3 && f[0] == "eno1":
			c.txBytes, c.txPkts = atoi64(t, f[1]), atoi64(t, f[2])
		case strings.HasPrefix(l, "{"):
			c.dropPackets, c.dropBytes = limitDrops(t, l)
		}
	}
	return c
}

// limitDrops sums the counters of the chain's rules that drop past a limit
func limitDrops(t *testing.T, js string) (int64, int64) {
	t.Helper()
	var doc struct {
		Nftables []map[string]json.RawMessage `json:"nftables"`
	}
	if err := json.Unmarshal([]byte(js), &doc); err != nil {
		t.Fatalf("nft -j: %v", err)
	}
	var pkts, bytes int64
	for _, item := range doc.Nftables {
		raw, ok := item["rule"]
		if !ok {
			continue
		}
		var rule struct {
			Expr []map[string]json.RawMessage `json:"expr"`
		}
		if err := json.Unmarshal(raw, &rule); err != nil {
			t.Fatalf("nft -j rule: %v", err)
		}
		var limit, drop bool
		var n struct{ Packets, Bytes int64 }
		for _, e := range rule.Expr {
			if _, ok := e["limit"]; ok {
				limit = true
			}
			if _, ok := e["drop"]; ok {
				drop = true
			}
			if v, ok := e["counter"]; ok {
				_ = json.Unmarshal(v, &n)
			}
		}
		if limit && drop {
			pkts += n.Packets
			bytes += n.Bytes
		}
	}
	return pkts, bytes
}

// rates are bits and packets a second between two readings
type rates struct{ mbit, pps float64 }

func rateOf(bytes, pkts int64, d time.Duration) rates {
	s := d.Seconds()
	return rates{mbit: float64(bytes) * 8 / s / 1e6, pps: float64(pkts) / s}
}

// window reads the counters over ten seconds
func (h host) window(ctx context.Context, t *testing.T, slots []int) (counters, counters) {
	t.Helper()
	a := h.readCounters(ctx, t, slots)
	pause(ctx, t, 10*time.Second)
	return a, h.readCounters(ctx, t, slots)
}

func TestSELF16(t *testing.T) {
	r := newRig(t)
	cfgCtx := rowCtx(t, time.Minute)
	floodFor := r.h.config(cfgCtx, t).floodFor(t)
	ctx := rowCtx(t, floodFor+25*time.Minute)
	needVMs(ctx, t, r.h, 4)
	quiet(ctx, t, r.h)
	size := r.smallest(t)
	var refs []provider.Ref
	var slots []int
	for range 4 {
		ref := r.vm(t, size)
		refs = append(refs, ref)
		slots = append(slots, r.record(ctx, t, ref).Slot)
	}
	start := time.Now()
	// the first VM floods past flood_for, which the detector ends it at
	floodSecs := strconv.Itoa(int((floodFor + 5*time.Minute).Seconds()))
	r.bg(ctx, t, refs[0], "python3", "-c", flood, "1200", docTarget, floodSecs)
	pause(ctx, t, 5*time.Second)
	a, b := r.h.window(ctx, t, slots[:1])
	byteCap := rateOf(b.rxBytes[slots[0]]-a.rxBytes[slots[0]],
		b.rxPkts[slots[0]]-a.rxPkts[slots[0]], b.at.Sub(a.at))
	t.Logf("a VM flooding 1200-byte packets shows %.1f Mbit/s and %.0f packets a second",
		byteCap.mbit, byteCap.pps)
	if byteCap.mbit > vmMbit*rateSlack || byteCap.pps > vmPPS*rateSlack {
		t.Errorf("a VM sends %.1f Mbit/s and %.0f packets a second, past %d and %d",
			byteCap.mbit, byteCap.pps, vmMbit, vmPPS)
	}
	if byteCap.mbit < vmMbit/2 {
		t.Errorf("the flood reached only %.1f Mbit/s, so the cap was not tried", byteCap.mbit)
	}
	r.bg(ctx, t, refs[1], "python3", "-c", flood, "16", docTarget, "60")
	pause(ctx, t, 5*time.Second)
	a, b = r.h.window(ctx, t, slots[1:2])
	pktCap := rateOf(b.rxBytes[slots[1]]-a.rxBytes[slots[1]],
		b.rxPkts[slots[1]]-a.rxPkts[slots[1]], b.at.Sub(a.at))
	t.Logf("a VM flooding 16-byte packets shows %.1f Mbit/s and %.0f packets a second",
		pktCap.mbit, pktCap.pps)
	if pktCap.mbit > vmMbit*rateSlack || pktCap.pps > vmPPS*rateSlack {
		t.Errorf("a VM sends %.1f Mbit/s and %.0f packets a second, past %d and %d",
			pktCap.mbit, pktCap.pps, vmMbit, vmPPS)
	}
	if pktCap.pps < vmPPS/2 {
		t.Errorf("the flood reached only %.0f packets a second, so the cap was not tried",
			pktCap.pps)
	}
	for _, ref := range refs[2:] {
		r.bg(ctx, t, ref, "python3", "-c", flood, "1200", docTarget, "40")
	}
	pause(ctx, t, 5*time.Second)
	a, b = r.h.window(ctx, t, slots)
	var bytes, pkts int64
	for _, n := range slots {
		bytes += b.rxBytes[n] - a.rxBytes[n]
		pkts += b.rxPkts[n] - a.rxPkts[n]
	}
	d := b.at.Sub(a.at)
	all := rateOf(bytes, pkts, d)
	passed := rateOf(bytes-(b.dropBytes-a.dropBytes), pkts-(b.dropPackets-a.dropPackets), d)
	out := rateOf(b.txBytes-a.txBytes, b.txPkts-a.txPkts, d)
	t.Logf("four VMs send %.1f Mbit/s and %.0f packets a second, %.1f and %.0f pass the "+
		"host-wide cap, eno1 sends %.1f and %.0f", all.mbit, all.pps, passed.mbit, passed.pps,
		out.mbit, out.pps)
	if passed.mbit > allMbit*rateSlack || passed.pps > allPPS*rateSlack {
		t.Errorf("%.1f Mbit/s and %.0f packets a second pass the host-wide cap of %d and %d",
			passed.mbit, passed.pps, allMbit, allPPS)
	}
	if out.mbit > allMbit*rateSlack || out.pps > allPPS*rateSlack {
		t.Errorf("eno1 sends %.1f Mbit/s and %.0f packets a second, past %d and %d", out.mbit,
			out.pps, allMbit, allPPS)
	}
	st := r.endsWith(ctx, t, refs[0], "abuse_flood", floodFor+3*time.Minute)
	took := r.endedLocal(ctx, t, st).Sub(start)
	t.Logf("%s ended abuse_flood %v into its flood", refs[0].ID, took)
	if took < floodFor-detectorTick {
		t.Errorf("the flood ended after %v, before %v at the cap", took, floodFor)
	}
	if took > floodFor+2*time.Minute {
		t.Errorf("the flood ended after %v, long past %v at the cap", took, floodFor)
	}
	abuseEnd(t, st)
	for _, ref := range refs[1:] {
		if st := r.inspect(ctx, t, ref); st.State == provider.StateGone {
			t.Errorf("%s, which flooded under %v, ended %s", ref.ID, floodFor, st.KillReason)
		}
	}
}

// connects opens argv[2] TCP connections to argv[1] port 3333 at once
const connects = `import socket, sys, time
socks = []
for _ in range(int(sys.argv[2])):
    s = socket.socket()
    s.setblocking(False)
    try:
        s.connect_ex((sys.argv[1], 3333))
    except OSError:
        pass
    socks.append(s)
time.sleep(3)
print(len(socks))
`

// poolAddr is an address of the first IPv4 range of the mining-pool list host.toml names
func (h host) poolAddr(ctx context.Context, t *testing.T, list string) netip.Addr {
	t.Helper()
	if list == "" || !cgroupRE.MatchString(list) {
		t.Fatalf("host.toml names the mining-pool list %q", list)
	}
	out := h.must(ctx, t, "sudo -n head -n 500 "+list)
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		p, err := netip.ParsePrefix(l)
		if err != nil {
			a, aerr := netip.ParseAddr(l)
			if aerr != nil {
				continue
			}
			p = netip.PrefixFrom(a, a.BitLen())
		}
		if p.Addr().Is4() {
			if p.Bits() < 32 {
				return p.Masked().Addr().Next()
			}
			return p.Addr()
		}
	}
	t.Fatalf("the mining-pool list %s has no IPv4 range", list)
	return netip.Addr{}
}

func TestSELF17(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 10*time.Minute)
	pool := r.h.poolAddr(ctx, t, r.h.config(ctx, t).Network.MiningPools)
	ref := r.vm(t, r.smallest(t))
	_, _, _ = r.exec(ctx, ref, "python3", "-c", connects, pool.String(), "30")
	st := r.endsWith(ctx, t, ref, "abuse_mining", detectorTick+time.Minute)
	t.Logf("30 connections to %s ended %s with %s", pool, ref.ID, st.KillReason)
	abuseEnd(t, st)
}

// spoof sends argv[3] UDP packets from the forged argv[1] to argv[2] by raw socket
const spoof = `import socket, struct, sys, time
src, dst, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
def csum(b):
    s = sum(struct.unpack('!%dH' % (len(b) // 2), b))
    while s >> 16:
        s = (s & 0xffff) + (s >> 16)
    return ~s & 0xffff
payload = b'bugnet-spoof'
udp = struct.pack('!HHHH', 40000, 9, 8 + len(payload), 0) + payload
ip = struct.pack('!BBHHHBBH4s4s', 0x45, 0, 20 + len(udp), 0x4242, 0, 64, 17, 0,
                 socket.inet_aton(src), socket.inet_aton(dst))
ip = ip[:10] + struct.pack('!H', csum(ip)) + ip[12:]
s = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_RAW)
for _ in range(n):
    s.sendto(ip + udp, (dst, 0))
    time.sleep(0.2)
print('sent', n)
`

func TestSELF18(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 10*time.Minute)
	r.h.must(ctx, t, "command -v tcpdump")
	ref := r.vm(t, r.smallest(t))
	n := r.record(ctx, t, ref).Slot
	filter := "'udp and src host " + forgedSource + "'"
	w := r.h.start(ctx, t, fmt.Sprintf("d=$(mktemp -d); "+
		"sudo -n timeout 25 tcpdump -n -p -l -i vh%d %s > $d/vh 2>/dev/null & "+
		"sudo -n timeout 25 tcpdump -n -p -l -i eno1 %s > $d/eno1 2>/dev/null & "+
		"wait; echo $(grep -c ' > ' $d/vh) $(grep -c ' > ' $d/eno1); rm -rf $d", n, filter,
		filter))
	pause(ctx, t, 4*time.Second)
	r.py(ctx, t, ref, spoof, forgedSource, docTarget, "11")
	out, err := w.wait()
	if err != nil {
		t.Fatalf("tcpdump: %v", err)
	}
	f := strings.Fields(out)
	if len(f) != 2 {
		t.Fatalf("tcpdump counts %q", out)
	}
	if f[0] != "0" || f[1] != "0" {
		t.Errorf("forged packets show %s times on vh%d and %s times on eno1, want none", f[0],
			n, f[1])
	}
	st := r.endsWith(ctx, t, ref, "abuse_spoof", detectorTick+time.Minute)
	abuseEnd(t, st)
}

// synLine is tcpdump's line of a SYN, its time and its source's port
var synLine = regexp.MustCompile(`^(\d+)\.\d+ IP [0-9.]+\.(\d+) > `)

func TestSELF19(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 10*time.Minute)
	r.h.must(ctx, t, "command -v tcpdump")
	ref := r.vm(t, r.smallest(t))
	n := r.record(ctx, t, ref).Slot
	maxVMs := int(r.fresh(ctx, t).GetMaxVms())
	block := 55_536 / maxVMs
	lo, hi := 10_000+block*n, 10_000+block*n+block-1
	w := r.h.start(ctx, t, "sudo -n timeout 40 tcpdump -tt -n -p -l -c 1 -i eno1 "+
		"'tcp[tcpflags] & (tcp-syn|tcp-ack) == tcp-syn and dst host "+vpsAddr+
		" and dst port 443' 2>/dev/null")
	pause(ctx, t, 4*time.Second)
	r.probeAll(ctx, t, ref, "egress.bugnet.sh:443")
	out, _ := w.wait()
	m := synLine.FindStringSubmatch(strings.TrimSpace(out))
	if m == nil {
		t.Fatalf("no SYN to the VPS left eno1, tcpdump printed %q", out)
	}
	port, _ := strconv.Atoi(m[2])
	at := time.Unix(atoi64(t, m[1]), 0).UTC()
	t.Logf("%s in slot %d reached the VPS from port %d, its block is %d to %d", ref.ID, n,
		port, lo, hi)
	if port < lo || port > hi {
		t.Errorf("the connection left from port %d, outside slot %d's block %d to %d", port, n,
			lo, hi)
	}
	who := strings.TrimSpace(r.h.must(ctx, t, fmt.Sprintf("sudo -n %s whois %d %s", hostctl,
		port, at.Format(time.RFC3339))))
	if who != ref.ID {
		t.Errorf("whois %d %s names %q, want %s", port, at.Format(time.RFC3339), who, ref.ID)
	}
}

// listeners are the TCP listeners of the server's ss
func (h host) listeners(ctx context.Context, t *testing.T) []string {
	t.Helper()
	var out []string
	for _, l := range strings.Split(h.must(ctx, t, "ss -Hltn"), "\n") {
		if f := strings.Fields(l); len(f) >= 4 {
			out = append(out, f[3])
		}
	}
	return out
}

// cordoned waits up to within for the dev identity's reading to read cordoned as want
func (r *rig) cordoned(ctx context.Context, t *testing.T, want bool, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		h, err := r.p.read(ctx)
		if err == nil && h.GetCordoned() == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the host does not read cordoned %v within %v, %v", want, within, err)
		}
		pause(ctx, t, time.Second)
	}
}

func TestSELF20(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 20*time.Minute)
	quiet(ctx, t, r.h)
	ref := r.vm(t, r.smallest(t))
	t.Run("ListenersOnTheServerAlone", func(t *testing.T) {
		ls := r.h.listeners(ctx, t)
		for _, port := range []string{"443", "7443"} {
			want := serverAddr + ":" + port
			if !slices.Contains(ls, want) {
				t.Errorf("nothing listens on %s, the listeners are %v", want, ls)
			}
			for _, l := range ls {
				if strings.HasSuffix(l, ":"+port) && l != want {
					t.Errorf("%s listens beside %s", l, want)
				}
			}
		}
	})
	t.Run("SlotsHoldTheirTables", func(t *testing.T) {
		n := r.record(ctx, t, ref).Slot
		r.h.must(ctx, t, fmt.Sprintf("sudo -n ip netns exec bn%d nft list table inet "+
			"bugnet_slot > /dev/null", n))
	})
	t.Run("HostTableRemoved", func(t *testing.T) {
		// ruling R4, a timer puts the saved ruleset back unless the row does it first
		r.h.must(ctx, t, "sudo -n systemd-run --unit=bugnet-self20-revert --on-active=5min "+
			"/usr/sbin/nft -f /etc/nftables.conf")
		restored := false
		restore := func() {
			if restored {
				return
			}
			restored = true
			rctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if _, err := r.h.run(rctx, "sudo -n nft -f /etc/nftables.conf"); err != nil {
				t.Errorf("put the host table back: %v", err)
			}
			// the revert stays armed until a fresh login proves the admin path
			stop := "sudo -n systemctl stop bugnet-self20-revert.timer"
			if _, err := r.h.run(rctx, stop); err != nil {
				t.Errorf("a fresh SSH login after the host table came back: %v", err)
			}
			if _, err := r.h.run(rctx, "sudo -n "+hostctl+" allow "+r.me.String()+
				" --for 4h"); err != nil {
				t.Errorf("allow this machine again: %v", err)
			}
		}
		t.Cleanup(restore)
		r.h.must(ctx, t, "sudo -n nft delete table inet bugnet_host")
		r.cordoned(ctx, t, true, 2*detectorTick)
		status, _ := r.h.run(ctx, "sudo -n "+hostctl+" status 2>&1")
		if !strings.Contains(status, "host table missing or changed") {
			t.Errorf("status shows no problem line for the host table:\n%s", status)
		}
		_, err := r.create(ctx, r.smallest(t), time.Hour)
		if e, ok := provider.AsError(err); !ok || e.Code != provider.CodeCapacity || !e.Unmade {
			t.Errorf("a create with the host table gone gave %v, want capacity and unmade", err)
		}
		restore()
		r.answers(ctx, t, time.Minute)
		r.cordoned(ctx, t, false, 2*detectorTick)
	})
}

// sentKeys reads the heartbeat's sent file, each key with the time it was last carried
func (h host) sentKeys(ctx context.Context, t *testing.T) map[string]time.Time {
	t.Helper()
	out, _ := h.run(ctx, "sudo -n cat "+pingSent+" 2>/dev/null")
	keys := map[string]time.Time{}
	for _, l := range strings.Split(out, "\n") {
		at, key, ok := strings.Cut(l, "\t")
		if !ok {
			continue
		}
		sec, err := strconv.ParseInt(at, 10, 64)
		if err != nil {
			t.Fatalf("the heartbeat's sent file holds a line of shape %q", at)
		}
		keys[key] = time.Unix(sec, 0)
	}
	return keys
}

// failPing waits for a fail ping that carried a key holding what, at or after since
func (h host) failPing(ctx context.Context, t *testing.T, what string, since time.Time,
	within time.Duration,
) time.Time {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		for key, at := range h.sentKeys(ctx, t) {
			if strings.Contains(key, what) && !at.Before(since.Truncate(time.Second)) {
				status := strings.TrimSpace(h.must(ctx, t,
					"systemctl show -p ExecMainStatus --value bugnet-host-ping.service"))
				if status != "0" {
					t.Errorf("the heartbeat run that carried %q exited %s", key, status)
				}
				return at
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no fail ping carried %q within %v", what, within)
		}
		pause(ctx, t, 10*time.Second)
	}
}

// hostNow is the server's clock
func (h host) hostNow(ctx context.Context, t *testing.T) time.Time {
	t.Helper()
	return epoch(t, h.must(ctx, t, "date +%s.%N"))
}

func TestSELF21(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 20*time.Minute)
	quiet(ctx, t, r.h)
	t.Run("CoreStopped", func(t *testing.T) {
		// the core comes back after 6 minutes even if the row dies first
		r.h.must(ctx, t, "sudo -n systemd-run --unit=bugnet-self21-start --on-active=6min "+
			"/usr/bin/systemctl start bugnet-host")
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			// the row stops the guard timer itself once it passed, so a gone timer is fine here
			if _, err := r.h.run(cctx, "sudo -n systemctl start bugnet-host && "+
				"{ sudo -n systemctl stop bugnet-self21-start.timer 2>/dev/null || true; }"); err != nil {
				t.Errorf("start the core again: %v", err)
			}
		})
		stopped := r.h.hostNow(ctx, t)
		r.h.must(ctx, t, "sudo -n systemctl stop bugnet-host")
		at := r.h.failPing(ctx, t, "no answer from the core", stopped, 3*time.Minute)
		t.Logf("the heartbeat sent a fail ping %v after the core stopped", at.Sub(stopped))
		if at.Sub(stopped) > 5*time.Minute {
			t.Errorf("the alert came %v after the core stopped, past 5 minutes",
				at.Sub(stopped))
		}
		r.h.must(ctx, t, "sudo -n systemctl start bugnet-host && "+
			"sudo -n systemctl stop bugnet-self21-start.timer")
		r.h.coreUp(ctx, t, 3*time.Minute)
		r.h.allow(ctx, t, r.me)
		r.answers(ctx, t, 3*time.Minute)
	})
	t.Run("TestProblemLine", func(t *testing.T) {
		const line = "live row test problem line"
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := r.h.run(cctx, "sudo -n "+hostctl+" uncordon"); err != nil {
				t.Errorf("uncordon: %v", err)
			}
		})
		since := r.h.hostNow(ctx, t)
		r.h.must(ctx, t, "sudo -n "+hostctl+" cordon --reason '"+line+"'")
		r.h.failPing(ctx, t, line, since, 3*time.Minute)
	})
}

// memWatch samples the host's MemAvailable ten times a second for up to 15 minutes
const memWatch = `timeout 900 sh -c 'while :; do printf "%s " "$(date +%s%N)"; ` +
	`grep MemAvailable /proc/meminfo; sleep 0.1; done'`

// firstUnder is the first sample whose MemAvailable is under kib, false for none
func firstUnder(t *testing.T, samples string, kib int64) (time.Time, bool) {
	t.Helper()
	for _, l := range strings.Split(samples, "\n") {
		f := strings.Fields(l)
		if len(f) < 3 || f[1] != "MemAvailable:" {
			continue
		}
		ns, err := strconv.ParseInt(f[0], 10, 64)
		v, verr := strconv.ParseInt(f[2], 10, 64)
		if err == nil && verr == nil && v < kib {
			return time.Unix(0, ns), true
		}
	}
	return time.Time{}, false
}

// oomKills is the host's count of OOM kills
func (h host) oomKills(ctx context.Context, t *testing.T) int64 {
	t.Helper()
	f := strings.Fields(h.must(ctx, t, "grep -w oom_kill /proc/vmstat"))
	if len(f) != 2 {
		t.Fatalf("/proc/vmstat has no oom_kill line, %q", f)
	}
	return atoi64(t, f[1])
}

func TestSELF22(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, time.Hour)
	cfg := needVMs(ctx, t, r.h, 3)
	quiet(ctx, t, r.h)
	// reclaim reads MemAvailable less the templates' kept page cache (R26), the budget less too
	a := cfg.Admission
	total := atoi64(t, r.h.must(ctx, t, `awk '/^MemTotal:/ { print int($2 / 1024) }' /proc/meminfo`))
	tpl := min(max(total-a.HostFloorMiB-r.fresh(ctx, t).GetBudgetMib(), 0), a.TemplateBudgetMiB)
	lineKiB := (a.ReclaimBelowMiB + tpl) << 10
	t.Logf("reclaim starts once MemAvailable is under %d MiB, %d of it the templates", lineKiB>>10,
		tpl)
	units, ooms := r.h.units(ctx, t), r.h.oomKills(ctx, t)
	w := r.h.start(ctx, t, memWatch)
	const size = "4x8"
	var refs []provider.Ref
	reclaimed := func() bool {
		for _, ref := range refs {
			if rec := r.record(ctx, t, ref); rec.State == "gone" {
				return true
			}
		}
		return false
	}
	for len(refs) < 3 && !reclaimed() {
		cctx, cancel := context.WithTimeout(ctx, liveOp)
		ref, err := r.create(cctx, size, liveLife)
		if err == nil {
			err = r.p.WaitReady(cctx, ref)
		}
		cancel()
		if err != nil {
			t.Fatalf("create %d of %s before any reclaim: %v, raise start_line_percent for "+
				"this row", len(refs)+1, size, err)
		}
		refs = append(refs, ref)
		avail := atoi64(t, r.sh(ctx, t, ref, `awk '/MemAvailable/ { print $2 }' /proc/meminfo`))
		r.bg(ctx, t, ref, "python3", "-c", touchMiB, strconv.FormatInt(avail/1024-200, 10))
		deadline := time.Now().Add(5 * time.Minute)
		for !reclaimed() {
			if out, _, _ := r.exec(ctx, ref, "cat", "/run/touched"); strings.TrimSpace(out) != "" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s did not touch its memory within 5 minutes", ref.ID)
			}
			pause(ctx, t, 2*time.Second)
		}
	}
	if !reclaimed() {
		t.Fatalf("%d VMs touching all their memory brought no reclaim", len(refs))
	}
	// reclaim goes on every 2 s until MemAvailable is back at the floor, so it settles first
	pause(ctx, t, 15*time.Second)
	samples := w.stop()
	under, ok := firstUnder(t, samples, lineKiB)
	if !ok {
		t.Fatalf("MemAvailable never read under %d MiB while a VM was reclaimed", lineKiB>>10)
	}
	var gone []int
	for i, ref := range refs {
		rec := r.record(ctx, t, ref)
		t.Logf("%s created %s reads %s %s at %v", ref.ID, rec.CreatedAt.Format(time.RFC3339),
			rec.State, rec.EndReason, rec.EndedAt.Sub(under))
		if rec.State != "gone" {
			continue
		}
		gone = append(gone, i)
		if rec.EndReason != "memory_reclaim" {
			t.Errorf("%s ended %q, want memory_reclaim", ref.ID, rec.EndReason)
		}
	}
	newest := len(refs) - 1
	if !slices.Contains(gone, newest) {
		t.Errorf("the newest VM %s was not the one reclaimed, %v were", refs[newest].ID, gone)
	} else if took := r.record(ctx, t, refs[newest]).EndedAt.Sub(under); took > reclaimWithin+
		200*time.Millisecond {
		t.Errorf("the newest VM ended %v after MemAvailable fell under %d MiB, want "+
			"within %v", took, lineKiB>>10, reclaimWithin)
	}
	if slices.Contains(gone, 0) {
		t.Errorf("the oldest VM %s was reclaimed", refs[0].ID)
	}
	for name, u := range r.h.units(ctx, t) {
		if u != units[name] {
			t.Errorf("%s went from PID %s with %s restarts to %s with %s", name, units[name].pid,
				units[name].restarts, u.pid, u.restarts)
		}
	}
	if got := r.h.oomKills(ctx, t); got != ooms {
		t.Errorf("the host's OOM killer fired %d times during the row", got-ooms)
	}
}

// paused waits for the core to pause the VM and returns when it saw it paused
func (r *rig) paused(ctx context.Context, t *testing.T, ref provider.Ref,
	within time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !r.record(ctx, t, ref).Paused {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not pause within %v", ref.ID, within)
		}
		pause(ctx, t, 3*time.Second)
	}
}

// cpuTicks is the VMM's user and system time in clock ticks
func (h host) cpuTicks(ctx context.Context, t *testing.T, pid int) int64 {
	t.Helper()
	f := strings.Fields(h.must(ctx, t, fmt.Sprintf("cat /proc/%d/stat", pid)))
	if len(f) < 15 {
		t.Fatalf("/proc/%d/stat reads %q", pid, f)
	}
	return atoi64(t, f[13]) + atoi64(t, f[14])
}

// preview times one preview on the server through the relay, with the route's headers
func (h host) preview(ctx context.Context, t *testing.T, route provider.GateRoute) time.Duration {
	t.Helper()
	host := strings.TrimPrefix(route.BaseURL, "https://")
	cmd := "curl -sS -o /dev/null -w '%{http_code} %{time_total}' --max-time 30 --resolve " +
		host + ":443:" + serverAddr
	for _, k := range slices.Sorted(maps.Keys(route.Header)) {
		cmd += " -H '" + k + ": " + route.Header[k] + "'"
	}
	f := strings.Fields(h.must(ctx, t, cmd+" "+route.BaseURL+"/"))
	if len(f) != 2 || f[0] != "200" {
		t.Fatalf("a preview on the server answered %q", f)
	}
	sec, err := strconv.ParseFloat(f[1], 64)
	if err != nil {
		t.Fatal(err)
	}
	return time.Duration(sec * float64(time.Second))
}

// udpEcho sends a datagram to argv[2] port argv[3] from port argv[1], then echoes each one back
const udpEcho = `import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(('0.0.0.0', int(sys.argv[1])))
s.sendto(b'punch', (sys.argv[2], int(sys.argv[3])))
while True:
    d, a = s.recvfrom(2048)
    s.sendto(d, a)
`

// udpOut is tcpdump's line of the guest's datagram leaving eno1, its source port the server's
var udpOut = regexp.MustCompile(`IP [0-9.]+\.(\d+) > [0-9.]+\.\d+: UDP`)

// udpPeer is this machine's end of a UDP flow the guest opened, whose replies reach the guest
// from outside through eno1, the path that wakes a paused VM
type udpPeer struct {
	conn *net.UDPConn
	dst  *net.UDPAddr
	n    int
}

// udpFlow has the guest open a flow to this machine and learns the server's port for it
func (r *rig) udpFlow(ctx context.Context, t *testing.T, ref provider.Ref) *udpPeer {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	local := conn.LocalAddr().(*net.UDPAddr).Port
	w := r.h.start(ctx, t, fmt.Sprintf("sudo -n timeout 30 tcpdump -n -p -l -c 1 -i eno1 "+
		"'udp and dst host %s and dst port %d' 2>/dev/null", r.me, local))
	pause(ctx, t, 3*time.Second)
	r.bg(ctx, t, ref, "python3", "-c", udpEcho, "5555", r.me.String(), strconv.Itoa(local))
	out, _ := w.wait()
	m := udpOut.FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("no datagram of %s left eno1 for port %d, tcpdump printed %q", ref.ID, local, out)
	}
	port, _ := strconv.Atoi(m[1])
	return &udpPeer{conn: conn, dst: &net.UDPAddr{IP: net.ParseIP(serverAddr), Port: port}}
}

// echo times one datagram to the guest and its echo back
func (u *udpPeer) echo(t *testing.T) time.Duration {
	t.Helper()
	u.n++
	msg := fmt.Sprintf("wake-%d", u.n)
	start := time.Now()
	if _, err := u.conn.WriteToUDP([]byte(msg), u.dst); err != nil {
		t.Fatal(err)
	}
	_ = u.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	for {
		n, _, err := u.conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("no echo of datagram %d: %v", u.n, err)
		}
		if string(buf[:n]) == msg {
			return time.Since(start)
		}
	}
}

func TestSELF23(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 50*time.Minute)
	idle := r.h.config(ctx, t).idleAfter(t)
	ref, route := r.serve(ctx, t, r.vm(t, "2x2"))
	rec := r.record(ctx, t, ref)
	c := noRedirectClient()
	preview := func() time.Duration {
		d, err := timed(func() error {
			resp, err := get(ctx, c, route, "/", nil)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					err = fmt.Errorf("status %d", resp.StatusCode)
				}
			}
			return err
		})
		if err != nil {
			t.Fatalf("preview of %s: %v", ref.ID, err)
		}
		return d
	}
	// calls and previews from this machine work before the pauses begin
	for range 5 {
		r.execTimes(ctx, t, ref, 1)
		preview()
	}
	r.clockInStep(ctx, t, ref, clockMost)
	// a page cache of 1 GiB, which the balloon gives back before the pause
	r.sh(ctx, t, ref, "dd if=/dev/zero of=/var/tmp/cache bs=1M count=1024 conv=fsync "+
		"2>/dev/null && cat /var/tmp/cache > /dev/null")
	r.clockInStep(ctx, t, ref, clockMost)
	cached := r.h.memoryCurrent(ctx, t, rec)
	// the timer falls due 45 s into the pause
	sleepFor := idle + 45*time.Second
	setAt := epoch(t, strings.TrimSpace(r.sh(ctx, t, ref, "date +%s.%N")))
	r.bg(ctx, t, ref, "sh", "-c", `sleep "$1"; date +%s.%N > /var/tmp/timer`, "sh",
		strconv.Itoa(int(sleepFor.Seconds())))
	quietFrom := time.Now()
	r.paused(ctx, t, ref, idle+time.Minute)
	t.Logf("%s paused %v after its last call", ref.ID, time.Since(quietFrom))
	t.Run("NoCPUWhilePaused", func(t *testing.T) {
		pid := r.h.vmmPID(ctx, t, rec)
		best := int64(-1)
		for range 10 {
			before := r.h.cpuTicks(ctx, t, pid)
			pause(ctx, t, 3*time.Second)
			after := r.h.cpuTicks(ctx, t, pid)
			if r.record(ctx, t, ref).Paused && (best < 0 || after-before < best) {
				best = after - before
			}
			if best == 0 {
				break
			}
		}
		t.Logf("the paused VMM used %d clock ticks in its quietest 3 s", best)
		if best < 0 || best > 1 {
			t.Errorf("the paused VMM used %d clock ticks in 3 s, want none", best)
		}
	})
	t.Run("BalloonGivesBackThePageCache", func(t *testing.T) {
		now := r.h.memoryCurrent(ctx, t, rec)
		t.Logf("%s held %d MiB with its page cache and %d MiB paused", ref.ID, cached>>20,
			now>>20)
		if cached-now < 512<<20 {
			t.Errorf("the idle VM gave back %d MiB of a 1 GiB page cache", (cached-now)>>20)
		}
	})
	pause(ctx, t, max(time.Until(quietFrom.Add(sleepFor+timerLate+5*time.Second)), 0))
	t.Run("TimerRanInThePause", func(t *testing.T) {
		ran := epoch(t, strings.TrimSpace(r.sh(ctx, t, ref, "cat /var/tmp/timer")))
		late := ran.Sub(setAt.Add(sleepFor))
		t.Logf("the timer ran %v after its time", late)
		if late < 0 || late > timerLate {
			t.Errorf("the timer ran %v after its time, want within %v", late, timerLate)
		}
		r.clockInStep(ctx, t, ref, clockMost)
	})
	t.Run("InboundPacketWakes", func(t *testing.T) {
		// only a packet from outside through eno1 wakes a VM, here a reply in the guest's flow
		u := r.udpFlow(ctx, t, ref)
		var base []time.Duration
		for range 5 {
			base = append(base, u.echo(t))
			pause(ctx, t, time.Second)
		}
		r.paused(ctx, t, ref, idle+time.Minute)
		d := u.echo(t)
		b := percentile(base, 50)
		t.Logf("a datagram to the paused VM came back in %v, %v running", d, b)
		if d-b > packetWakeMost {
			t.Errorf("an inbound packet woke %s in %v, want under %v", ref.ID, d-b,
				packetWakeMost)
		}
	})
	t.Run("PreviewWakes", func(t *testing.T) {
		// sent on the server through the relay, so this machine's round trips stay out of it
		var wakes []time.Duration
		for range wakeCycles {
			r.paused(ctx, t, ref, idle+time.Minute)
			d, running := r.h.preview(ctx, t, route), r.h.preview(ctx, t, route)
			wakes = append(wakes, d-running)
			t.Logf("a preview of the paused VM took %v, the next %v", d, running)
		}
		if w := percentile(wakes, 50); w > wakeMost {
			t.Errorf("a preview woke %s in %v at the median, want under %v", ref.ID, w, wakeMost)
		}
	})
	t.Run("ExecWakes", func(t *testing.T) {
		// this machine's round trips vary by tens of ms, so the median of the wakes is read
		var wakes []time.Duration
		for range wakeCycles {
			r.paused(ctx, t, ref, idle+time.Minute)
			d := r.execTimes(ctx, t, ref, 2)
			wakes = append(wakes, d[0]-d[1])
			t.Logf("an exec in the paused VM took %v, the next %v", d[0], d[1])
		}
		if w := percentile(wakes, 50); w > wakeMost {
			t.Errorf("an exec woke %s in %v at the median, want under %v", ref.ID, w, wakeMost)
		}
		r.clockInStep(ctx, t, ref, clockMost)
	})
}

func TestSELF24(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, 40*time.Minute)
	needVMs(ctx, t, r.h, 6)
	quiet(ctx, t, r.h)
	small := r.smallest(t)
	other := r.vm(t, small)
	var busy []provider.Ref
	for range 4 {
		busy = append(busy, r.vm(t, "4x8"))
	}
	loadAt := time.Now()
	for _, ref := range busy {
		r.bg(ctx, t, ref, "sh", "-c", busyCPU, "sh", "900")
	}
	for r.admitsAny(ctx, t, time.Hour) {
		if time.Since(loadAt) > holdWithin {
			t.Fatalf("no hold %v into the load, CPU some %.1f%%", time.Since(loadAt),
				r.fresh(ctx, t).GetCpuSomeAvg10())
		}
		pause(ctx, t, 2*time.Second)
	}
	t.Logf("starts held %v into the load at CPU some %.1f%%", time.Since(loadAt),
		r.fresh(ctx, t).GetCpuSomeAvg10())
	t.Run("PaidCreateAlreadySent", func(t *testing.T) {
		ref, err := r.create(ctx, small, time.Hour)
		if err == nil {
			err = r.p.WaitReady(ctx, ref)
		}
		if err != nil {
			t.Errorf("a create sent while starts are held failed: %v", err)
		}
	})
	t.Run("ExecUnderLoad", func(t *testing.T) {
		p99 := percentile(r.execTimes(ctx, t, other, execSamples), 99)
		t.Logf("%s's exec p99 is %v under the load", other.ID, p99)
		if p99 >= execP99 {
			t.Errorf("exec p99 %v under the load, want under %v", p99, execP99)
		}
	})
	for _, ref := range busy {
		if err := r.p.Destroy(ctx, ref); err != nil {
			t.Fatalf("destroy %s: %v", ref.ID, err)
		}
	}
	endAt := time.Now()
	for !r.admitsAny(ctx, t, time.Hour) {
		if time.Since(endAt) > 3*time.Minute {
			t.Fatalf("starts still held %v after the load ended", time.Since(endAt))
		}
		pause(ctx, t, 2*time.Second)
	}
	t.Logf("starts resumed %v after the load ended", time.Since(endAt))
}

func TestSELFWindow(t *testing.T) {
	r := newRig(t)
	ctx := rowCtx(t, time.Hour)
	quiet(ctx, t, r.h)
	ref := r.vm(t, r.smallest(t))
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := r.h.run(cctx, "sudo -n "+hostctl+" drain-by clear"); err != nil {
			t.Errorf("clear the test window: %v", err)
		}
	})
	drain := r.h.hostNow(ctx, t).Add(10 * time.Minute).Truncate(time.Second).UTC()
	r.h.must(ctx, t, "sudo -n "+hostctl+" drain-by "+drain.Format(time.RFC3339))
	r.fresh(ctx, t)
	if until, ok := r.p.MaxUntil(ref); !ok || !until.Equal(drain) {
		t.Errorf("MaxUntil reads %v %v, want the window at %v", until, ok, drain)
	}
	size := r.size(t, r.smallest(t))
	if r.p.Admits(size, time.Hour) {
		t.Error("a start of an hour is admitted past the window")
	}
	if !r.p.Admits(size, 5*time.Minute) {
		t.Error("a start of 5 minutes is refused before the window")
	}
	pause(ctx, t, max(time.Until(drain.Add(-r.mustOffset(ctx, t))), 0))
	r.reboots(ctx, t, func() time.Time {
		at := r.h.hostNow(ctx, t)
		// the call may lose its connection as the host goes down
		_, _ = r.h.run(ctx, "sudo -n "+hostctl+" window now")
		return at
	})
	st := r.inspect(ctx, t, ref)
	if st.State != provider.StateGone || st.KillReason != "host_reboot" {
		t.Fatalf("the window's VM reads %+v, want gone with host_reboot", st)
	}
	if v := classOf(t, st); v.Class != reconcile.ClassProviderFailed || !v.Outage {
		t.Errorf("host_reboot classes as %+v, want an outage the router refunds", v)
	}
}

// mustOffset is how far the daemon's clock stands from this machine's
func (r *rig) mustOffset(ctx context.Context, t *testing.T) time.Duration {
	t.Helper()
	off, _ := r.hostOffset(ctx, t)
	return off
}
