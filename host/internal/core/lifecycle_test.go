package core

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

func TestCreateSteps(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	want := []string{"template", "admission", "record creating", "netns", "jail", "waiter",
		"open jail", "log pipes", "configure logs", "snapshot disk", "disk node", "memory S",
		"load", "limits", "resume", "identity", "ping"}
	if got := r.steps(); !subsequence(got, want) {
		t.Fatalf("create steps\n%v\nwant in this order\n%v", got, want)
	}
	got := r.record(rec.ID)
	if got.State != records.StateRunning {
		t.Fatalf("the create left %s, want running", got.State)
	}
	if !got.ExpiresAt.Equal(got.CreatedAt.Add(time.Hour)) || !got.CreatedAt.Equal(t0) {
		t.Errorf("created %v expires %v, want expires at created plus the hour", got.CreatedAt,
			got.ExpiresAt)
	}
	if got.PID <= 0 || got.PIDStartTime == 0 || got.Jail == "" || got.Cgroup == "" ||
		got.ThinID == 0 || got.UID != r.cfg.Firecracker.JailUIDBase+got.Slot ||
		got.SlotAt.IsZero() || got.HostBootID != "boot-1" || got.TemplateID == "" {
		t.Errorf("the running record lacks its parts: %+v", got)
	}
	// the identity call carries the clock, 32 random bytes and fresh ids (spec 3.5)
	idc := r.agents.reqs[0]
	if idc.Call != agentwire.CallIdentity || idc.ClockUnixNano != t0.UnixNano() ||
		len(idc.Entropy) != 32 || len(idc.MachineID) != 32 || len(idc.BootID) != 36 {
		t.Errorf("identity call %+v", idc)
	}
	// the VMM's kvm-pit joins the VM's vmm leaf
	if !slices.ContainsFunc(r.steps(), func(s string) bool { return s == "kvm threads [9000]" }) {
		t.Errorf("no kvm thread moved: %v", r.steps())
	}
}

func TestCreateFailureTearsDown(t *testing.T) {
	for _, step := range []string{"netns", "jail", "waiter", "open jail", "log pipes",
		"configure logs", "snapshot disk", "disk node", "memory S", "load", "limits", "resume",
		"identity", "ping"} {
		t.Run(step, func(t *testing.T) {
			r := newRig(t)
			r.fail = step
			q := req("k1", "2x2", time.Hour)
			_, err := r.core.Create(context.Background(), r.prod(), q)
			if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED {
				t.Fatalf("a failed %s answered %v, want create_failed", step, err)
			}
			id := records.VMID(SelfClient, "main", "k1")
			rec := r.record(id)
			if rec.State != records.StateGone || rec.EndReason != records.EndCreateFailed {
				t.Errorf("the record reads %s %s, want gone create_failed", rec.State,
					rec.EndReason)
			}
			if left := r.left(); len(left) != 0 {
				t.Errorf("a failed %s left %v", step, left)
			}
			if a := r.core.Reading(); a.InFlightMiB != 0 {
				t.Errorf("a failed %s keeps %d MiB in flight", step, a.InFlightMiB)
			}
			if n := r.core.slotsHeld(); n != 0 {
				t.Errorf("a failed %s holds %d slot numbers", step, n)
			}
		})
	}
}

func TestCreateRepeatReturnsRecord(t *testing.T) {
	r := newRig(t)
	first := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.clearLog()
	again := r.create(r.prod(), "k1", "2x2", time.Hour)
	if again.ID != first.ID || !again.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("a repeat gave %+v, want the first record", again)
	}
	if slices.Contains(r.steps(), "waiter") {
		t.Errorf("a repeat built a slot: %v", r.steps())
	}
	if err := r.core.Destroy(context.Background(), r.prod(), first.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	tomb := r.create(r.prod(), "k1", "2x2", time.Hour)
	if tomb.State != records.StateGone || tomb.EndReason != records.EndDestroyed {
		t.Errorf("a repeat after the destroy gave %s %s, want the tombstone", tomb.State,
			tomb.EndReason)
	}
}

func TestRefusals(t *testing.T) {
	ctx := context.Background()
	t.Run("unknown size", func(t *testing.T) {
		r := newRig(t)
		_, err := r.core.Create(ctx, r.prod(), req("k", "9x9", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("an unknown size answered %v", err)
		}
	})
	t.Run("cordoned", func(t *testing.T) {
		r := newRig(t)
		r.core.Cordon("test")
		_, err := r.core.Create(ctx, r.prod(), req("k", "2x2", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
			t.Errorf("a cordoned host answered %v", err)
		}
	})
	t.Run("template missing", func(t *testing.T) {
		r := newRig(t)
		q := req("k", "2x2", time.Hour)
		q.ImageVersion = "2026.12.2"
		_, err := r.core.Create(ctx, r.prod(), q)
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING {
			t.Errorf("a missing template answered %v", err)
		}
	})
	t.Run("over the start line", func(t *testing.T) {
		r := newRig(t)
		r.cgroups.use["/helpers"] = (startLine - 10) << 20
		r.core.Sweep()
		_, err := r.core.Create(ctx, r.prod(), req("k", "2x2", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
			t.Errorf("a create past the start line answered %v", err)
		}
	})
	t.Run("CPU held", func(t *testing.T) {
		r := newRig(t)
		r.host.set(12000, 55)
		r.core.Sweep()
		r.advance(30 * time.Second)
		r.core.Sweep()
		_, err := r.core.Create(ctx, r.prod(), req("k", "2x2", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
			t.Errorf("a create while CPU is held answered %v", err)
		}
	})
	t.Run("lifetime past drain_by", func(t *testing.T) {
		r := newRig(t)
		r.core.SetOperatorDrainBy(t0.Add(30 * time.Minute))
		_, err := r.core.Create(ctx, r.prod(), req("k", "2x2", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
			t.Errorf("a lifetime past drain_by answered %v", err)
		}
		if _, err := r.core.Create(ctx, r.prod(), req("k2", "2x2", 20*time.Minute)); err != nil {
			t.Errorf("a lifetime before drain_by answered %v", err)
		}
	})
	t.Run("lifetime out of range", func(t *testing.T) {
		r := newRig(t)
		for _, life := range []time.Duration{0, 25 * time.Hour} {
			_, err := r.core.Create(ctx, r.prod(), req("k", "2x2", life))
			if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
				t.Errorf("a lifetime of %v answered %v", life, err)
			}
		}
	})
	t.Run("identity cap", func(t *testing.T) {
		r := newRig(t)
		dev := r.identity("dev-client")
		r.create(dev, "a", "canary", time.Hour)
		r.create(dev, "b", "canary", time.Hour)
		q := req("c", "canary", time.Hour)
		q.Deployment = "dev"
		_, err := r.core.Create(ctx, dev, q)
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA {
			t.Errorf("a third dev VM answered %v", err)
		}
		r.create(r.prod(), "p", "canary", time.Hour)
	})
	t.Run("lab memory cap", func(t *testing.T) {
		r := newRig(t)
		lab := r.identity("lab")
		q := req("big", "4x8", time.Hour)
		q.Deployment = "lab"
		_, err := r.core.Create(ctx, lab, q)
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA {
			t.Errorf("a lab VM of 8 GiB over the lab's 4 GiB answered %v", err)
		}
		r.create(lab, "small", "2x2", time.Hour)
	})
}

func TestConcurrentCreatesHoldTheLine(t *testing.T) {
	r := newRig(t)
	// room under the start line for three starting charges of 64 MiB
	r.cgroups.use["/helpers"] = (startLine - 3*64 - 10) << 20
	r.core.Sweep()
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, full := 0, 0
	for i := range 10 {
		wg.Go(func() {
			_, err := r.core.Create(context.Background(), r.prod(),
				req(fmt.Sprintf("k%d", i), "canary", time.Hour))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case codeOf(err) == hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM:
				full++
			default:
				t.Errorf("create %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if ok != 3 || full != 7 {
		t.Errorf("%d made and %d no_room, want 3 and 7", ok, full)
	}
}

func TestDestroyIsIdempotent(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	for range 2 {
		if err := r.core.Destroy(ctx, r.prod(), rec.ID, records.EndDestroyed); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.core.Get(r.prod(), rec.ID)
	if err != nil || got.State != records.StateGone || got.EndReason != records.EndDestroyed {
		t.Errorf("Get reads %s %s %v, want gone destroyed", got.State, got.EndReason, err)
	}
	list, _, err := r.core.List(r.prod(), nil, "", 100)
	if err != nil || len(list) != 0 {
		t.Errorf("List holds %d records after the destroy: %v", len(list), err)
	}
	if left := r.left(); len(left) != 0 {
		t.Errorf("the destroy left %v", left)
	}
	if got.SlotFreedAt.IsZero() || got.SlotFreedAt.Before(got.SlotAt) {
		t.Errorf("slot held %v to %v", got.SlotAt, got.SlotFreedAt)
	}
}

func TestDestroyRetriesABusyDisk(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.disks.busy = 2
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	if left := r.left(); len(left) != 0 {
		t.Errorf("a busy disk left %v", left)
	}
}

func TestLifetimeEndsAtExpiry(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.advance(time.Hour - time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State == records.StateGone {
		t.Fatal("the VM ended before its expiry")
	}
	r.advance(10 * time.Second)
	r.core.Sweep()
	got := r.record(rec.ID)
	if got.State != records.StateGone || got.EndReason != records.EndLifetime {
		t.Errorf("one sweep past expiry reads %s %s, want gone lifetime", got.State,
			got.EndReason)
	}
	// SetLifetime moves the end, earlier or later
	rec2 := r.create(r.prod(), "k2", "2x2", time.Hour)
	if err := r.core.SetLifetime(r.prod(), rec2.ID, r.clock().Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	r.advance(90 * time.Minute)
	r.core.Sweep()
	if r.record(rec2.ID).State == records.StateGone {
		t.Error("a VM ended at its old expiry after SetLifetime moved it later")
	}
}

func TestExitReasonFromWaiter(t *testing.T) {
	cases := []struct {
		name   string
		status *waiter.Status
		events cgroup.MemEvents
		want   string
	}{
		{"guest reset", &waiter.Status{PID: 1, Code: 0, At: t0}, cgroup.MemEvents{},
			records.EndGuestExit},
		{"signal", &waiter.Status{PID: 1, Signaled: true, Signal: 11, At: t0},
			cgroup.MemEvents{}, records.EndVMMCrash},
		{"error exit", &waiter.Status{PID: 1, Code: 156, At: t0}, cgroup.MemEvents{},
			records.EndVMMCrash},
		{"oom", &waiter.Status{PID: 1, Signaled: true, Signal: 9, At: t0},
			cgroup.MemEvents{OOM: 1, OOMKill: 1}, records.EndOOM},
		{"host oom", &waiter.Status{PID: 1, Signaled: true, Signal: 9, At: t0},
			cgroup.MemEvents{OOMKill: 1}, records.EndHostOOM},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			rec := r.create(r.prod(), "k1", "2x2", time.Hour)
			r.cgroups.events[r.core.scopeOf(rec.ID).Unit] = c.events
			r.waiters.setStatus(rec.ID, *c.status)
			r.core.Sweep()
			got := r.record(rec.ID)
			if got.State != records.StateGone || got.EndReason != c.want {
				t.Errorf("reads %s %s, want gone %s", got.State, got.EndReason, c.want)
			}
		})
	}
	t.Run("no status after the VMM ended", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.waiters.end(rec.PID)
		deadline := time.Now().Add(5 * time.Second)
		for r.record(rec.ID).State != records.StateGone && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		got := r.record(rec.ID)
		if got.State != records.StateGone || got.EndReason != records.EndVMMCrash {
			t.Errorf("a VMM gone with no status reads %s %s, want vmm_crash, never daemon_lost",
				got.State, got.EndReason)
		}
	})
}

// pausedVM makes a VM, lets it idle past idle_after and sweeps, so the core pauses it
func pausedVM(t *testing.T, r *rig) records.Record {
	t.Helper()
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	r.clearLog()
	r.core.Sweep()
	if !r.core.paused(rec.ID) {
		t.Fatalf("an idle VM did not pause: %v", r.steps())
	}
	return rec
}

func TestIdlePause(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(30 * time.Second)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("a VM paused before idle_after")
	}
	// the balloon fills while the VM runs, then the pause, and a paused VM is not pinged
	r.advance(31 * time.Second)
	r.clearLog()
	r.core.Sweep()
	steps := r.steps()
	if !subsequence(steps, []string{"balloon 1536", "pause"}) || slices.Contains(steps, "ping") {
		t.Fatalf("the idle sweep did %v, want the balloon filled, then the pause, no ping", steps)
	}
	if !r.record(rec.ID).Paused || r.record(rec.ID).State != records.StateRunning {
		t.Error("a paused VM's record does not say paused and running")
	}
	// every idle_tick it runs idle_tick_run without deflating, then pauses again
	r.advance(30 * time.Second)
	r.clearLog()
	r.core.Second()
	if got := r.steps(); !subsequence(got, []string{"resume", "pause"}) ||
		slices.Contains(got, "balloon 0") {
		t.Fatalf("an idle tick did %v, want resume and pause without a deflate", got)
	}
	// work during a tick is a real wake, which deflates
	r.advance(30 * time.Second)
	r.clearLog()
	unit := r.core.scopeOf(rec.ID).Unit
	r.mu.Lock()
	r.onSleep = func() { r.cgroups.setCPU(unit, time.Second) }
	r.mu.Unlock()
	r.core.Second()
	r.mu.Lock()
	r.onSleep = nil
	r.mu.Unlock()
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) ||
		r.core.paused(rec.ID) {
		t.Fatalf("a busy tick did %v and left paused %v", got, r.core.paused(rec.ID))
	}
	// a packet for a paused VM wakes it within the second
	r.advance(70 * time.Second)
	r.core.Sweep()
	if !r.core.paused(rec.ID) {
		t.Fatal("the VM did not pause again")
	}
	r.clearLog()
	r.slots.mu.Lock()
	r.slots.inbound[rec.Slot]++
	r.slots.mu.Unlock()
	r.core.Second()
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) ||
		r.core.paused(rec.ID) {
		t.Fatalf("a packet did %v and left paused %v", got, r.core.paused(rec.ID))
	}
	// a call resumes and deflates before it runs
	r.advance(70 * time.Second)
	r.core.Sweep()
	r.clearLog()
	if err := r.core.Wake(context.Background(), rec.ID); err != nil {
		t.Fatal(err)
	}
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) {
		t.Fatalf("a call's wake did %v", got)
	}
}

func TestEveryCallWakesAPausedVM(t *testing.T) {
	r := newRig(t)
	rec := pausedVM(t, r)
	r.clearLog()
	if _, err := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417); err != nil {
		t.Fatal(err)
	}
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) {
		t.Errorf("OpenGate on a paused VM did %v, want a wake first", got)
	}
	r.advance(70 * time.Second)
	r.core.Sweep()
	r.clearLog()
	if _, ok := r.core.Route(rec.ID); !ok {
		t.Fatal("no route to a VM with a token")
	}
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) {
		t.Errorf("a relay request to a paused VM did %v, want a wake first", got)
	}
}

func TestDestroyAndLifetimeOnAPausedVM(t *testing.T) {
	r := newRig(t)
	a := pausedVM(t, r)
	r.vmms.setHang(true)
	r.clearLog()
	done := make(chan error, 1)
	go func() {
		done <- r.core.Destroy(context.Background(), r.prod(), a.ID, records.EndDestroyed)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the destroy of a paused VM hangs")
	}
	if got := r.steps(); slices.ContainsFunc(got, func(s string) bool {
		return strings.HasPrefix(s, "hung ")
	}) {
		t.Errorf("the destroy called the paused VMM: %v", got)
	}
	r.vmms.setHang(false)
	b := r.create(r.prod(), "k2", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	r.core.Sweep()
	if !r.core.paused(b.ID) {
		t.Fatal("the second VM did not pause")
	}
	r.vmms.setHang(true)
	r.clearLog()
	r.advance(time.Hour)
	finished := make(chan struct{})
	go func() { r.core.Sweep(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the lifetime end of a paused VM hangs")
	}
	if got := r.record(b.ID); got.State != records.StateGone ||
		got.EndReason != records.EndLifetime {
		t.Errorf("a paused VM past its lifetime reads %s %s", got.State, got.EndReason)
	}
	if slices.Contains(r.steps(), "hung resume") {
		t.Error("the lifetime end resumed the paused VM")
	}
}

func TestReclaimLoop(t *testing.T) {
	r := newRig(t)
	lab := r.create(r.identity("lab"), "lab1", "canary", time.Hour)
	r.advance(time.Minute)
	dev := r.create(r.identity("dev-client"), "dev1", "canary", time.Hour)
	var mains []records.Record
	for i := range 5 {
		r.advance(time.Minute)
		mains = append(mains, r.create(r.prod(), fmt.Sprintf("m%d", i), "canary", time.Hour))
	}
	// each end frees 300 MiB, seen a reading later
	ended := func() int {
		n := 0
		all, _ := r.store.All()
		for _, rec := range all {
			if rec.EndReason == records.EndMemoryReclaim {
				n++
			}
		}
		return n
	}
	var mu sync.Mutex
	seen := 0
	r.host.availFn = func() int64 {
		mu.Lock()
		defer mu.Unlock()
		seen = ended()
		return int64(900 + 300*seen)
	}
	for range 20 {
		r.core.ReclaimStep()
		r.advance(2 * time.Second)
	}
	var order []string
	all, _ := r.store.All()
	slices.SortFunc(all, func(a, b records.Record) int { return a.EndedAt.Compare(b.EndedAt) })
	for _, rec := range all {
		if rec.EndReason == records.EndMemoryReclaim {
			order = append(order, rec.Key)
		}
	}
	want := []string{lab.Key, dev.Key, mains[4].Key, mains[3].Key}
	if !slices.Equal(order, want) {
		t.Errorf("reclaim ended %v, want %v: lab, dev, then the newest main", order, want)
	}
	for i := 1; i < len(all); i++ {
		if all[i].EndReason == records.EndMemoryReclaim &&
			all[i-1].EndReason == records.EndMemoryReclaim &&
			all[i].EndedAt.Sub(all[i-1].EndedAt) < 2*time.Second {
			t.Errorf("two reclaims within 2s: %v and %v", all[i-1].EndedAt, all[i].EndedAt)
		}
	}
	r.host.availFn = nil
	r.core.Sweep()
	if lines := r.core.Problems(); !hasLine(lines, "memory_reclaim") {
		t.Errorf("no problem line for the reclaims: %v", lines)
	}
}

func TestDiskFailureEndsAll(t *testing.T) {
	for name, fail := range map[string]func(r *rig){
		"pool failed":     func(r *rig) { r.disks.health = disk.Health{Failed: true} },
		"pool read-only":  func(r *rig) { r.disks.health = disk.Health{ReadOnly: true} },
		"kernel I/O line": func(r *rig) { r.facts.ioError = "I/O error, dev sdb, sector 8" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			a := r.create(r.prod(), "a", "2x2", time.Hour)
			b := r.create(r.identity("dev-client"), "b", "canary", time.Hour)
			// growing ioerr_cnt alone ends nothing (R25)
			r.disks.health = disk.Health{IOErrors: 99}
			r.core.Sweep()
			if r.record(a.ID).State == records.StateGone {
				t.Fatal("a rise of ioerr_cnt ended a VM")
			}
			fail(r)
			r.core.Sweep()
			for _, rec := range []records.Record{a, b} {
				if got := r.record(rec.ID); got.EndReason != records.EndDiskFailed {
					t.Errorf("%s reads %s %s, want disk_failed", rec.Key, got.State, got.EndReason)
				}
			}
			if h := r.core.Host(r.prod(), testVersion); !h.Cordoned {
				t.Error("a failed disk left the host uncordoned")
			}
		})
	}
}

func TestHostReportsSkewInputs(t *testing.T) {
	r := newRig(t)
	r.core.SetOperatorDrainBy(t0.Add(3 * time.Hour))
	r.tpls.ready[testVersion+"/4x12"] = false
	// the router's poll names the version, which the next sweep's lines check
	_ = r.core.Host(r.prod(), testVersion)
	r.core.Sweep()
	h := r.core.Host(r.prod(), testVersion)
	if !h.Now.AsTime().Equal(t0) {
		t.Errorf("Host now %v, want the server's %v", h.Now.AsTime(), t0)
	}
	if !h.DrainBy.AsTime().Equal(t0.Add(3 * time.Hour)) {
		t.Errorf("Host drain_by %v", h.DrainBy.AsTime())
	}
	if h.MaxVms != 512 || h.BudgetMib != 15958-2048-0 || h.Version != "test" ||
		h.BootId != "boot-1" {
		t.Errorf("Host %+v", h)
	}
	for _, s := range h.Sizes {
		want := s.Name != "4x12"
		if s.TemplateReady != want || s.Admits != want {
			t.Errorf("size %s ready %v admits %v, want %v", s.Name, s.TemplateReady, s.Admits,
				want)
		}
	}
	if !hasLine(h.Problems, "template missing") {
		t.Errorf("problems %v lack the missing template", h.Problems)
	}
	// a cordon and a CPU hold each close every size
	r.core.Cordon("test")
	for _, s := range r.core.Host(r.prod(), testVersion).Sizes {
		if s.Admits {
			t.Errorf("size %s admits while cordoned", s.Name)
		}
	}
	r.core.Uncordon()
	r.host.set(12000, 60)
	r.core.Sweep()
	r.advance(31 * time.Second)
	r.core.Sweep()
	for _, s := range r.core.Host(r.prod(), testVersion).Sizes {
		if s.Admits {
			t.Errorf("size %s admits while CPU is held", s.Name)
		}
	}
	// a size whose charge passes the start line does not admit
	r.host.set(12000, 0)
	r.cgroups.use["/helpers"] = (startLine - 64) << 20
	r.core.Sweep()
	r.advance(10 * time.Second)
	r.core.Sweep()
	if s := r.core.Host(r.prod(), testVersion).Sizes[0]; s.Admits {
		t.Errorf("size %s admits at the start line", s.Name)
	}
}

func TestManualDrainBySurvivesPolls(t *testing.T) {
	r := newRig(t)
	manual := t0.Add(5 * time.Hour)
	r.core.SetOperatorDrainBy(manual)
	for range 3 {
		_ = r.core.Host(r.prod(), testVersion)
		r.core.Sweep()
		r.advance(10 * time.Second)
	}
	if got := r.core.DrainBy(); !got.Equal(manual) {
		t.Fatalf("polls and sweeps left drain_by %v, want the operator's %v", got, manual)
	}
	// a pending reboot sets the window's value on the core's own sweep, no poll needed
	r.facts.mu.Lock()
	r.facts.reboot = true
	r.facts.mu.Unlock()
	r.core.Sweep()
	next := window.Next(r.clock(), window.Window{Day: r.cfg.Window.Day, At: r.cfg.Window.At})
	if got := r.core.DrainBy(); !got.Equal(manual) {
		t.Errorf("with the window at %v the earlier manual %v should win, got %v", next, manual,
			got)
	}
	later := next.Add(time.Hour)
	r.core.SetOperatorDrainBy(later)
	if got := r.core.DrainBy(); !got.Equal(next) {
		t.Errorf("the window %v is earlier than the manual %v, got %v", next, later, got)
	}
	// clear removes the operator's value alone
	r.core.SetOperatorDrainBy(time.Time{})
	if got := r.core.DrainBy(); !got.Equal(next) {
		t.Errorf("after clear drain_by %v, want the window's %v", got, next)
	}
	// a value in the past is ignored
	r.facts.mu.Lock()
	r.facts.reboot = false
	r.facts.mu.Unlock()
	r.core.Sweep()
	r.core.SetOperatorDrainBy(r.clock().Add(-time.Minute))
	if got := r.core.DrainBy(); !got.IsZero() {
		t.Errorf("a past drain_by reads %v", got)
	}
}

func TestAllowKeepsCordonState(t *testing.T) {
	r := newRig(t)
	r.core.Sweep()
	before := r.core.Problems()
	beforeHost := r.core.Host(r.prod(), testVersion)
	a := netip.MustParseAddr("203.0.113.9")
	if err := r.core.Allow(a, r.clock().Add(30*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if !r.core.Live(a, r.clock()) {
		t.Fatal("an allowed source is not live")
	}
	r.core.Sweep()
	during := r.core.Problems()
	if !hasLine(during, "dev_sources") {
		t.Errorf("no live-entry line: %v", during)
	}
	r.advance(31 * time.Minute)
	r.core.Sweep()
	after := r.core.Problems()
	if !slices.Equal(after, before) || r.core.Live(a, r.clock()) {
		t.Errorf("after the entry expired the lines are %v, were %v", after, before)
	}
	h := r.core.Host(r.prod(), testVersion)
	if h.Cordoned != beforeHost.Cordoned || h.CordonReason != beforeHost.CordonReason {
		t.Errorf("the allow changed the cordon: %v %q", h.Cordoned, h.CordonReason)
	}
	without := slices.DeleteFunc(slices.Clone(during), func(l string) bool {
		return strings.Contains(l, "dev_sources")
	})
	if !slices.Equal(without, before) {
		t.Errorf("the allow changed lines other than its own: %v against %v", during, before)
	}
}

func TestOpenGateToken(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	tok, err := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil || len(raw) != 32 {
		t.Fatalf("token %q decodes to %d bytes, %v, want 32 (S25)", tok, len(raw), err)
	}
	sum := sha256.Sum256(raw)
	got := r.record(rec.ID)
	if got.RouteTokenHash != hex.EncodeToString(sum[:]) || got.GatePort != 29417 {
		t.Errorf("the record keeps %q and port %d", got.RouteTokenHash, got.GatePort)
	}
	b, _ := os.ReadFile(filepath.Join(r.store.ExitPath(rec.ID), "..", rec.ID+".json"))
	if strings.Contains(string(b), tok) {
		t.Error("the record holds the token itself")
	}
	route, ok := r.core.Route(rec.ID)
	if !ok || route.TokenHash != got.RouteTokenHash || route.Port != 29417 ||
		route.Addr != netslotG(rec.Slot) || route.Slot != rec.Slot {
		t.Errorf("route %+v", route)
	}
	tok2, _ := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417)
	if tok2 == tok {
		t.Error("a second OpenGate answered the same token")
	}
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.core.Route(rec.ID); ok {
		t.Error("an ended VM keeps a route")
	}
}

func TestDetectorFireCutsThenEnds(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(10 * time.Second)
	r.slots.mu.Lock()
	r.slots.counters[rec.Slot] = netslot.Counters{Forged: 50}
	r.slots.mu.Unlock()
	r.clearLog()
	r.core.Sweep()
	steps := r.steps()
	cut := slices.Index(steps, fmt.Sprintf("cut %d", rec.Slot))
	kill := slices.Index(steps, "kill")
	if cut < 0 || kill < 0 || cut > kill {
		t.Fatalf("the fired tick did %v, want the cut before the end", steps)
	}
	got := r.record(rec.ID)
	if got.EndReason != records.EndAbuseSpoof || len(got.Evidence) == 0 {
		t.Errorf("reads %s with evidence %s", got.EndReason, got.Evidence)
	}
	var ev map[string]any
	if err := json.Unmarshal(got.Evidence, &ev); err != nil || ev["reason"] != "abuse_spoof" {
		t.Errorf("evidence %s: %v", got.Evidence, err)
	}
	if !hasLine(r.core.Problems(), "cut by the detector") {
		t.Errorf("no problem line for the cut: %v", r.core.Problems())
	}
	// the slot's next VM starts with no fire and no window counts
	next := r.create(r.prod(), "k2", "2x2", time.Hour)
	if next.Slot == rec.Slot {
		r.core.Sweep()
		r.advance(10 * time.Second)
		r.core.Sweep()
		if r.record(next.ID).State == records.StateGone {
			t.Error("a reused slot inherited the last VM's fire")
		}
	}
}

func TestProblemLines(t *testing.T) {
	cases := map[string]struct {
		set  func(r *rig)
		want string
	}{
		"memory under the floor": {func(r *rig) { r.host.set(1500, 0) }, "memory under the floor"},
		"thin pool over 80%": {func(r *rig) { r.disks.health = disk.Health{DataPct: 81} },
			"thin pool over 80%"},
		"disk error": {func(r *rig) { r.facts.ioError = "I/O error, dev sdb, sector 1" },
			"disk error"},
		"template missing": {func(r *rig) {
			r.tpls.ready[testVersion+"/2x4"] = false
			_ = r.core.Host(r.prod(), testVersion)
		}, "template missing"},
		"cordon":     {func(r *rig) { r.core.Cordon("operator test") }, "cordoned"},
		"host table": {func(r *rig) { r.facts.table = fmt.Errorf("hash differs") }, "host table"},
		"reboot":     {func(r *rig) { r.facts.reboot = true }, "reboot required"},
		"chrony":     {func(r *rig) { r.facts.unsynced = true }, "clock unsynced"},
		"smart": {func(r *rig) { r.facts.smart = []string{"sdb: 8 reallocated sectors"} },
			"SMART"},
		"certificate": {func(r *rig) {
			r.facts.certs = map[string]time.Time{"relay": t0.Add(20 * 24 * time.Hour)}
		}, "certificate relay"},
		"escape": {func(r *rig) {
			rec := r.create(r.prod(), "e", "canary", time.Hour)
			r.core.EscapeSuspected(rec.ID, fmt.Errorf("peer pid 7"))
		}, "escape suspected"},
		"host oom": {func(r *rig) {
			rec := r.create(r.prod(), "o", "canary", time.Hour)
			r.cgroups.events[r.core.scopeOf(rec.ID).Unit] = cgroup.MemEvents{OOMKill: 1}
			r.waiters.setStatus(rec.ID, waiter.Status{PID: 1, Signaled: true, Signal: 9, At: t0})
		}, "host_oom"},
		"cpu held": {func(r *rig) {
			r.host.set(12000, 70)
			for range 70 {
				r.core.Sweep()
				r.advance(10 * time.Second)
			}
		}, "starts held for CPU pressure"},
		"firecracker release": {func(r *rig) {
			r.facts.release = window.Release{Latest: "v1.18.1", SeenAt: t0}
		}, "Firecracker v1.18.1"},
		"dev sources": {func(r *rig) {
			_ = r.core.Allow(netip.MustParseAddr("203.0.113.7"), t0.Add(time.Hour))
		}, "dev_sources"},
		"cut by the detector": {func(r *rig) {
			rec := r.create(r.prod(), "c", "canary", time.Hour)
			r.core.Sweep()
			r.advance(10 * time.Second)
			r.slots.mu.Lock()
			r.slots.counters[rec.Slot] = netslot.Counters{Mining: 30}
			r.slots.mu.Unlock()
		}, "cut by the detector"},
		"memory reclaim": {func(r *rig) {
			r.create(r.prod(), "m", "canary", time.Hour)
			r.host.set(900, 0)
			r.core.ReclaimStep()
			r.host.set(12000, 0)
		}, "memory_reclaim"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.core.Sweep()
			if hasLine(r.core.Problems(), c.want) {
				t.Fatalf("a healthy host already reads %q: %v", c.want, r.core.Problems())
			}
			c.set(r)
			r.core.Sweep()
			if lines := r.core.Problems(); !hasLine(lines, c.want) {
				t.Errorf("no line %q in %v", c.want, lines)
			}
		})
	}
}

func TestLogsSocketPassesPipes(t *testing.T) {
	r := newRig(t)
	sock := filepath.Join(t.TempDir(), "logs.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- r.core.ServeLogs(ctx, sock, os.Getuid()) }()
	var c *net.UnixConn
	for range 100 {
		conn, err := net.Dial("unix", sock)
		if err == nil {
			c = conn.(*net.UnixConn)
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c == nil {
		t.Fatal("the logs socket never listened")
	}
	defer func() { _ = c.Close() }()
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	names := map[string]int{}
	for range 2 {
		id, fds := readPass(t, c)
		names[id]++
		if fds != 1 {
			t.Errorf("a pass of %s carried %d descriptors", id, fds)
		}
	}
	if names[rec.ID] != 2 {
		t.Errorf("the drain got %v, want both pipes of %s", names, rec.ID)
	}
	// a reconnecting drain gets every live VM's pipes again
	_ = c.Close()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	c2 := conn.(*net.UnixConn)
	defer func() { _ = c2.Close() }()
	for range 2 {
		if id, _ := readPass(t, c2); id != rec.ID {
			t.Errorf("the second drain got %s", id)
		}
	}
	cancel()
	if err := <-served; err != nil {
		t.Errorf("ServeLogs: %v", err)
	}
	// a pruned tombstone takes its log files
	logs := filepath.Join(r.core.d.LogsDir)
	if err := os.MkdirAll(logs, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{rec.ID, rec.ID + ".metrics"} {
		if err := os.WriteFile(filepath.Join(logs, n), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	r.advance(25 * time.Hour)
	r.core.Sweep()
	if left, _ := filepath.Glob(filepath.Join(logs, rec.ID+"*")); len(left) != 0 {
		t.Errorf("the pruned VM's logs stay: %v", left)
	}
}

func TestNewCoreAdoptsLiveVMs(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	other := r.create(r.prod(), "k2", "canary", time.Hour)
	// a record of an earlier boot is recovery's, never adopted
	stale := r.record(other.ID)
	stale.HostBootID = "boot-0"
	if err := r.store.Put(stale); err != nil {
		t.Fatal(err)
	}
	r.core.Close()
	r.waiters.mu.Lock()
	r.waiters.next = rec.PID - 1
	r.waiters.mu.Unlock()
	b := NewCore(r.deps)
	t.Cleanup(b.Close)
	if got, err := b.Get(r.prod(), rec.ID); err != nil || got.State != records.StateRunning {
		t.Fatalf("the new core reads %+v, %v", got, err)
	}
	if b.live(rec.ID) == nil || b.live(other.ID) != nil {
		t.Fatalf("adopted %v and %v, want the first alone", b.live(rec.ID) != nil,
			b.live(other.ID) != nil)
	}
	r.advance(time.Hour + time.Second)
	b.Sweep()
	if got := r.record(rec.ID); got.State != records.StateGone ||
		got.EndReason != records.EndLifetime {
		t.Errorf("the adopted VM reads %s %s past its expiry", got.State, got.EndReason)
	}
}

func TestWhoisFromRecords(t *testing.T) {
	r := newRig(t)
	a := r.create(r.prod(), "a", "canary", time.Hour)
	r.advance(time.Minute)
	if err := r.core.Destroy(context.Background(), r.prod(), a.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Minute)
	b := r.create(r.prod(), "b", "canary", time.Hour)
	if b.Slot != a.Slot {
		t.Fatalf("the second VM took slot %d, not the freed %d", b.Slot, a.Slot)
	}
	lo, _ := netslot.PortBlock(a.Slot, r.cfg.Admission.MaxVMs)
	for at, want := range map[time.Time]string{t0.Add(30 * time.Second): a.ID,
		t0.Add(3 * time.Minute): b.ID} {
		id, ok, err := r.core.Whois(lo+5, at)
		if err != nil || !ok || id != want {
			t.Errorf("whois at %v names %q %v %v, want %s", at, id, ok, err, want)
		}
	}
	if _, ok, _ := r.core.Whois(lo+5, t0.Add(90*time.Second)); ok {
		t.Error("whois names a VM while the slot was free")
	}
}

// readPass reads one pipe the core passed, as the drain does, closing the descriptor
func readPass(t *testing.T, c *net.UnixConn) (string, int) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 66)
	oob := make([]byte, syscall.CmsgSpace(16))
	n, oobn, _, _, err := c.ReadMsgUnix(buf, oob)
	if err != nil || n != len(buf) {
		t.Fatalf("read a pass: %d bytes, %v", n, err)
	}
	msgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		t.Fatal(err)
	}
	fds := 0
	for _, m := range msgs {
		got, err := syscall.ParseUnixRights(&m)
		if err != nil {
			t.Fatal(err)
		}
		for _, fd := range got {
			_ = syscall.Close(fd)
			fds++
		}
	}
	return string(buf[2 : 2+int(buf[1])]), fds
}

func netslotG(n int) netip.Addr {
	_, g := netslot.Addr(n)
	return g
}
