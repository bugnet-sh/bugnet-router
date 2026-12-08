package core

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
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
		// quotes read the hold, a create already sent goes ahead (spec 3.10 step 3)
		for _, s := range r.core.Host(r.prod(), testVersion).GetSizes() {
			if s.GetAdmits() {
				t.Errorf("a quote while CPU is held admits %s", s.GetName())
			}
		}
		if _, err := r.core.Create(ctx, r.prod(), req("k", "2x2", time.Hour)); err != nil {
			t.Errorf("a create sent while CPU is held answered %v, want it made", err)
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
	// room under the start line for three starting charges of a canary
	charge := admit.Charge(r.core.cfg.Admission, r.tpls.NonZeroMiB("", "canary"))
	r.cgroups.use["/helpers"] = (startLine - 3*charge - 10) << 20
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

// setUse sets what a VM's cgroup reads as its real use
func (r *rig) setUse(id string, mib int64) {
	r.core.mu.Lock()
	path := r.core.vms[id].slot.scope.Group().Path
	r.core.mu.Unlock()
	r.cgroups.mu.Lock()
	r.cgroups.use[path] = mib << 20
	r.cgroups.mu.Unlock()
}

func TestStartChargeHeldUntilTheVMSettles(t *testing.T) {
	r := newRig(t)
	a := r.core.cfg.Admission
	charge := admit.Charge(a, r.tpls.NonZeroMiB("", "2x2"))
	flight := func() int64 { r.core.refresh(r.clock()); return r.core.Reading().InFlightMiB }

	// a running VM counts its charge, less what it uses, past its first reading
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.setUse(rec.ID, 30)
	if got := flight(); got != charge-30 {
		t.Errorf("a fresh VM using 30 MiB holds %d MiB in flight, want %d", got, charge-30)
	}
	r.setUse(rec.ID, charge+5)
	if got := flight(); got != 0 {
		t.Errorf("a VM past its charge holds %d MiB in flight, want 0", got)
	}
	// its first pause ends the charge for good, the balloon's growth then read as use
	r.setUse(rec.ID, 30)
	r.core.mu.Lock()
	r.core.vms[rec.ID].paused = true
	r.core.mu.Unlock()
	if got := flight(); got != 0 {
		t.Errorf("a paused VM holds %d MiB in flight, want 0", got)
	}
	r.core.mu.Lock()
	r.core.vms[rec.ID].paused = false
	r.core.mu.Unlock()
	if got := flight(); got != 0 {
		t.Errorf("a woken VM holds %d MiB in flight again, want 0", got)
	}

	// a VM that never pauses settles after idle_after, balloon_wait and one sweep
	busy := r.create(r.prod(), "k2", "2x2", time.Hour)
	r.setUse(busy.ID, 30)
	r.advance(a.IdleAfter + a.BalloonWait + SweepEvery - time.Second)
	if got := flight(); got != charge-30 {
		t.Errorf("a VM short of settling holds %d MiB in flight, want %d", got, charge-30)
	}
	r.advance(time.Second)
	if got := flight(); got != 0 {
		t.Errorf("a settled VM holds %d MiB in flight, want 0", got)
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
	rt, ok := r.core.Route(rec.ID)
	if !ok || !rt.Paused || slices.Contains(r.steps(), "resume") {
		t.Fatalf("the lookup answered %+v %v and did %v, want paused and no wake", rt, ok,
			r.steps())
	}
	// the relay asks the wake once the token matched (TestAWrongTokenNeverWakesAPausedVM)
	if err := r.core.RelayWake(context.Background(), rec.ID); err != nil {
		t.Fatal(err)
	}
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0"}) {
		t.Errorf("a relay request to a paused VM did %v, want a wake first", got)
	}
	// ReadFile, OpenWriter, ListFiles and Exec go through the server's handlers (S24)
	wakeEveryCall(t, r, rec.ID)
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

// A killed VMM's last close writes its disk's dirty pages, which the discard drops first
func TestEndDiscardsTheDiskBeforeTheKill(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.clearLog()
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	steps := r.steps()
	discard := slices.Index(steps, fmt.Sprintf("discard disk %d", rec.ThinID))
	kill, del := slices.Index(steps, "kill"), slices.Index(steps, "delete disk")
	if discard < 0 || kill < 0 || del < 0 || discard > kill {
		t.Fatalf("the end did %v, want the discard before the kill and the delete", steps)
	}
	// a discard that fails costs only a slower kill, so the end goes on
	next := r.create(r.prod(), "k2", "2x2", time.Hour)
	r.fail = fmt.Sprintf("discard disk %d", next.ThinID)
	err := r.core.Destroy(context.Background(), r.prod(), next.ID, records.EndDestroyed)
	r.fail = ""
	if err != nil {
		t.Fatal(err)
	}
	if got := r.record(next.ID); got.State != records.StateGone {
		t.Errorf("a VM whose discard failed reads %s", got.State)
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

func TestDetectorCountsABurstBeforeTheFirstReading(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	// the guest's burst lands before the core's first reading of its slot
	r.advance(5 * time.Second)
	r.slots.mu.Lock()
	r.slots.counters[rec.Slot] = netslot.Counters{Mining: 30}
	r.slots.mu.Unlock()
	r.core.Sweep()
	if got := r.record(rec.ID); got.EndReason != records.EndAbuseMining {
		t.Errorf("a burst before the first reading left the VM %s %s, want abuse_mining",
			got.State, got.EndReason)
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
			// each condition is one line, the host table's within the cordon's
			if name == "host table" {
				n := 0
				for _, l := range r.core.Problems() {
					if strings.Contains(l, "host table") {
						n++
					}
				}
				if n != 1 {
					t.Errorf("the host table shows on %d lines: %v", n, r.core.Problems())
				}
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
	// a drain that died mid-rotation leaves its temp files beside the logs
	other := records.VMID(SelfClient, "main", "other")
	for _, n := range []string{rec.ID, rec.ID + ".metrics", rec.ID + ".new",
		rec.ID + ".metrics.new", other} {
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
	if _, err := os.Stat(filepath.Join(logs, other)); err != nil {
		t.Errorf("the prune took another VM's log: %v", err)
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
	b := r.newCore()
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

// gatedAgents holds pings at a gate, as a ping waiting on the semaphore and its helper's start
type gatedAgents struct {
	inner   AgentCaller
	mu      sync.Mutex
	gate    chan struct{}
	reached chan struct{}
	fail    bool
}

func (g *gatedAgents) Call(ctx context.Context, rec records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	g.mu.Lock()
	gate, reached, fail := g.gate, g.reached, g.fail
	g.mu.Unlock()
	if req.Call == agentwire.CallPing && gate != nil {
		close(reached)
		<-gate
	}
	if req.Call == agentwire.CallPing && fail {
		return envelope.End{}, errors.New("no answer from a paused guest")
	}
	return g.inner.Call(ctx, rec, req, in, out)
}

// hold makes the next ping wait at a new gate and then fail
func (g *gatedAgents) hold() (gate, reached chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gate, g.reached, g.fail = make(chan struct{}), make(chan struct{}), true
	return g.gate, g.reached
}

func (g *gatedAgents) set(fail bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gate, g.reached, g.fail = nil, nil, fail
}

func TestPingAcrossAnIdleTickIsNoEvidence(t *testing.T) {
	setup := func(t *testing.T) (*rig, *gatedAgents, records.Record) {
		r := newRig(t)
		g := &gatedAgents{inner: r.agents}
		r.deps.Agents = g
		r.core.Close()
		r.core = r.newCore()
		rec := pausedVM(t, r)
		// paused ten minutes, its last good answer long before
		for range 20 {
			r.advance(30 * time.Second)
			r.core.Second()
		}
		if !r.core.paused(rec.ID) {
			t.Fatal("the VM did not stay paused through its quiet ticks")
		}
		r.advance(30 * time.Second)
		return r, g, rec
	}
	stillRunning := func(t *testing.T, r *rig, id string) {
		t.Helper()
		if got := r.record(id); got.State != records.StateRunning {
			t.Errorf("a healthy idle VM reads %s", got.State)
		}
		// no later sweep pings a paused VM, so a wrong state would stand
		for range 20 {
			r.advance(10 * time.Second)
			r.core.Sweep()
		}
		if got := r.record(id); got.State != records.StateRunning {
			t.Errorf("a healthy idle VM reads %s 200 s on", got.State)
		}
	}
	t.Run("ping answered after the tick paused again", func(t *testing.T) {
		r, g, rec := setup(t)
		pinged := make(chan struct{})
		r.mu.Lock()
		r.onSleep = func() {
			// the sweep lists the VM while the tick runs it, its call lands after the pause
			_, reached := g.hold()
			go func() { r.core.ping(r.clock()); close(pinged) }()
			<-reached
		}
		r.mu.Unlock()
		r.core.Second()
		r.mu.Lock()
		r.onSleep = nil
		r.mu.Unlock()
		if !r.core.paused(rec.ID) {
			t.Fatal("the quiet tick did not pause again")
		}
		g.mu.Lock()
		close(g.gate)
		g.mu.Unlock()
		<-pinged
		g.set(false)
		stillRunning(t, r, rec.ID)
	})
	t.Run("ping failed inside the tick", func(t *testing.T) {
		r, g, rec := setup(t)
		g.set(true)
		r.mu.Lock()
		r.onSleep = func() { r.core.ping(r.clock()) }
		r.mu.Unlock()
		r.core.Second()
		r.mu.Lock()
		r.onSleep = nil
		r.mu.Unlock()
		g.set(false)
		stillRunning(t, r, rec.ID)
	})
	t.Run("a running VM silent 30 s still turns degraded", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.agents.mu.Lock()
		r.agents.silent = true
		r.agents.mu.Unlock()
		r.advance(20 * time.Second)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateRunning {
			t.Fatalf("20 s of silence reads %s", got.State)
		}
		r.advance(11 * time.Second)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateDegraded {
			t.Errorf("31 s of silence reads %s, want degraded", got.State)
		}
	})
}

// serveLogs runs the core's logs socket for the test and answers its path
func serveLogs(t *testing.T, r *rig) string {
	t.Helper()
	// a short folder, a socket path holds about 100 bytes
	dir, err := os.MkdirTemp("", "logs")
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "l.sock")
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- r.core.ServeLogs(ctx, sock, os.Getuid()) }()
	t.Cleanup(func() {
		cancel()
		<-served
		_ = os.RemoveAll(dir)
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(sock); err == nil {
			return sock
		}
		if time.Now().After(deadline) {
			t.Fatal("the logs socket never listened")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// dialDrain connects to the logs socket and waits until the core took the connection
func dialDrain(t *testing.T, r *rig, sock string) *net.UnixConn {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.core.logMu.Lock()
		took := r.core.drain != nil
		r.core.logMu.Unlock()
		if took {
			return conn.(*net.UnixConn)
		}
		if time.Now().After(deadline) {
			t.Fatal("the core never took the drain")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStalledDrainNeverHoldsACreate(t *testing.T) {
	r := newRig(t)
	r.core.passWait, r.core.stallWait = 500*time.Millisecond, 3*time.Second
	sock := serveLogs(t, r)
	keep := r.create(r.prod(), "keep", "canary", time.Hour)
	// a drain that connects and never reads, as one stuck on its disk or taken by a guest
	stuck := dialDrain(t, r, sock)
	for range 2 {
		_, _ = readPass(t, stuck)
	}
	// a small buffer fills in a few passes, the default one in some hundred
	r.core.logMu.Lock()
	_ = r.core.drain.SetWriteBuffer(8 << 10)
	r.core.logMu.Unlock()
	dropped, waited := false, false
	for i := 0; i < 5000 && !dropped; i++ {
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			rec, err := r.core.Create(context.Background(), r.prod(),
				req(fmt.Sprintf("k%d", i), "canary", time.Hour))
			if err == nil {
				err = r.core.Destroy(context.Background(), r.prod(), rec.ID,
					records.EndDestroyed)
			}
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("create %d: %v", i, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("create %d hangs on a drain that stopped reading", i)
		}
		took := time.Since(start)
		if took > r.core.passWait+time.Second {
			t.Errorf("create %d took %v with the drain stalled", i, took)
		}
		waited = waited || took >= r.core.passWait
		r.core.logMu.Lock()
		dropped = r.core.drain == nil
		r.core.logMu.Unlock()
	}
	if !dropped || !waited {
		t.Fatalf("dropped %v after a pass that waited %v, want the drain dropped at its deadline",
			dropped, waited)
	}
	r.core.logMu.Lock()
	stalled := r.core.stallWait
	stalledAt := r.core.stalledAt
	r.core.logMu.Unlock()
	if stalledAt.IsZero() {
		t.Fatal("a drop at the deadline set no stall")
	}
	// a drain that reconnects at once waits out stallWait, and creates pass nothing meanwhile
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	fresh := conn.(*net.UnixConn)
	// no drain is taken here, so a create's time is its own record fsyncs, slow on a busy disk
	const ownWork = 2 * time.Second
	for i := 0; time.Since(stalledAt) < stalled/2; i++ {
		r.core.logMu.Lock()
		took := r.core.drain != nil
		r.core.logMu.Unlock()
		if took {
			t.Fatalf("the core took a new drain %v after a stall", time.Since(stalledAt))
		}
		start := time.Now()
		rec := r.create(r.prod(), fmt.Sprintf("b%d", i), "canary", time.Hour)
		// under stallWait, so a create never waited out the stall
		if took := time.Since(start); took >= ownWork {
			t.Errorf("create b%d took %v while the drain waits, near the stall", i, took)
		}
		if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
			records.EndDestroyed); err != nil {
			t.Fatal(err)
		}
	}
	// then the core takes it and it gets every live VM's pipes
	for range 2 {
		if id, _ := readPass(t, fresh); id != keep.ID {
			t.Errorf("the new drain got %s, want %s", id, keep.ID)
		}
	}
	if since := time.Since(stalledAt); since < stalled {
		t.Errorf("the new drain got its pipes %v after the stall, before stallWait", since)
	}
}

func TestDrainReconnectRacesEnds(t *testing.T) {
	r := newRig(t)
	sock := serveLogs(t, r)
	var recs []records.Record
	for i := range 40 {
		recs = append(recs, r.create(r.prod(), fmt.Sprintf("k%d", i), "canary", time.Hour))
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 20 {
			c, err := net.Dial("unix", sock)
			if err != nil {
				continue
			}
			go func() { _, _ = io.Copy(io.Discard, c) }()
			time.Sleep(time.Millisecond)
			_ = c.Close()
		}
	})
	for _, rec := range recs {
		wg.Go(func() {
			if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
				records.EndDestroyed); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if left := r.left(); len(left) != 0 {
		t.Errorf("the ends left %v", left)
	}
}

// waitPool waits until no slot build runs and answers the pooled slots by size
func waitPool(t *testing.T, c *Core) map[string][]*slot {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		c.mu.Lock()
		building := 0
		for _, n := range c.building {
			building += n
		}
		pool := map[string][]*slot{}
		for k, ss := range c.pool {
			pool[k] = slices.Clone(ss)
		}
		c.mu.Unlock()
		if building == 0 {
			return pool
		}
		if time.Now().After(deadline) {
			t.Fatal("the pool's builds never ended")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// emptyPool tears down every pooled slot, as a test leaves the host
func (c *Core) emptyPool() {
	c.mu.Lock()
	var all []*slot
	for k, ss := range c.pool {
		all = append(all, ss...)
		delete(c.pool, k)
	}
	c.mu.Unlock()
	for _, sl := range all {
		_ = c.dropSlot(sl)
	}
}

func TestPooledCreate(t *testing.T) {
	r := newRig(t)
	sizes := len(r.cfg.Sizes)
	if r.cfg.Pool.SlotsPerSize != 1 {
		t.Fatalf("host.toml pools %d slots a size, the test reads 1", r.cfg.Pool.SlotsPerSize)
	}
	r.core.FillPool()
	pool := waitPool(t, r.core)
	if n := r.core.slotsHeld(); n != sizes || r.left()["netns"] != sizes {
		t.Fatalf("a filled pool holds %d slots and %v, want one of each of %d sizes", n,
			r.left(), sizes)
	}
	// a create takes the size's pooled slot and builds none on its path
	pooled := pool["2x2"][0]
	r.clearLog()
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	steps := r.steps()
	for _, s := range []string{"netns", "jail", "waiter", "open jail", "log pipes",
		"configure logs"} {
		if slices.Contains(steps, s) {
			t.Errorf("a pooled create ran %s: %v", s, steps)
		}
	}
	if !subsequence(steps, []string{"snapshot disk", "disk node", "memory S", "load", "limits",
		"resume", "identity", "ping"}) {
		t.Errorf("a pooled create did %v", steps)
	}
	if rec.Slot != pooled.n || rec.State != records.StateRunning {
		t.Errorf("the create took slot %d and reads %s, want the pooled %d running", rec.Slot,
			rec.State, pooled.n)
	}
	if _, err := os.Stat(r.store.ExitPath(rec.ID)); err != nil {
		t.Errorf("the slot's status file is not the VM's: %v", err)
	}
	if _, err := os.Stat(r.store.SlotExitPath(pooled.name)); !os.IsNotExist(err) {
		t.Errorf("the slot's own status file stays: %v", err)
	}
	// the next fill builds the size's slot again
	r.core.FillPool()
	if pool = waitPool(t, r.core); len(pool["2x2"]) != 1 || r.core.slotsHeld() != sizes+1 {
		t.Errorf("the refill left %d 2x2 slots and %d held", len(pool["2x2"]),
			r.core.slotsHeld())
	}

	// a pooled slot whose Firecracker ended is dropped off the create path
	dead := pool["canary"][0]
	r.waiters.end(dead.pid)
	other := r.create(r.prod(), "k2", "canary", time.Hour)
	if other.Slot == dead.n {
		t.Errorf("the create took the dead slot %d", dead.n)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.core.mu.Lock()
		held := r.core.held[dead.n]
		r.core.mu.Unlock()
		if !held {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the dead pooled slot %d stays held", dead.n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// a failed create on a pooled slot frees its number with the rest
	failing := pool["2x4"][0]
	before := r.left()["netns"]
	r.fail = "load"
	if _, err := r.core.Create(context.Background(), r.prod(),
		req("k3", "2x4", time.Hour)); codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED {
		t.Fatalf("a failed pooled create answered %v", err)
	}
	r.fail = ""
	r.core.mu.Lock()
	held := r.core.held[failing.n]
	r.core.mu.Unlock()
	if held || r.left()["netns"] != before-1 {
		t.Errorf("a failed pooled create holds slot %d %v, netns %d from %d", failing.n, held,
			r.left()["netns"], before)
	}

	// a create whose record never reached the disk gives its pooled slot back
	spare := pool["4x8"][0]
	id := records.VMID(SelfClient, "main", "k4")
	flight := r.core.Reading().InFlightMiB
	a, err := r.core.admit(r.prod(), id, req("k4", "4x8", time.Hour))
	if err != nil || a.slot != spare {
		t.Fatalf("admit took %v, %v, want the pooled 4x8 slot", a.slot, err)
	}
	r.core.unadmit(a.vm, a.slot, a.n)
	if pool = waitPool(t, r.core); len(pool["4x8"]) != 1 || pool["4x8"][0] != spare ||
		r.core.live(id) != nil || r.core.Reading().InFlightMiB != flight {
		t.Errorf("unadmit left the 4x8 pool %v, the VM %v", pool["4x8"], r.core.live(id))
	}
}

func TestPoolNeverTakesTheLastSlot(t *testing.T) {
	cfg := prodConfig(t)
	cfg.Admission.MaxVMs = 3
	r := newRigWith(t, cfg)
	r.core.FillPool()
	waitPool(t, r.core)
	if n := r.core.slotsHeld(); n != 2 {
		t.Fatalf("the pool holds %d of 3 slots, want 2", n)
	}
	// the last number is a create's
	r.create(r.prod(), "k1", "4x12", time.Hour)
	_, err := r.core.Create(context.Background(), r.prod(), req("k2", "4x12", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
		t.Errorf("a create with every slot held answered %v", err)
	}
	// a cordoned host builds no slot
	c := newRig(t)
	c.core.Cordon("test")
	c.clearLog()
	c.core.FillPool()
	waitPool(t, c.core)
	if n := c.core.slotsHeld(); n != 0 || slices.Contains(c.steps(), "netns") {
		t.Errorf("a cordoned host built %d slots: %v", n, c.steps())
	}
}

// breakStore makes every record write fail, even as root, until the answered func mends it
func breakStore(t *testing.T, r *rig, id string) func() {
	t.Helper()
	tmp := filepath.Join(filepath.Dir(filepath.Dir(r.store.ExitPath(id))), "vms.tmp")
	if err := os.Rename(tmp, tmp+".aside"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmp, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.Remove(tmp); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp+".aside", tmp); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEndWritesItsTombstoneFirstAndKeepsIt(t *testing.T) {
	t.Run("the reason is on disk before the kill", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		var atKill records.Record
		r.mu.Lock()
		r.onStep = func(name string) {
			if name == "kill" && atKill.ID == "" {
				atKill, _, _ = r.store.Get(rec.ID)
			}
		}
		r.mu.Unlock()
		if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
			records.EndDestroyed); err != nil {
			t.Fatal(err)
		}
		if atKill.State != records.StateGone || atKill.EndReason != records.EndDestroyed {
			t.Errorf("at the kill the disk read %s %s, want gone destroyed", atKill.State,
				atKill.EndReason)
		}
		if got := r.record(rec.ID); got.SlotFreedAt.IsZero() {
			t.Error("the final tombstone lacks when the slot was freed")
		}
	})
	t.Run("a write racing the end never lands after the tombstone", func(t *testing.T) {
		r := newRig(t)
		for i := range 100 {
			rec := r.create(r.prod(), fmt.Sprintf("k%d", i), "canary", time.Hour)
			var wg sync.WaitGroup
			start := make(chan struct{})
			wg.Go(func() {
				<-start
				_ = r.core.SetLifetime(r.prod(), rec.ID, r.clock().Add(2*time.Hour))
			})
			wg.Go(func() {
				<-start
				_, _ = r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417)
			})
			wg.Go(func() {
				<-start
				if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
					records.EndDestroyed); err != nil {
					t.Error(err)
				}
			})
			close(start)
			wg.Wait()
			if got := r.record(rec.ID); got.State != records.StateGone {
				t.Fatalf("after its destroy VM %d reads %s on disk", i, got.State)
			}
		}
	})
	t.Run("a tombstone the disk refused is written by the sweep", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		mend := breakStore(t, r, rec.ID)
		if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
			records.EndDestroyed); err == nil {
			t.Fatal("a destroy whose tombstone failed answered nil")
		}
		if left := r.left(); len(left) != 0 {
			t.Errorf("the end left %v", left)
		}
		// the number stays held until the disk says the slot was freed
		if n := r.core.slotsHeld(); n != 1 {
			t.Errorf("%d slot numbers held with the tombstone unwritten, want its one", n)
		}
		got, err := r.core.Get(r.prod(), rec.ID)
		if err != nil || got.State != records.StateGone || got.EndReason != records.EndDestroyed {
			t.Errorf("Get answers %s %s %v, want the tombstone", got.State, got.EndReason, err)
		}
		if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
			records.EndDestroyed); err != nil {
			t.Errorf("a second destroy answered %v", err)
		}
		if again := r.create(r.prod(), "k1", "2x2", time.Hour); again.State != records.StateGone {
			t.Errorf("a repeat create answered %s", again.State)
		}
		if list, _, err := r.core.List(r.prod(), nil, "", 10); err != nil || len(list) != 0 {
			t.Errorf("List holds %d records, %v", len(list), err)
		}
		r.core.Sweep()
		if !hasLine(r.core.Problems(), "tombstone "+rec.ID) {
			t.Errorf("no line for the unwritten tombstone: %v", r.core.Problems())
		}
		mend()
		r.core.Sweep()
		if disk := r.record(rec.ID); disk.State != records.StateGone ||
			disk.EndReason != records.EndDestroyed || disk.SlotFreedAt.IsZero() {
			t.Errorf("after the sweep the disk reads %+v", disk)
		}
		if n := r.core.slotsHeld(); n != 0 {
			t.Errorf("%d slot numbers held once the tombstone landed", n)
		}
		r.core.Sweep()
		if hasLine(r.core.Problems(), "tombstone") {
			t.Errorf("the line stays once written: %v", r.core.Problems())
		}
	})
}

func TestAFailedWriteKeepsNoChange(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	tok, err := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(tok)
	sum := sha256.Sum256(raw)
	mend := breakStore(t, r, rec.ID)
	if err := r.core.SetLifetime(r.prod(), rec.ID, r.clock().Add(3*time.Hour)); err == nil {
		t.Fatal("SetLifetime answered nil with the store broken")
	}
	if _, err := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 8080); err == nil {
		t.Fatal("OpenGate answered nil with the store broken")
	}
	mend()
	route, ok := r.core.Route(rec.ID)
	if !ok || route.TokenHash != hex.EncodeToString(sum[:]) || route.Port != 29417 {
		t.Errorf("the relay wants %+v, not the token the router holds", route)
	}
	r.advance(time.Hour)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State != records.StateGone ||
		got.EndReason != records.EndLifetime {
		t.Errorf("past the expiry the router knows the VM reads %s %s", got.State,
			got.EndReason)
	}
}

func TestPausedVMsKeepTheirPacketBaseline(t *testing.T) {
	t.Run("the tick's own replies wake nothing", func(t *testing.T) {
		r := newRig(t)
		rec := pausedVM(t, r)
		r.advance(30 * time.Second)
		r.mu.Lock()
		r.onSleep = func() {
			r.slots.mu.Lock()
			r.slots.inbound[rec.Slot]++
			r.slots.mu.Unlock()
		}
		r.mu.Unlock()
		r.core.Second()
		r.mu.Lock()
		r.onSleep = nil
		r.mu.Unlock()
		if !r.core.paused(rec.ID) {
			t.Fatalf("the quiet tick did not pause again: %v", r.steps())
		}
		r.advance(time.Second)
		r.clearLog()
		r.core.Second()
		if got := r.steps(); slices.Contains(got, "balloon 0") || !r.core.paused(rec.ID) {
			t.Errorf("a second with no new packet woke the VM: %v", got)
		}
	})
	t.Run("a packet during the pause wakes the VM", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.core.Sweep()
		r.advance(61 * time.Second)
		r.mu.Lock()
		r.onStep = func(name string) {
			if name == "pause" {
				r.slots.mu.Lock()
				r.slots.inbound[rec.Slot]++
				r.slots.mu.Unlock()
			}
		}
		r.mu.Unlock()
		r.core.Sweep()
		r.mu.Lock()
		r.onStep = nil
		r.mu.Unlock()
		r.clearLog()
		r.core.Second()
		if r.core.paused(rec.ID) {
			t.Errorf("a packet that came as the VM paused never woke it: %v", r.steps())
		}
	})
	t.Run("an adopted paused VM waits for a packet", func(t *testing.T) {
		r := newRig(t)
		rec := pausedVM(t, r)
		r.slots.mu.Lock()
		r.slots.inbound[rec.Slot] = 500
		r.slots.mu.Unlock()
		r.core.Close()
		c2 := r.newCore()
		if !c2.paused(rec.ID) {
			t.Fatal("the adopted VM is not held paused")
		}
		r.clearLog()
		r.advance(time.Second)
		c2.Second()
		if got := r.steps(); slices.Contains(got, "balloon 0") || !c2.paused(rec.ID) {
			t.Errorf("the first second after the restart woke the VM with no packet: %v", got)
		}
	})
}

func TestNoAdmissionBeforeTheFirstReading(t *testing.T) {
	r := newRig(t)
	r.core.Close()
	c := NewCore(r.deps)
	t.Cleanup(c.Close)
	c.EndRecovery()
	_, err := c.Create(context.Background(), r.prod(), req("k1", "canary", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
		t.Errorf("a create before the first sweep answered %v", err)
	}
	h := c.Host(r.prod(), testVersion)
	for _, s := range h.Sizes {
		if s.Admits {
			t.Errorf("size %s admits before the first sweep", s.Name)
		}
	}
	c.Sweep()
	if _, err := c.Create(context.Background(), r.prod(),
		req("k1", "canary", time.Hour)); err != nil {
		t.Errorf("a create after the first sweep answered %v", err)
	}
}

func TestReclaimIgnoresAnUnreadableGroup(t *testing.T) {
	r := newRig(t)
	a := r.create(r.prod(), "a", "canary", time.Hour)
	r.create(r.prod(), "b", "canary", time.Hour)
	// one VM's group reads no use, admission refuses, reclaim still sees MemAvailable
	r.cgroups.mu.Lock()
	r.cgroups.useErr[r.core.scopeOf(a.ID).Group().Path] = errors.New("memory.stat unreadable")
	r.cgroups.mu.Unlock()
	r.host.set(900, 0)
	r.core.Sweep()
	if _, err := r.core.Create(context.Background(), r.prod(),
		req("c", "canary", time.Hour)); codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
		t.Errorf("a create with a VM's use unread answered %v", err)
	}
	r.core.ReclaimStep()
	ended := 0
	all, _ := r.store.All()
	for _, rec := range all {
		if rec.EndReason == records.EndMemoryReclaim {
			ended++
		}
	}
	if ended != 1 {
		t.Errorf("reclaim under 1,024 MiB with one group unread ended %d VMs, want 1", ended)
	}
}

func TestCoreLinesClear(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.slots.mu.Lock()
	r.slots.readErr = errors.New("counters unreadable")
	r.slots.mu.Unlock()
	r.fail = "balloon 1536"
	r.core.Sweep()
	r.advance(61 * time.Second)
	r.core.Sweep()
	for _, want := range []string{"core counters " + rec.ID, "core balloon " + rec.ID} {
		if !hasLine(r.core.Problems(), want) {
			t.Errorf("no line %q in %v", want, r.core.Problems())
		}
	}
	// the counters read again, and the VM's end takes its balloon line
	r.fail = ""
	r.slots.mu.Lock()
	r.slots.readErr = nil
	r.slots.mu.Unlock()
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	r.core.Sweep()
	if lines := r.core.Problems(); hasLine(lines, "core") {
		t.Errorf("lines of an ended VM stay: %v", lines)
	}
	// a record left to recovery is a line until recovery ended it
	other := r.create(r.prod(), "k2", "canary", time.Hour)
	stale := r.record(other.ID)
	stale.HostBootID = "boot-0"
	if err := r.store.Put(stale); err != nil {
		t.Fatal(err)
	}
	r.core.Close()
	b := r.newCore()
	b.Sweep()
	if !hasLine(b.Problems(), "core adopt "+other.ID) {
		t.Errorf("no line for the record left to recovery: %v", b.Problems())
	}
	stale.State, stale.EndReason, stale.EndedAt = records.StateGone, records.EndDaemonLost,
		r.clock()
	if err := r.store.Put(stale); err != nil {
		t.Fatal(err)
	}
	b.Sweep()
	if hasLine(b.Problems(), "adopt") {
		t.Errorf("the line stays once recovery ended the record: %v", b.Problems())
	}
}

func TestUncordonKeepsAFailedDiskCordoned(t *testing.T) {
	r := newRig(t)
	r.facts.mu.Lock()
	r.facts.ioError = "I/O error, dev sdb, sector 8"
	r.facts.mu.Unlock()
	r.core.Sweep()
	r.core.Uncordon()
	if h := r.core.Host(r.prod(), testVersion); !h.Cordoned {
		t.Error("an uncordon cleared the cordon of a disk that still reads failed")
	}
	_, err := r.core.Create(context.Background(), r.prod(), req("k1", "canary", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
		t.Errorf("a create on a failed disk answered %v", err)
	}
	r.facts.mu.Lock()
	r.facts.ioError = ""
	r.facts.mu.Unlock()
	r.core.Uncordon()
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("a mended disk stays cordoned: %s", h.CordonReason)
	}
}

func TestCreateNeverExpiresPastDrainBy(t *testing.T) {
	r := newRig(t)
	drain := t0.Add(time.Hour)
	r.core.SetOperatorDrainBy(drain)
	// the create takes two minutes, its life fits drain_by from its admission alone
	r.mu.Lock()
	r.onStep = func(name string) {
		if name == "identity" {
			r.advance(2 * time.Minute)
		}
	}
	r.mu.Unlock()
	rec := r.create(r.prod(), "k1", "2x2", time.Hour-time.Minute)
	if rec.ExpiresAt.After(drain) {
		t.Errorf("a VM admitted to fit drain_by %v expires %v", drain, rec.ExpiresAt)
	}
	// with no drain_by the life counts from the end of the create
	r.core.SetOperatorDrainBy(time.Time{})
	other := r.create(r.prod(), "k2", "2x2", time.Hour)
	if !other.ExpiresAt.Equal(other.CreatedAt.Add(time.Hour)) {
		t.Errorf("created %v expires %v", other.CreatedAt, other.ExpiresAt)
	}
}

// setSilent makes the fake agent fail its pings, or answer them again
func (r *rig) setSilent(on bool) {
	r.agents.mu.Lock()
	defer r.agents.mu.Unlock()
	r.agents.silent = on
}

func TestARefusedRecordWriteIsWrittenLater(t *testing.T) {
	t.Run("a VM that answers again", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.setSilent(true)
		r.advance(31 * time.Second)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateDegraded {
			t.Fatalf("31 s of silence reads %s", got.State)
		}
		// the agent answers again in a sweep whose record write the disk refuses
		r.setSilent(false)
		mend := breakStore(t, r, rec.ID)
		r.advance(10 * time.Second)
		r.core.Touch(rec.ID)
		r.core.Sweep()
		if got, err := r.core.Get(r.prod(), rec.ID); err != nil ||
			got.State != records.StateRunning {
			t.Errorf("with the write refused Get answers %s %v, want running", got.State, err)
		}
		if !hasLine(r.core.Problems(), "core record "+rec.ID) {
			t.Errorf("no line for the unwritten record: %v", r.core.Problems())
		}
		mend()
		r.advance(10 * time.Second)
		r.core.Touch(rec.ID)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateRunning {
			t.Errorf("a sweep with the store mended left the disk %s", got.State)
		}
		if hasLine(r.core.Problems(), "core record") {
			t.Errorf("the line stays once written: %v", r.core.Problems())
		}
	})
	t.Run("a VM that went silent", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.setSilent(true)
		r.advance(21 * time.Second)
		r.core.Sweep()
		mend := breakStore(t, r, rec.ID)
		r.advance(10 * time.Second)
		r.core.Sweep()
		if got, err := r.core.Get(r.prod(), rec.ID); err != nil ||
			got.State != records.StateDegraded {
			t.Errorf("31 s of silence with the write refused reads %s %v", got.State, err)
		}
		mend()
		r.advance(10 * time.Second)
		r.core.Touch(rec.ID)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateDegraded {
			t.Errorf("a sweep with the store mended left the disk %s", got.State)
		}
	})
}

// pausedGuest is a guest that cannot answer while its VMM is paused, whatever the core believes
type pausedGuest struct {
	inner  AgentCaller
	mu     sync.Mutex
	paused bool
}

func (g *pausedGuest) Call(ctx context.Context, rec records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	g.mu.Lock()
	paused := g.paused
	g.mu.Unlock()
	if paused {
		return envelope.End{}, errors.New("no answer, the vCPUs are paused")
	}
	return g.inner.Call(ctx, rec, req, in, out)
}

// withPausedGuest makes the rig's guests follow their VMM's pauses and resumes
func withPausedGuest(r *rig) {
	g := &pausedGuest{inner: r.agents}
	r.deps.Agents = g
	r.core.Close()
	r.core = r.newCore()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onStep = func(name string) {
		if name == "pause" || name == "resume" {
			g.mu.Lock()
			g.paused = name == "pause"
			g.mu.Unlock()
		}
	}
}

func TestPauseWritesItsRecordFirst(t *testing.T) {
	t.Run("the record says paused before the VMM is", func(t *testing.T) {
		r := newRig(t)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.core.Sweep()
		r.advance(61 * time.Second)
		var atPause records.Record
		r.mu.Lock()
		r.onStep = func(name string) {
			if name == "pause" {
				atPause, _, _ = r.store.Get(rec.ID)
			}
		}
		r.mu.Unlock()
		r.core.Sweep()
		if !r.core.paused(rec.ID) {
			t.Fatalf("the idle VM did not pause: %v", r.steps())
		}
		if !atPause.Paused {
			t.Error("at the VMM's pause the disk read paused false")
		}
	})
	t.Run("a refused write leaves the VM running", func(t *testing.T) {
		r := newRig(t)
		withPausedGuest(r)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		r.core.Sweep()
		r.advance(61 * time.Second)
		mend := breakStore(t, r, rec.ID)
		r.clearLog()
		r.core.Sweep()
		mend()
		if got := r.steps(); slices.Contains(got, "pause") || r.core.paused(rec.ID) ||
			!slices.Contains(got, "balloon 0") {
			t.Fatalf("a pause whose record the disk refused did %v", got)
		}
		// the next sweep writes the owed record, the one after pauses, a restart keeps it healthy
		r.core.Sweep()
		r.core.Sweep()
		if !r.core.paused(rec.ID) || !r.record(rec.ID).Paused {
			t.Fatal("the idle VM did not pause once the store mended")
		}
		r.core.Close()
		c2 := r.newCore()
		for range 18 {
			r.advance(10 * time.Second)
			c2.Second()
			c2.Sweep()
		}
		if got, _ := c2.Get(r.prod(), rec.ID); got.State != records.StateRunning {
			t.Errorf("a healthy idle VM reads %s 3 min after a restart", got.State)
		}
	})
	t.Run("a restart between the record and the pause heals", func(t *testing.T) {
		r := newRig(t)
		withPausedGuest(r)
		rec := r.create(r.prod(), "k1", "2x2", time.Hour)
		// the record says paused, the VMM still runs, as a crash between the two leaves it
		stale := r.record(rec.ID)
		stale.Paused = true
		if err := r.store.Put(stale); err != nil {
			t.Fatal(err)
		}
		r.core.Close()
		c2 := r.newCore()
		if !c2.paused(rec.ID) {
			t.Fatal("the adopted VM is not held paused")
		}
		// the tick resumes the running VMM, which answers, then pauses the idle guest
		for range 18 {
			r.advance(10 * time.Second)
			c2.Second()
			c2.Sweep()
		}
		if got, _ := c2.Get(r.prod(), rec.ID); got.State != records.StateRunning {
			t.Errorf("a healthy VM held paused after a restart reads %s", got.State)
		}
		if err := c2.Wake(context.Background(), rec.ID); err != nil {
			t.Fatal(err)
		}
		if err := c2.agentCall(context.Background(), c2.live(rec.ID),
			agentwire.Request{Call: agentwire.CallPing}, pingWait); err != nil {
			t.Errorf("the woken VM's agent: %v", err)
		}
	})
}

func TestAnEndDuringThePauseKeepsItsTombstone(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	destroyed := make(chan error, 1)
	r.mu.Lock()
	r.onStep = func(name string) {
		if name != "pause" {
			return
		}
		r.mu.Lock()
		r.onStep = nil
		r.mu.Unlock()
		// the router's destroy lands while the VMM takes the pause
		go func() {
			destroyed <- r.core.Destroy(context.Background(), r.prod(), rec.ID,
				records.EndDestroyed)
		}()
		for {
			if got, ok, _ := r.core.stored(rec.ID); ok && got.State == records.StateGone {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	r.mu.Unlock()
	r.core.Sweep()
	if err := <-destroyed; err != nil {
		t.Fatal(err)
	}
	if got := r.record(rec.ID); got.State != records.StateGone || got.Paused {
		t.Errorf("the tombstone reads %s paused %v, want gone and not paused", got.State,
			got.Paused)
	}
}

func TestEscapeDuringTheCreateEndsItThroughTheCreate(t *testing.T) {
	r := newRig(t)
	cl := r.prod()
	id := records.VMID(cl.Identity.Name, cl.Identity.Deployment, "k1")
	r.mu.Lock()
	r.onStep = func(name string) {
		if name != "identity" {
			return
		}
		r.mu.Lock()
		r.onStep = nil
		r.mu.Unlock()
		// the agent caller finds the socket's peer is not the VMM during the create
		r.core.EscapeSuspected(id, errors.New("the socket's peer is not the VMM"))
	}
	r.mu.Unlock()
	q := req("k1", "2x2", time.Hour)
	q.Deployment = cl.Identity.Deployment
	rec, err := r.core.Create(context.Background(), cl, q)
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED {
		t.Errorf("a create the escape ended answered %s %v", rec.State, err)
	}
	if got := r.record(id); got.State != records.StateGone ||
		got.EndReason != records.EndVMMCrash {
		t.Errorf("the record reads %s %s, want gone vmm_crash", got.State, got.EndReason)
	}
	if left := r.left(); len(left) != 0 {
		t.Errorf("the escape's end left %v", left)
	}
	if n := r.core.slotsHeld(); n != 0 {
		t.Errorf("%d slot numbers stay held", n)
	}
	if h := r.core.Host(cl, testVersion); !h.Cordoned {
		t.Error("an escape left the host uncordoned")
	}
}

// TestRouteNeverWaitsOnTheVMM answers at once while an act holds the VMM, and none once it ends
func TestRouteNeverWaitsOnTheVMM(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	if _, err := r.core.OpenGate(context.Background(), r.prod(), rec.ID, 29417); err != nil {
		t.Fatal(err)
	}
	v := r.core.live(rec.ID)
	// an act on the VMM holds ops, as a pause's balloon wait does
	v.ops.Lock()
	routed := make(chan bool, 1)
	go func() {
		_, ok := r.core.Route(rec.ID)
		routed <- ok
	}()
	select {
	case ok := <-routed:
		if !ok {
			t.Error("no route to a running VM with a token")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the lookup waited on the VMM")
	}
	destroyed := make(chan error, 1)
	go func() {
		destroyed <- r.core.Destroy(context.Background(), r.prod(), rec.ID, records.EndDestroyed)
	}()
	for {
		if got, ok, _ := r.core.stored(rec.ID); ok && got.State == records.StateGone {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, ok := r.core.Route(rec.ID); ok {
		t.Error("Route answered a VM whose end began")
	}
	v.ops.Unlock()
	if err := <-destroyed; err != nil {
		t.Fatal(err)
	}
}

func TestAFailedTeardownHoldsItsSlotAndSaysSo(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Minute)
	r.slots.setStuck(true)
	r.advance(2 * time.Minute)
	r.core.Sweep()
	got := r.record(rec.ID)
	if got.State != records.StateGone || got.EndReason != records.EndLifetime {
		t.Fatalf("the VM reads %s %s past its expiry", got.State, got.EndReason)
	}
	if !got.SlotFreedAt.IsZero() {
		t.Error("the tombstone says the slot was freed while its netns stays")
	}
	r.core.mu.Lock()
	held := r.core.held[rec.Slot]
	r.core.mu.Unlock()
	if !held || !hasLine(r.core.Problems(), "core teardown bn0-") {
		t.Errorf("slot held %v, lines %v, want the number held and a line", held,
			r.core.Problems())
	}
	// traffic from the slot is still the ended VM's, and a create takes another number
	lo, _ := netslot.PortBlock(rec.Slot, r.cfg.Admission.MaxVMs)
	if id, ok, err := r.core.Whois(lo+5, r.clock()); err != nil || !ok || id != rec.ID {
		t.Errorf("whois names %q %v %v, want the ended VM", id, ok, err)
	}
	if other := r.create(r.prod(), "k2", "2x2", time.Hour); other.Slot == rec.Slot {
		t.Errorf("a create took the held slot %d", other.Slot)
	}
	// a later sweep finishes the teardown, frees the number and says when
	r.slots.setStuck(false)
	r.advance(10 * time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.SlotFreedAt.IsZero() {
		t.Error("the finished teardown wrote no slot_freed_at")
	}
	r.core.mu.Lock()
	held = r.core.held[rec.Slot]
	r.core.mu.Unlock()
	if held || hasLine(r.core.Problems(), "core teardown") {
		t.Errorf("slot held %v, lines %v, after the teardown finished", held, r.core.Problems())
	}
	if left := r.left(); left["netns"] != 1 {
		t.Errorf("left %v, want the other VM's netns alone", left)
	}
}

func TestAVolumeLeftSaysSoUntilDeleted(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.disks.mu.Lock()
	r.disks.busy = deleteTries + 1
	r.disks.mu.Unlock()
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err == nil {
		t.Fatal("a destroy whose volume stayed answered nil")
	}
	r.core.Sweep()
	line := fmt.Sprintf("core volume %d", rec.ThinID)
	if !hasLine(r.core.Problems(), line) {
		t.Errorf("no line %q in %v", line, r.core.Problems())
	}
	r.core.Sweep()
	if hasLine(r.core.Problems(), "core volume") || r.left()["volume"] != 0 {
		t.Errorf("lines %v, left %v, after the delete went through", r.core.Problems(),
			r.left())
	}
}

func TestAnEndingVMNeverReadsLive(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	v := r.core.live(rec.ID)
	mend := breakStore(t, r, rec.ID)
	defer mend()
	// both tombstone writes fail, and the second waits once the core let go of the VM
	locked := false
	r.mu.Lock()
	r.onStep = func(name string) {
		if name == "kill" && !locked {
			locked = true
			v.putMu.Lock()
		}
	}
	r.mu.Unlock()
	destroyed := make(chan error, 1)
	go func() {
		destroyed <- r.core.Destroy(context.Background(), r.prod(), rec.ID, records.EndDestroyed)
	}()
	for r.core.live(rec.ID) != nil {
		time.Sleep(time.Millisecond)
	}
	got, err := r.core.Get(r.prod(), rec.ID)
	if err != nil || got.State != records.StateGone {
		t.Errorf("between the end and its tombstone Get answers %s %v", got.State, err)
	}
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Errorf("a second destroy answered %v", err)
	}
	v.putMu.Unlock()
	<-destroyed
}

func TestAdoptOnAHeldSlotClosesItsPipes(t *testing.T) {
	r := newRig(t)
	a := r.create(r.prod(), "a", "2x2", time.Hour)
	// a record naming a's slot, as a stale copy would, is refused and keeps nothing open
	b := r.record(a.ID)
	b.Key = "b"
	b.ID = records.VMID(b.Client, b.Deployment, b.Key)
	if err := r.core.Adopt(b); err == nil {
		t.Fatal("an adoption on a held slot answered nil")
	}
	r.jails.mu.Lock()
	files := slices.Clone(r.jails.reopened)
	r.jails.mu.Unlock()
	if len(files) != 2 {
		t.Fatalf("the adoption reopened %d pipes, want 2", len(files))
	}
	for _, f := range files {
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Errorf("a pipe of the refused adoption stays open: %v", err)
		}
	}
}

func TestHostCountsAPendingTombstoneAsGone(t *testing.T) {
	r := newRig(t)
	dev := r.identity("dev-client")
	rec := r.create(dev, "d1", "canary", time.Hour)
	s := NewServer(Deps{Cfg: r.cfg, Records: r.store, VMs: r.core})
	if n, err := s.live(dev); err != nil || n != 1 {
		t.Fatalf("dev-client holds %d VMs, %v, want 1", n, err)
	}
	mend := breakStore(t, r, rec.ID)
	defer mend()
	if err := r.core.Destroy(context.Background(), dev, rec.ID,
		records.EndDestroyed); err == nil {
		t.Fatal("a destroy whose tombstone failed answered nil")
	}
	if n, err := s.live(dev); err != nil || n != 0 {
		t.Errorf("with its tombstone unwritten dev-client holds %d VMs, %v, want 0", n, err)
	}
}
