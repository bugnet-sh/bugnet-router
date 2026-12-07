package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// tue4 is the window after t0, Tuesday 8 December 2026 at 4 hours UTC
var tue4 = time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC)

// setFacts changes the fake facts under their lock
func (r *rig) setFacts(f func(*fakeFacts)) {
	r.facts.mu.Lock()
	defer r.facts.mu.Unlock()
	f(r.facts)
}

// reboots counts the reboots the core asked for
func (r *rig) reboots() int {
	n := 0
	for _, s := range r.steps() {
		if s == "reboot" {
			n++
		}
	}
	return n
}

// waitReboots waits for the core to have asked for n reboots, from a run the sweep started
func (r *rig) waitReboots(n int) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for r.reboots() < n && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := r.reboots(); got != n {
		r.t.Fatalf("the core asked for %d reboots, want %d", got, n)
	}
}

// toWindow makes the production VMs that run at the window, announces it with a fix, reaches it
func (r *rig) toWindow(keys ...string) []records.Record {
	var made []records.Record
	// a VM made before the fix was known may live past the window, so these are the ones it ends
	for _, k := range keys {
		made = append(made, r.create(r.prod(), k, "canary", 24*time.Hour))
	}
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	if got := r.core.DrainBy(); !got.Equal(tue4) {
		r.t.Fatalf("drain_by %v, want %v", got, tue4)
	}
	r.advance(tue4.Sub(r.clock()))
	return made
}

// onPoll runs f at each look the window takes while it waits, a second of the clock apart
func (r *rig) onPoll(f func(n int)) {
	// a run the sweep started and an idle pause may both wait at once
	var n atomic.Int64
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onSleep = func() {
		at := n.Add(1)
		r.advance(time.Second)
		if f != nil {
			f(int(at))
		}
	}
}

func TestCoreDrainByIsTheWindow(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	if got := r.core.DrainBy(); !got.Equal(tue4) {
		t.Fatalf("pending at monday 16:00, drain_by %v, want %v", got, tue4)
	}
	if h := r.core.Host(r.prod(), testVersion); !h.DrainBy.AsTime().Equal(tue4) {
		t.Errorf("Host drain_by %v, want %v", h.DrainBy.AsTime(), tue4)
	}
	// a start whose paid time crosses the window is refused, one that ends before it is made
	_, err := r.core.Create(ctx, r.prod(), req("long", "2x2", 13*time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM {
		t.Errorf("a life past the window answered %v", err)
	}
	r.create(r.prod(), "short", "2x2", 11*time.Hour)

	// a fix that arrives on tuesday an hour after the window takes the tuesday after
	r2 := newRig(t)
	r2.advance(13 * time.Hour)
	r2.core.Sweep()
	if got := r2.core.DrainBy(); !got.IsZero() {
		t.Fatalf("nothing pending reads drain_by %v", got)
	}
	r2.setFacts(func(f *fakeFacts) { f.reboot = true })
	r2.core.Sweep()
	if got, want := r2.core.DrainBy(), tue4.AddDate(0, 0, 7); !got.Equal(want) {
		t.Errorf("pending on tuesday at 05:00, drain_by %v, want %v", got, want)
	}
	if h := r2.core.Host(r2.prod(), testVersion); h.Cordoned {
		t.Errorf("a fix after the window cordons: %q", h.CordonReason)
	}
}

func TestEveryCreateSetsFCVersion(t *testing.T) {
	r := newRig(t)
	r.core.FillPool()
	pool := waitPool(t, r.core)
	pooled := r.create(r.prod(), "pooled", "2x2", time.Hour)
	if pooled.Slot != pool["2x2"][0].n {
		t.Fatalf("the create took slot %d, not the pooled %d", pooled.Slot, pool["2x2"][0].n)
	}
	recs := []records.Record{pooled,
		r.create(r.prod(), "built", "2x2", time.Hour),
		r.create(r.identity("dev-client"), "dev", "canary", time.Hour),
		r.create(r.identity("lab"), "lab", "canary", time.Hour)}
	for _, rec := range recs {
		if rec.FCVersion != "1.18.0" {
			t.Errorf("%s answers fc_version %q, want 1.18.0", rec.Key, rec.FCVersion)
		}
		if got := r.record(rec.ID).FCVersion; got != "1.18.0" {
			t.Errorf("%s's record on disk reads fc_version %q", rec.Key, got)
		}
	}
	// a create that failed leaves its version on its tombstone too
	r.fail = "load"
	if _, err := r.core.Create(context.Background(), r.prod(), req("bad", "canary",
		time.Hour)); err == nil {
		t.Fatal("a failed load made a VM")
	}
	r.fail = ""
	if got := r.record(records.VMID(SelfClient, MainDeployment, "bad")); got.FCVersion != "1.18.0" {
		t.Errorf("the failed create's tombstone reads fc_version %q", got.FCVersion)
	}
}

func TestNoCreateWithAnUnreadFCVersion(t *testing.T) {
	for _, v := range []string{"", "Firecracker main", "1.18"} {
		r := newRig(t)
		r.core.Close()
		r.deps.FCVersion = v
		r.core = r.newCore()
		h := r.core.Host(r.prod(), testVersion)
		if !h.Cordoned || !strings.Contains(h.CordonReason, "Firecracker") {
			t.Errorf("a core reading Firecracker %q is cordoned %v %q", v, h.Cordoned,
				h.CordonReason)
		}
		_, err := r.core.Create(context.Background(), r.prod(), req("k", "canary", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
			t.Errorf("a core reading Firecracker %q answered a create %v", v, err)
		}
		r.core.Uncordon()
		if h := r.core.Host(r.prod(), testVersion); !h.Cordoned {
			t.Errorf("an uncordon opened a core reading Firecracker %q", v)
		}
	}
}

func TestPendingFalseAfterARebootOnTheShippedVersion(t *testing.T) {
	r := newRig(t)
	old := r.create(r.prod(), "old", "canary", 2*time.Hour)
	// ship-host shipped 1.18.1 and fc-security marked it, both files padded as a hand writes them
	r.setFacts(func(f *fakeFacts) { f.shipped, f.security = "1.18.1\n", " v1.18.1\n" })
	r.core.Sweep()
	if got := r.core.DrainBy(); !got.Equal(tue4) {
		t.Fatalf("a VM on 1.18.0 under a shipped 1.18.1 leaves drain_by %v, want %v", got, tue4)
	}
	// the reboot, then a core that reads the shipped binary as firecracker --version prints it
	r.core.Close()
	r.setFacts(func(f *fakeFacts) { f.boot = "boot-2" })
	r.deps.FCVersion = "Firecracker v1.18.1\n"
	r.core = r.newCore()
	if v := r.core.live(old.ID); v != nil {
		t.Fatal("the core took on a VM of the boot before")
	}
	fresh := r.create(r.prod(), "new", "canary", 2*time.Hour)
	if fresh.FCVersion != "1.18.1" {
		t.Fatalf("the new VM reads fc_version %q", fresh.FCVersion)
	}
	r.core.Sweep()
	if got := r.core.DrainBy(); !got.IsZero() {
		t.Errorf("every live VM on the shipped version leaves drain_by %v", got)
	}
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("every live VM on the shipped version cordons: %q", h.CordonReason)
	}
	// the window's run finds nothing to do and the server stays up
	lines, err := r.core.RunWindow(context.Background(), false)
	if err != nil || r.reboots() != 0 || !hasLine(lines, "nothing is pending") {
		t.Errorf("the window ran %v, %v with %d reboots", lines, err, r.reboots())
	}
}

func TestLateTimerStillCordons(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	// the window passes and its timer has not run
	r.advance(tue4.Sub(t0) + 5*time.Second)
	r.core.Sweep()
	for range 3 {
		h := r.core.Host(r.prod(), testVersion)
		if !h.Cordoned || h.CordonReason != "window" {
			t.Fatalf("past the window with a fix pending the core reads cordoned %v %q",
				h.Cordoned, h.CordonReason)
		}
		_, err := r.core.Create(ctx, r.prod(), req("k", "canary", time.Hour))
		if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
			t.Errorf("a create past the window answered %v", err)
		}
		r.advance(10 * time.Minute)
		r.core.Sweep()
	}
	if !hasLine(r.core.Problems(), "cordoned: window") {
		t.Errorf("no cordon line in %v", r.core.Problems())
	}
	// past its grace the sweep ran the window itself, no production VM being live
	r.waitReboots(1)
	lines, err := r.core.RunWindow(ctx, false)
	if err != nil || r.reboots() != 1 || !hasLine(lines, "runs already") {
		t.Errorf("the late timer's run gave %v, %v with %d reboots", lines, err, r.reboots())
	}

	// a fix that is gone lifts the sweep's cordon, and an uncordon lifts it while one pends
	r2 := newRig(t)
	r2.setFacts(func(f *fakeFacts) { f.reboot = true })
	r2.core.Sweep()
	r2.advance(tue4.Sub(t0) + 5*time.Second)
	r2.core.Sweep()
	r2.setFacts(func(f *fakeFacts) { f.reboot = false })
	r2.core.Sweep()
	if h := r2.core.Host(r2.prod(), testVersion); h.Cordoned || h.DrainBy != nil {
		t.Errorf("with the fix gone the core reads cordoned %v %q drain_by %v", h.Cordoned,
			h.CordonReason, h.DrainBy)
	}
	r2.setFacts(func(f *fakeFacts) { f.reboot = true })
	r2.core.Sweep()
	r2.advance(7 * 24 * time.Hour)
	r2.core.Sweep()
	if h := r2.core.Host(r2.prod(), testVersion); h.CordonReason != "window" {
		t.Fatalf("a week later the window's cordon reads %q", h.CordonReason)
	}
	r2.core.Uncordon()
	r2.core.Sweep()
	h := r2.core.Host(r2.prod(), testVersion)
	if h.Cordoned || !h.DrainBy.AsTime().Equal(tue4.AddDate(0, 0, 14)) {
		t.Errorf("after an uncordon the core reads cordoned %v %q drain_by %v, want %v",
			h.Cordoned, h.CordonReason, h.DrainBy.AsTime(), tue4.AddDate(0, 0, 14))
	}
}

func TestWindowRunSkipsWithNothingPending(t *testing.T) {
	r := newRig(t)
	r.create(r.prod(), "p", "canary", time.Hour)
	lines, err := r.core.RunWindow(context.Background(), false)
	if err != nil || !hasLine(lines, "nothing is pending") {
		t.Errorf("the window ran %v, %v", lines, err)
	}
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned || r.reboots() != 0 {
		t.Errorf("a skipped window cordoned %v or rebooted %d times", h.Cordoned, r.reboots())
	}
}

func TestWindowWaitsForProductionVMs(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	lab := r.create(r.identity("lab"), "l", "canary", 24*time.Hour)
	dev := r.create(r.identity("dev-client"), "d", "canary", 24*time.Hour)
	p := r.toWindow("p")[0]
	looks := 0
	r.onPoll(func(n int) {
		looks = n
		if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" {
			t.Errorf("while the window waits the core reads cordoned %v %q", h.Cordoned,
				h.CordonReason)
		}
		if r.reboots() != 0 {
			t.Error("the window rebooted while a production VM was live")
		}
		// the router's self_window job ends the production VM on the fifth look
		if n == 5 {
			if err := r.core.Destroy(ctx, r.prod(), p.ID, records.EndDestroyed); err != nil {
				t.Error(err)
			}
		}
	})
	lines, err := r.core.RunWindow(ctx, false)
	if err != nil || r.reboots() != 1 {
		t.Fatalf("the window gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	if looks != 5 {
		t.Errorf("the window looked %d times, want a reboot once the fifth look ended the VM",
			looks)
	}
	if !hasLine(lines, "no production VM is live") || !hasLine(lines, "rebooting") {
		t.Errorf("the window said %v", lines)
	}
	// lab and dev VMs never hold the window, the reboot ends them
	for _, id := range []string{lab.ID, dev.ID} {
		if r.core.live(id) == nil {
			t.Errorf("the window ended %s itself", id)
		}
	}
	// the cordon stands after the reboot call, though nothing is pending any more
	r.mu.Lock()
	r.onSleep = nil
	r.mu.Unlock()
	r.setFacts(func(f *fakeFacts) { f.reboot = false })
	r.core.Sweep()
	if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" {
		t.Errorf("after the reboot call the core reads cordoned %v %q", h.Cordoned,
			h.CordonReason)
	}
}

func TestWindowRebootsAfterMaxWait(t *testing.T) {
	r := newRig(t)
	p := r.toWindow("p")[0]
	looks := 0
	r.onPoll(func(n int) { looks = n })
	start := r.clock()
	lines, err := r.core.RunWindow(context.Background(), false)
	if err != nil || r.reboots() != 1 {
		t.Fatalf("the window gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	if waited := r.clock().Sub(start); waited != r.cfg.Window.MaxWait || looks != 600 {
		t.Errorf("the window waited %v over %d looks, want max_wait %v", waited, looks,
			r.cfg.Window.MaxWait)
	}
	if !hasLine(lines, "1 production VM is still live") {
		t.Errorf("the window said %v", lines)
	}
	if r.core.live(p.ID) == nil {
		t.Error("the window ended the production VM itself, the reboot ends it")
	}
}

func TestWindowNowActsWithNothingPending(t *testing.T) {
	r := newRig(t)
	r.onPoll(nil)
	lines, err := r.core.RunWindow(context.Background(), true)
	if err != nil || r.reboots() != 1 || !hasLine(lines, "rebooting") {
		t.Errorf("window now gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" {
		t.Errorf("window now leaves cordoned %v %q", h.Cordoned, h.CordonReason)
	}
	// a reboot that never came is lifted by an uncordon, after which a window runs again
	r.core.Uncordon()
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("an uncordon after the reboot call leaves %q", h.CordonReason)
	}
	if _, err := r.core.RunWindow(context.Background(), true); err != nil || r.reboots() != 2 {
		t.Errorf("a window after the uncordon gave %v with %d reboots", err, r.reboots())
	}
}

func TestUncordonCallsOffTheWindow(t *testing.T) {
	r := newRig(t)
	r.toWindow("p")
	r.onPoll(func(n int) {
		if n == 3 {
			r.core.Uncordon()
		}
	})
	lines, err := r.core.RunWindow(context.Background(), false)
	if err != nil || r.reboots() != 0 || !hasLine(lines, "called off") {
		t.Errorf("an uncordoned window gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	// the passed window is cleared, so the sweep announces the one after it
	r.core.Sweep()
	next := tue4.AddDate(0, 0, 7)
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned || !h.DrainBy.AsTime().Equal(next) {
		t.Errorf("after the call-off the core reads cordoned %v %q drain_by %v, want %v",
			h.Cordoned, h.CordonReason, h.DrainBy.AsTime(), next)
	}
	// a window may run again once the first is called off
	r.onPoll(nil)
	if _, err := r.core.RunWindow(context.Background(), true); err != nil || r.reboots() != 1 {
		t.Errorf("a second window gave %v with %d reboots", err, r.reboots())
	}
}

func TestWindowRunsOnce(t *testing.T) {
	r := newRig(t)
	p := r.toWindow("p")[0]
	var second error
	r.onPoll(func(n int) {
		if n == 2 {
			_, second = r.core.RunWindow(context.Background(), true)
			_ = r.core.Destroy(context.Background(), r.prod(), p.ID, records.EndDestroyed)
		}
	})
	if _, err := r.core.RunWindow(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if second == nil || !strings.Contains(second.Error(), "runs already") {
		t.Errorf("a second window while one waits gave %v", second)
	}
	if r.reboots() != 1 {
		t.Errorf("two windows rebooted %d times", r.reboots())
	}
}

func TestWindowRebootFailureKeepsTheCordon(t *testing.T) {
	r := newRig(t)
	r.toWindow()
	r.onPoll(nil)
	r.fail = "reboot"
	_, err := r.core.RunWindow(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "reboot") {
		t.Fatalf("a failed reboot gave %v", err)
	}
	r.fail = ""
	// the fix still pends, so sales stay shut and the cordon line pages a person
	r.core.Sweep()
	if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" ||
		!hasLine(r.core.Problems(), "cordoned: window") {
		t.Errorf("after a failed reboot the core reads %v %q, lines %v", h.Cordoned,
			h.CordonReason, r.core.Problems())
	}
	// the sweep tries no reboot of its own past the grace, the person the line pages does
	r.advance(2 * windowGrace)
	r.core.Sweep()
	time.Sleep(20 * time.Millisecond)
	if r.reboots() != 1 {
		t.Errorf("after a failed reboot the sweep asked for %d reboots", r.reboots())
	}
	r.setFacts(func(f *fakeFacts) { f.reboot = false })
	r.core.Sweep()
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("with the fix gone the cordon stays %q", h.CordonReason)
	}
}

func TestWindowWithNoRebootFails(t *testing.T) {
	r := newRig(t)
	r.core.Close()
	r.deps.Reboot = nil
	r.core = r.newCore()
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	if _, err := r.core.RunWindow(context.Background(), true); err == nil {
		t.Error("a core with no reboot ran a window")
	}
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("a window that cannot reboot cordoned %q", h.CordonReason)
	}
}

func TestWindowEndsWithItsCall(t *testing.T) {
	r := newRig(t)
	r.toWindow("p")
	ctx, cancel := context.WithCancel(context.Background())
	r.onPoll(func(n int) {
		if n == 3 {
			cancel()
		}
	})
	if _, err := r.core.RunWindow(ctx, false); !errors.Is(err, context.Canceled) {
		t.Errorf("a window whose call ended gave %v", err)
	}
	if r.reboots() != 0 {
		t.Error("a window whose call ended rebooted")
	}
	// the cordon stands, and past the grace the sweep runs the window its caller left
	if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" {
		t.Errorf("a window whose call ended leaves cordoned %v %q", h.Cordoned, h.CordonReason)
	}
	r.advance(windowGrace)
	r.core.Sweep()
	r.waitReboots(1)
}

func TestReleaseCheckLines(t *testing.T) {
	cases := map[string]struct {
		set  func(f *fakeFacts)
		want string
	}{
		"a newer release": {func(f *fakeFacts) {
			f.release = window.Release{Latest: "v1.18.1", SeenAt: t0}
		}, "Firecracker v1.18.1 is out, v1.18.0 is shipped"},
		"an unreadable release": {func(f *fakeFacts) {
			f.releaseErr = fmt.Errorf("open fc-release.json: no such file or directory")
		}, "Firecracker release check unreadable"},
		"a stale release": {func(f *fakeFacts) {
			f.release = window.Release{Latest: "v1.18.0", SeenAt: t0.Add(-16 * 24 * time.Hour)}
		}, "Firecracker release check last ran 2026-11-21T16:00:00Z"},
		"an unreadable fc-shipped": {func(f *fakeFacts) {
			f.shippedErr = fmt.Errorf("fc-shipped holds \"main\"")
		}, "fc-shipped unreadable"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.core.Sweep()
			if hasLine(r.core.Problems(), "Firecracker") || hasLine(r.core.Problems(), "fc-") {
				t.Fatalf("a healthy host reads %v", r.core.Problems())
			}
			r.setFacts(c.set)
			r.core.Sweep()
			if !hasLine(r.core.Problems(), c.want) {
				t.Errorf("no line %q in %v", c.want, r.core.Problems())
			}
		})
	}
	// a padded fc-shipped equal to the release and the binary raises no line
	r := newRig(t)
	r.core.Close()
	r.deps.FCVersion = "Firecracker v1.18.1\n"
	r.core = r.newCore()
	r.setFacts(func(f *fakeFacts) {
		f.release = window.Release{Latest: "v1.18.1", SeenAt: t0}
		f.shipped = "  v1.18.1\n"
	})
	r.core.Sweep()
	if lines := r.core.Problems(); slices.ContainsFunc(lines, func(l string) bool {
		return strings.Contains(l, "Firecracker") || strings.Contains(l, "fc-shipped")
	}) {
		t.Errorf("a padded fc-shipped equal to the release reads %v", lines)
	}
}

func TestSystemRebootAsksSystemd(t *testing.T) {
	dir := t.TempDir()
	args := filepath.Join(dir, "args")
	fake := func(body string) {
		p := filepath.Join(dir, "systemctl")
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	old := systemctl
	systemctl = filepath.Join(dir, "systemctl")
	t.Cleanup(func() { systemctl = old })
	fake(`echo "$@" > ` + args)
	if err := SystemReboot(); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(args); err != nil || string(b) != "reboot\n" {
		t.Errorf("systemctl ran with %q, %v", b, err)
	}
	fake("echo 'Access denied' >&2; exit 1")
	if err := SystemReboot(); err == nil || !strings.Contains(err.Error(), "Access denied") {
		t.Errorf("a refused reboot gave %v", err)
	}
}

func TestRestartKeepsThePassedWindow(t *testing.T) {
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	// the core goes down before the window and is back 30 s past it, the timer's call lost
	r.core.Close()
	r.advance(tue4.Sub(t0) + 30*time.Second)
	r.core = r.newCore()
	h := r.core.Host(r.prod(), testVersion)
	if !h.Cordoned || h.CordonReason != "window" || h.Sizes[0].Admits {
		t.Fatalf("a restart past the window reads cordoned %v %q admits %v", h.Cordoned,
			h.CordonReason, h.Sizes[0].Admits)
	}
	_, err := r.core.Create(context.Background(), r.prod(), req("after", "canary", 24*time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
		t.Errorf("a create after the restart answered %v", err)
	}
	r.core.Sweep()
	time.Sleep(20 * time.Millisecond)
	if r.reboots() != 0 {
		t.Fatal("the sweep ran the window within its grace, before the timer could")
	}
	// past the grace the sweep runs the missed window, no production VM being live
	r.advance(windowGrace)
	r.core.Sweep()
	r.waitReboots(1)

	// a new boot clears the window's value and its cordon
	r.core.Close()
	r.setFacts(func(f *fakeFacts) { f.boot = "boot-2" })
	r.core = r.newCore()
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned || h.DrainBy != nil {
		t.Errorf("a new boot reads cordoned %v %q drain_by %v", h.Cordoned, h.CordonReason,
			h.DrainBy)
	}
}

func TestRestartMidWindowRunsItAgain(t *testing.T) {
	r := newRig(t)
	p := r.toWindow("p")[0]
	ctx, cancel := context.WithCancel(context.Background())
	r.onPoll(func(n int) {
		if n == 3 {
			cancel()
		}
	})
	if _, err := r.core.RunWindow(ctx, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("a window whose core went down gave %v", err)
	}
	// the core restarts in the same boot and takes on the production VM
	r.core.Close()
	r.core = r.newCore()
	if r.core.live(p.ID) == nil {
		t.Fatal("the restarted core did not take on the production VM")
	}
	if h := r.core.Host(r.prod(), testVersion); h.CordonReason != "window" {
		t.Fatalf("a restart mid-window reads cordoned %v %q", h.Cordoned, h.CordonReason)
	}
	r.advance(windowGrace)
	r.core.Sweep()
	// the run the sweep started waits max_wait for the VM, the look hook moving the clock
	r.waitReboots(1)
	if r.core.live(p.ID) == nil {
		t.Error("the window ended the production VM itself, the reboot ends it")
	}
}

func TestMissedSecurityWindowIsALine(t *testing.T) {
	r := newRig(t)
	lab := r.create(r.identity("lab"), "old", "canary", 24*time.Hour)
	r.setFacts(func(f *fakeFacts) {
		f.shipped, f.security = "1.18.1", "1.18.1"
		f.release = window.Release{Latest: "v1.18.1", SeenAt: t0}
	})
	r.core.Sweep()
	want := "Firecracker v1.18.1 is a security fix, VMs live on an older one: 1"
	if !r.core.DrainBy().Equal(tue4) || !hasLine(r.core.Problems(), want) {
		t.Fatalf("a pending security fix reads drain_by %v and %q", r.core.DrainBy(),
			r.core.Problems())
	}
	r.core.Close()
	r.advance(tue4.Sub(t0) + 30*time.Second)
	r.core = r.newCore()
	if r.core.live(lab.ID) == nil {
		t.Fatal("the restarted core did not take on the lab VM")
	}
	r.core.Sweep()
	h := r.core.Host(r.prod(), testVersion)
	if h.CordonReason != "window" || !hasLine(r.core.Problems(), want) {
		t.Errorf("a missed security window reads cordoned %v %q, lines %q", h.Cordoned,
			h.CordonReason, r.core.Problems())
	}
}

func TestWindowCordonsAtItsTime(t *testing.T) {
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.advance(tue4.Sub(t0) - 3*time.Second)
	r.core.Sweep()
	// a second past the window, before the next sweep and before the timer's call
	r.advance(4 * time.Second)
	_, err := r.core.Create(context.Background(), r.prod(), req("gap", "canary", 24*time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
		t.Errorf("a create a second past the window answered %v", err)
	}
	// the router's read of the host in the same second shows the window's cordon
	r2 := newRig(t)
	r2.setFacts(func(f *fakeFacts) { f.reboot = true })
	r2.advance(tue4.Sub(t0) - 3*time.Second)
	r2.core.Sweep()
	r2.advance(4 * time.Second)
	h := r2.core.Host(r2.prod(), testVersion)
	if !h.Cordoned || h.CordonReason != "window" || h.Sizes[0].Admits {
		t.Errorf("at the window the core reads cordoned %v %q admits %v", h.Cordoned,
			h.CordonReason, h.Sizes[0].Admits)
	}
}

func TestUnreadFactsArePending(t *testing.T) {
	cases := map[string]func(f *fakeFacts){
		"the reboot flag":   func(f *fakeFacts) { f.rebootErr = errors.New("permission denied") },
		"the security mark": func(f *fakeFacts) { f.securityErr = errors.New("fc-shipped gone") },
	}
	for name, set := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.setFacts(set)
			r.core.Sweep()
			if got := r.core.DrainBy(); !got.Equal(tue4) {
				t.Fatalf("an unread %s leaves drain_by %v, want %v", name, got, tue4)
			}
			r.advance(tue4.Sub(t0))
			r.onPoll(nil)
			lines, err := r.core.RunWindow(context.Background(), false)
			if err != nil || r.reboots() != 1 {
				t.Errorf("an unread %s ran the window %v, %v with %d reboots", name, lines, err,
					r.reboots())
			}
		})
	}
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.securityErr = errors.New("fc-shipped gone") })
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "fc-security unreadable: fc-shipped gone") {
		t.Errorf("an unread mark has no line in %q", r.core.Problems())
	}
}

func TestWindowRunActsOnlyAtTheWindow(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	// a fix with no sweep yet has no window, so a start of the window unit does nothing
	lines, err := r.core.RunWindow(ctx, false)
	if err != nil || r.reboots() != 0 || !hasLine(lines, "no window is announced") {
		t.Errorf("a run with no window announced gave %v, %v with %d reboots", lines, err,
			r.reboots())
	}
	r.core.Sweep()
	p := r.create(r.prod(), "p", "canary", 11*time.Hour)
	// the look hook moves the clock, so a run that wrongly waits ends at max_wait
	r.onPoll(nil)
	lines, err = r.core.RunWindow(ctx, false)
	if err != nil || r.reboots() != 0 ||
		!hasLine(lines, "pending for the window at 2026-12-08T04:00:00Z") {
		t.Errorf("a run on monday gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned || r.core.live(p.ID) == nil {
		t.Errorf("a run on monday cordoned %v %q or ended the VM", h.Cordoned, h.CordonReason)
	}
	// window now still acts at once
	if _, err := r.core.RunWindow(ctx, true); err != nil || r.reboots() != 1 {
		t.Errorf("window now gave %v with %d reboots", err, r.reboots())
	}
}

func TestCoreOnAnOlderFirecrackerIsALine(t *testing.T) {
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) {
		f.shipped, f.release = "1.18.1\n", window.Release{Latest: "v1.18.1", SeenAt: t0}
	})
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "Firecracker v1.18.0 runs, v1.18.1 is shipped") {
		t.Errorf("a core on 1.18.0 under a shipped 1.18.1 reads %q", r.core.Problems())
	}
	r.setFacts(func(f *fakeFacts) { f.shipped = "1.18.0" })
	r.core.Sweep()
	if hasLine(r.core.Problems(), " runs, ") {
		t.Errorf("a core on the shipped version reads %q", r.core.Problems())
	}
}

func TestUncordonStopsTheOldRun(t *testing.T) {
	r := newRig(t)
	r.toWindow("p")
	r.onPoll(func(n int) {
		if n == 3 {
			// an uncordon, then a new window starts before the old one looks again
			r.core.Uncordon()
			r.core.mu.Lock()
			r.core.startWindowLocked()
			r.core.mu.Unlock()
		}
	})
	lines, err := r.core.RunWindow(context.Background(), false)
	if err != nil || r.reboots() != 0 || !hasLine(lines, "called off") {
		t.Errorf("the old run gave %v, %v with %d reboots", lines, err, r.reboots())
	}
	r.core.mu.Lock()
	runs, held := r.core.windowRuns, r.core.cordons[cordonWindow] != ""
	r.core.mu.Unlock()
	if !runs || !held {
		t.Errorf("the old run took the new one's state, runs %v cordon %v", runs, held)
	}
}

func TestWindowStateIsSaved(t *testing.T) {
	r := newRig(t)
	saved := func() window.Saved {
		t.Helper()
		s, err := r.deps.WindowStore.LoadWindow()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	if s := saved(); s.BootID != "boot-1" || !s.DrainBy.Equal(tue4) {
		t.Errorf("the announced window saved %+v", s)
	}
	r.advance(tue4.Sub(t0) + 5*time.Second)
	r.core.Sweep()
	r.core.Uncordon()
	if s := saved(); !s.DrainBy.IsZero() {
		t.Errorf("an uncordon past the window saved %+v", s)
	}
	r.core.Sweep()
	if s := saved(); !s.DrainBy.Equal(tue4.AddDate(0, 0, 7)) {
		t.Errorf("the next window saved %+v", s)
	}
	// a store that cannot write is a line, and the core keeps its value in memory
	r.core.Close()
	r.deps.WindowStore = window.SavedAt{Path: filepath.Join(t.TempDir(), "gone", "window.json")}
	r.core = r.newCore()
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "core window state: ") ||
		!r.core.DrainBy().Equal(tue4.AddDate(0, 0, 7)) {
		t.Errorf("an unwritable store reads drain_by %v and %q", r.core.DrainBy(),
			r.core.Problems())
	}
}

// TestACalledOffWindowNowLeavesTheBackstop runs the missed window after a called-off window now
func TestACalledOffWindowNowLeavesTheBackstop(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.setFacts(func(f *fakeFacts) { f.reboot = true })
	r.core.Sweep()
	p := r.create(r.prod(), "p", "canary", 11*time.Hour)
	r.onPoll(func(n int) {
		if n == 2 {
			r.core.Uncordon()
		}
	})
	lines, err := r.core.RunWindow(ctx, true)
	if err != nil || r.reboots() != 0 || !hasLine(lines, "called off") {
		t.Fatalf("the window now on monday gave %v, %v with %d reboots", lines, err,
			r.reboots())
	}
	r.onPoll(nil)
	if err := r.core.Destroy(ctx, r.prod(), p.ID, records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	// the window comes, its timer's call is missing, the sweep runs past the grace
	r.advance(tue4.Sub(r.clock()) + 2*windowGrace)
	r.core.Sweep()
	r.waitReboots(1)
}

// TestHostReadsThePendingWindowRunReads cordons for the window only when window run would act
func TestHostReadsThePendingWindowRunReads(t *testing.T) {
	ctx := context.Background()
	// the last VM on the old Firecracker ends just before or just after the window's sweep
	for _, sweepAt := range []time.Duration{-5 * time.Second, 0} {
		r := newRig(t)
		old := r.create(r.prod(), "old", "canary", 24*time.Hour)
		r.setFacts(func(f *fakeFacts) { f.shipped, f.security = "1.18.1", "1.18.1" })
		r.core.Close()
		r.deps.FCVersion = "Firecracker v1.18.1\n"
		r.core = r.newCore()
		fresh := r.create(r.prod(), "fresh", "canary", 24*time.Hour)
		r.core.Sweep()
		r.advance(tue4.Sub(r.clock()) + sweepAt)
		r.core.Sweep()
		r.advance(time.Second - sweepAt)
		if h := r.core.Host(r.prod(), testVersion); !h.Cordoned || h.CordonReason != "window" {
			t.Fatalf("with the fix pending at the window the core reads %v %q", h.Cordoned,
				h.CordonReason)
		}
		if err := r.core.Destroy(ctx, r.prod(), old.ID, records.EndDestroyed); err != nil {
			t.Fatal(err)
		}
		h := r.core.Host(r.prod(), testVersion)
		lines, err := r.core.RunWindow(ctx, false)
		if h.Cordoned || err != nil || !hasLine(lines, "nothing is pending") {
			t.Errorf("sweep at %v, nothing pending: Host cordoned %v %q, window run %v %v",
				sweepAt, h.Cordoned, h.CordonReason, lines, err)
		}
		if _, err := r.core.Create(ctx, r.prod(), req("after", "canary", time.Hour)); err != nil {
			t.Errorf("sweep at %v, nothing pending: a create answered %v", sweepAt, err)
		}
		if r.core.live(fresh.ID) == nil || r.reboots() != 0 {
			t.Errorf("sweep at %v: the fresh VM ended or the host rebooted", sweepAt)
		}
	}
}

// TestARunningWindowReadsAsRunningEverywhere answers window run as Host reads a running window
func TestARunningWindowReadsAsRunningEverywhere(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	p := r.toWindow("p")[0]
	var h *hostv1.HostResponse
	var lines []string
	var second error
	r.onPoll(func(n int) {
		if n == 2 {
			// the fix stops pending while the run waits for the production VM
			r.setFacts(func(f *fakeFacts) { f.reboot = false })
			h = r.core.Host(r.prod(), testVersion)
			lines, second = r.core.RunWindow(ctx, false)
			_ = r.core.Destroy(ctx, r.prod(), p.ID, records.EndDestroyed)
		}
	})
	if _, err := r.core.RunWindow(ctx, false); err != nil {
		t.Fatal(err)
	}
	if h == nil || !h.Cordoned || h.CordonReason != "window" {
		t.Errorf("Host during the run reads %v", h)
	}
	if second != nil || !hasLine(lines, "a window runs already") {
		t.Errorf("window run during the run gave %v, %v", lines, second)
	}
}

// TestNoFactsReadsTheSameEverywhere reads no fix pending in Host and window run with no facts
func TestNoFactsReadsTheSameEverywhere(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	r.core.Close()
	r.deps.Facts = nil
	r.core = r.newCore()
	// a window now whose reboot fails leaves the window's cordon standing
	r.fail = "reboot"
	if _, err := r.core.RunWindow(ctx, true); err == nil || !strings.Contains(err.Error(),
		"reboot") {
		t.Fatalf("a failed reboot gave %v", err)
	}
	r.fail = ""
	h := r.core.Host(r.prod(), testVersion)
	lines, err := r.core.RunWindow(ctx, false)
	if h.Cordoned || err != nil || !hasLine(lines, "nothing is pending") {
		t.Errorf("with no facts Host reads cordoned %v %q, window run %v %v", h.Cordoned,
			h.CordonReason, lines, err)
	}
	if _, err := r.core.Create(ctx, r.prod(), req("after", "canary", time.Hour)); err != nil {
		t.Errorf("with no facts a create answered %v", err)
	}
}
