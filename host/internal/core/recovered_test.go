package core

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// adoptAll adopts this boot's running and degraded VMs as recovery does, each failure a line
func adoptAll(c *Core) {
	all, err := c.d.Records.All()
	if err != nil {
		c.note("adopt", err)
		return
	}
	for _, r := range all {
		if r.State != records.StateRunning && r.State != records.StateDegraded {
			continue
		}
		if err := c.Adopt(r); err != nil {
			c.note("adopt "+r.ID, err)
		}
	}
}

// restarted closes the rig's core and makes a new one that has not recovered yet
func restarted(t *testing.T, r *rig) *Core {
	t.Helper()
	r.core.Close()
	c := NewCore(r.deps)
	c.statusWait = 50 * time.Millisecond
	c.readyWait = 100 * time.Millisecond
	t.Cleanup(c.Close)
	c.refresh(r.clock())
	return c
}

// unfreed turns a VM's record into a tombstone whose slot its core never freed
func unfreed(t *testing.T, r *rig, id, reason string) records.Record {
	t.Helper()
	rec := r.record(id)
	rec.State, rec.EndReason, rec.EndedAt = records.StateGone, reason, r.clock()
	if err := r.store.Put(rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestNewCoreHoldsRecordedSlots(t *testing.T) {
	r := newRig(t)
	a := r.create(r.prod(), "a", "canary", time.Hour)
	b := r.create(r.prod(), "b", "canary", time.Hour)
	unfreed(t, r, b.ID, records.EndDestroyed)
	c := restarted(t, r)
	if c.slotsHeld() != 2 {
		t.Fatalf("the new core holds %d slot numbers, want the two recorded", c.slotsHeld())
	}
	// until recovery ends, no pooled slot is built and no create is admitted (R38)
	r.clearLog()
	c.FillPool()
	if got := r.steps(); slices.Contains(got, "netns") {
		t.Fatalf("the pool built a slot before recovery: %v", got)
	}
	_, err := c.Create(context.Background(), r.prod(), req("k", "canary", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
		t.Errorf("a create before recovery answered %v, want cordoned", err)
	}
	if h := c.Host(r.prod(), testVersion); !h.Cordoned ||
		!strings.Contains(h.CordonReason, "recovery") {
		t.Errorf("Host before recovery reads cordoned %v %q", h.Cordoned, h.CordonReason)
	}
	// the live VM is adopted on the number held for it, the tombstone's stays held
	if err := c.Adopt(r.record(a.ID)); err != nil {
		t.Fatalf("adopting on the number held for the record: %v", err)
	}
	c.EndRecovery()
	c.FillPool()
	pool := waitPool(t, c)
	defer c.emptyPool()
	n := 0
	for _, ss := range pool {
		for _, sl := range ss {
			n++
			if sl.n == a.Slot || sl.n == b.Slot {
				t.Errorf("a pooled slot took number %d, which a record holds", sl.n)
			}
		}
	}
	if n == 0 {
		t.Error("the pool built nothing once recovery ended")
	}
}

func TestEndRecordTearsDownWhatItNames(t *testing.T) {
	t.Run("a live record ends through the destroy path", func(t *testing.T) {
		r := newRig(t)
		a := r.create(r.prod(), "a", "2x2", time.Hour)
		c := restarted(t, r)
		var atKill records.Record
		r.mu.Lock()
		r.onStep = func(name string) {
			if name == "kill" && atKill.ID == "" {
				atKill, _, _ = r.store.Get(a.ID)
			}
		}
		r.mu.Unlock()
		r.clearLog()
		if err := c.EndRecord(r.record(a.ID), records.EndLifetime, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if atKill.State != records.StateGone || atKill.EndReason != records.EndLifetime {
			t.Errorf("at the kill the disk read %s %s, want the tombstone first", atKill.State,
				atKill.EndReason)
		}
		want := []string{"kill", "remove jail", "netns removed", "remove scope", "delete disk"}
		if got := r.steps(); !subsequence(got, want) {
			t.Errorf("the end did %v, want %v in order", got, want)
		}
		got := r.record(a.ID)
		if got.State != records.StateGone || got.EndReason != records.EndLifetime ||
			got.SlotFreedAt.IsZero() {
			t.Errorf("the record reads %s %s freed at %v", got.State, got.EndReason,
				got.SlotFreedAt)
		}
		// the memory binds go with the jail, which the fakes count apart
		left := r.left()
		for _, k := range []string{"jail", "netns", "scope", "volume"} {
			if left[k] != 0 {
				t.Errorf("the end left %d of %s", left[k], k)
			}
		}
		if c.slotsHeld() != 0 {
			t.Errorf("%d slot numbers stay held once the end is on disk", c.slotsHeld())
		}
		// a second end from the stale copy changes nothing
		r.clearLog()
		if err := c.EndRecord(a, records.EndVMMCrash, time.Time{}); err != nil {
			t.Errorf("a second EndRecord of a settled VM answered %v", err)
		}
		if again := r.record(a.ID); again.EndReason != records.EndLifetime ||
			!again.EndedAt.Equal(got.EndedAt) || len(r.steps()) != 0 {
			t.Errorf("a second EndRecord made it %s at %v and did %v", again.EndReason,
				again.EndedAt, r.steps())
		}
	})
	t.Run("a tombstone keeps its end and leaves its disk", func(t *testing.T) {
		r := newRig(t)
		a := r.create(r.prod(), "a", "canary", time.Hour)
		at := r.clock()
		gone := unfreed(t, r, a.ID, records.EndVMMCrash)
		r.advance(time.Minute)
		c := restarted(t, r)
		r.clearLog()
		if err := c.EndRecord(gone, records.EndDaemonLost, r.clock()); err != nil {
			t.Fatal(err)
		}
		got := r.record(a.ID)
		if got.EndReason != records.EndVMMCrash || !got.EndedAt.Equal(at) ||
			got.SlotFreedAt.IsZero() {
			t.Errorf("the tombstone reads %s at %v freed at %v, want vmm_crash at %v freed",
				got.EndReason, got.EndedAt, got.SlotFreedAt, at)
		}
		if steps := r.steps(); slices.Contains(steps, "delete disk") ||
			!slices.Contains(steps, "netns removed") {
			t.Errorf("the finish did %v, want the slot torn down and the disk left", steps)
		}
		if c.slotsHeld() != 0 {
			t.Errorf("%d slot numbers stay held", c.slotsHeld())
		}
	})
	t.Run("a failed teardown keeps the number until a sweep finishes it", func(t *testing.T) {
		r := newRig(t)
		a := r.create(r.prod(), "a", "canary", time.Hour)
		c := restarted(t, r)
		c.EndRecovery()
		r.slots.setStuck(true)
		if err := c.EndRecord(r.record(a.ID), records.EndHostReboot, r.clock()); err == nil {
			t.Fatal("an end whose teardown failed answered nil")
		}
		if got := r.record(a.ID); got.State != records.StateGone || !got.SlotFreedAt.IsZero() {
			t.Fatalf("the record reads %s freed at %v, want gone and unfreed", got.State,
				got.SlotFreedAt)
		}
		if c.slotsHeld() != 1 {
			t.Fatalf("%d slot numbers held, want the unfreed one", c.slotsHeld())
		}
		r.slots.setStuck(false)
		c.Sweep()
		if got := r.record(a.ID); got.SlotFreedAt.IsZero() || c.slotsHeld() != 0 {
			t.Errorf("after a sweep freed at %v with %d held", got.SlotFreedAt, c.slotsHeld())
		}
	})
	t.Run("a slot no config rebuilds ends by its scope and keeps the rest", func(t *testing.T) {
		r := newRig(t)
		a := r.create(r.prod(), "a", "canary", time.Hour)
		// a jail outside the jail folder is no slot's, as a moved jail_dir leaves it
		rec := r.record(a.ID)
		rec.Jail = "/elsewhere" + rec.Jail
		if err := r.store.Put(rec); err != nil {
			t.Fatal(err)
		}
		c := restarted(t, r)
		c.EndRecovery()
		r.clearLog()
		err := c.EndRecord(rec, records.EndVMMCrash, time.Time{})
		if !errors.Is(err, ErrNotTaken) {
			t.Fatalf("EndRecord answered %v, want the slot not taken", err)
		}
		got := r.record(a.ID)
		if got.State != records.StateGone || got.EndReason != records.EndVMMCrash ||
			!got.SlotFreedAt.IsZero() {
			t.Errorf("the record reads %s %s freed at %v, want vmm_crash and unfreed", got.State,
				got.EndReason, got.SlotFreedAt)
		}
		steps := r.steps()
		if !subsequence(steps, []string{"kill", "remove scope", "delete disk"}) ||
			slices.Contains(steps, "remove jail") || slices.Contains(steps, "netns removed") {
			t.Errorf("the end did %v, want the scope and disk alone", steps)
		}
		c.Sweep()
		if c.slotsHeld() != 1 || !r.record(a.ID).SlotFreedAt.IsZero() {
			t.Errorf("a sweep left %d held and freed at %v, want the number kept", c.slotsHeld(),
				r.record(a.ID).SlotFreedAt)
		}
	})
	t.Run("a later VM keeps its number and its netns", func(t *testing.T) {
		r := newRig(t)
		a := r.create(r.prod(), "a", "canary", time.Hour)
		// an older record names the same slot, its end never freed, as no core leaves it
		old := r.record(a.ID)
		old.Key = "old"
		old.ID = records.VMID(old.Client, old.Deployment, old.Key)
		old.SlotAt = old.SlotAt.Add(-time.Minute)
		old.Jail, old.Cgroup = strings.Replace(old.Jail, "bn0-", "bn0-0", 2),
			strings.Replace(old.Cgroup, "bn0-", "bn0-0", 1)
		old.State, old.EndReason, old.EndedAt = records.StateGone, records.EndDestroyed,
			old.SlotAt
		if err := r.store.Put(old); err != nil {
			t.Fatal(err)
		}
		c := restarted(t, r)
		if err := c.Adopt(r.record(a.ID)); err != nil {
			t.Fatal(err)
		}
		r.clearLog()
		if err := c.EndRecord(old, old.EndReason, old.EndedAt); err != nil {
			t.Fatal(err)
		}
		if steps := r.steps(); slices.Contains(steps, "netns removed") ||
			!slices.Contains(steps, "remove jail") {
			t.Errorf("the older record's finish did %v, want its jail and not the netns", steps)
		}
		if c.live(a.ID) == nil || c.slotsHeld() != 1 {
			t.Errorf("the adopted VM lost its slot: live %v, %d held", c.live(a.ID) != nil,
				c.slotsHeld())
		}
		if got := r.record(old.ID); got.SlotFreedAt.IsZero() {
			t.Error("the older record's hold never ended")
		}
	})
}

func TestHoldWhileClearsOnTheNextSweep(t *testing.T) {
	r := newRig(t)
	var mu sync.Mutex
	synced := false
	check := func() error {
		mu.Lock()
		defer mu.Unlock()
		if !synced {
			return errors.New("chrony unsynced")
		}
		return nil
	}
	if err := r.core.HoldWhile("chrony", check); err == nil {
		t.Fatal("a failing check placed no hold")
	}
	_, err := r.core.Create(context.Background(), r.prod(), req("k", "canary", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
		t.Fatalf("a create under the hold answered %v", err)
	}
	r.core.Uncordon()
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "chrony unsynced") {
		t.Errorf("no problem line for the hold after an uncordon: %v", r.core.Problems())
	}
	mu.Lock()
	synced = true
	mu.Unlock()
	if h := r.core.Host(r.prod(), testVersion); !h.Cordoned {
		t.Error("the hold cleared before the next check")
	}
	r.core.Sweep()
	if h := r.core.Host(r.prod(), testVersion); h.Cordoned {
		t.Errorf("the hold stays after its check passed: %q", h.CordonReason)
	}
	r.create(r.prod(), "k", "canary", time.Hour)
}
