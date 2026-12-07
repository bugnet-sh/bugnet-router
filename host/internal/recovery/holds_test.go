package recovery

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// recordFile is a record's file in the rig's store
func recordFile(r *rig, id string) string {
	return filepath.Join(r.dir, "vms", id+".json")
}

// breakRecord puts a folder where a record's file was, so a read of it fails even as root
func breakRecord(r *rig, id string) {
	r.t.Helper()
	file := recordFile(r, id)
	if err := os.Rename(file, file+".aside"); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Mkdir(file, 0o700); err != nil {
		r.t.Fatal(err)
	}
}

// mendRecord puts a broken record's file back
func mendRecord(r *rig, id string) {
	r.t.Helper()
	file := recordFile(r, id)
	if err := os.Remove(file); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Rename(file+".aside", file); err != nil {
		r.t.Fatal(err)
	}
}

// running says whether a record's fake VMM still runs
func running(r *rig, rec records.Record) bool {
	r.waiters.mu.Lock()
	defer r.waiters.mu.Unlock()
	_, ok := r.waiters.start[rec.PID]
	return ok
}

// breakOnPop breaks a record at the first read of unit's cgroup.events, a read after All's
type breakOnPop struct {
	*fakeCgroups
	once sync.Once
	unit string
	hook func()
}

func (g *breakOnPop) Populated(s cgroup.Scope) (bool, error) {
	if s.Unit == g.unit {
		g.once.Do(g.hook)
	}
	return g.fakeCgroups.Populated(s)
}

// onCall runs hook at every agent call, the pings of step 4 among them
type onCall struct {
	*fakeAgents
	hook func()
}

func (a onCall) Call(ctx context.Context, rec records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	a.hook()
	return a.fakeAgents.Call(ctx, rec, req, in, out)
}

// TestAnEndWhoseRecordDoesNotReadIsHeld retries an end the core refused on one failed read
func TestAnEndWhoseRecordDoesNotReadIsHeld(t *testing.T) {
	t.Run("an overdue VM ends by its lifetime once its record reads", func(t *testing.T) {
		r := newRig(t)
		over := r.vm(spec{key: "over", slot: 0, alive: true, life: 30 * time.Minute})
		r.start()
		d := r.deps()
		d.Cgroups = &breakOnPop{fakeCgroups: r.cgroups, unit: unitOf(over),
			hook: func() { breakRecord(r, over.ID) }}
		rep, err := Run(context.Background(), d)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Cordoned || !running(r, over) {
			t.Fatalf("the report reads %+v, VMM running %v, want the VM held", rep,
				running(r, over))
		}
		r.advance(10 * time.Second)
		r.core.Sweep()
		if !running(r, over) || admits(r) {
			t.Errorf("a sweep with the record unread: VMM running %v, admits %v", running(r, over),
				admits(r))
		}
		mendRecord(r, over.ID)
		r.advance(10 * time.Second)
		r.core.Sweep()
		gone(t, r, over.ID, records.EndLifetime, r.clock())
		if running(r, over) || !admits(r) || hasLine(r.core.Problems(), "recovery end "+over.ID) {
			t.Errorf("once the record read: VMM running %v, admits %v, lines %v",
				running(r, over), admits(r), r.core.Problems())
		}
	})
	t.Run("a VM of the boot before ends once its record reads", func(t *testing.T) {
		r := newRig(t)
		// the records loop runs in id order, so the live VM's read comes before the old one's end
		oldKey := "old"
		id := func(k string) string { return records.VMID(core.SelfClient, core.MainDeployment, k) }
		for i := 0; id(oldKey) < id("live"); i++ {
			oldKey = "old" + strconv.Itoa(i)
		}
		old := r.vm(spec{key: oldKey, boot: earlierBoot})
		live := r.vm(spec{key: "live", slot: 1, alive: true})
		r.start()
		d := r.deps()
		// the earlier boot's record breaks after All, when the live VM's events are read
		d.Cgroups = &breakOnPop{fakeCgroups: r.cgroups, unit: unitOf(live),
			hook: func() { breakRecord(r, old.ID) }}
		rep, err := Run(context.Background(), d)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Cordoned {
			t.Fatalf("the report reads %+v, want the end held", rep)
		}
		r.core.Sweep()
		if admits(r) || r.record(live.ID).State != records.StateRunning {
			t.Errorf("a sweep with the record unread admits %v", admits(r))
		}
		mendRecord(r, old.ID)
		r.core.Sweep()
		gone(t, r, old.ID, records.EndHostReboot, t0)
		if !admits(r) || hasLine(r.core.Problems(), "recovery end "+old.ID) {
			t.Errorf("admission or a line stays once the end ran: %v", r.core.Problems())
		}
	})
	t.Run("a dead VM of this boot ends by why it ended once its record reads", func(t *testing.T) {
		r := newRig(t)
		dead := r.vm(spec{key: "dead", slot: 0})
		r.vm(spec{key: "live", slot: 1, alive: true})
		at := t0.Add(-time.Minute)
		r.waiters.end(dead, &waiter.Status{PID: dead.PID, At: at})
		r.start()
		d := r.deps()
		// the dead VM's record breaks at step 4's ping, after its fate read and before its end
		d.Agents = onCall{r.agents, sync.OnceFunc(func() { breakRecord(r, dead.ID) })}
		rep, err := Run(context.Background(), d)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Cordoned {
			t.Fatalf("the report reads %+v, want the end held", rep)
		}
		r.core.Sweep()
		if admits(r) {
			t.Errorf("a sweep with the record unread admits")
		}
		mendRecord(r, dead.ID)
		r.core.Sweep()
		gone(t, r, dead.ID, records.EndGuestExit, at)
		if !admits(r) || hasLine(r.core.Problems(), "recovery end "+dead.ID) {
			t.Errorf("admission or a line stays once the end ran: %v", r.core.Problems())
		}
	})
	t.Run("a create the earlier core never finished ends once its record reads",
		func(t *testing.T) {
			r := newRig(t)
			cr := r.vm(spec{key: "cr", state: records.StateCreating})
			live := r.vm(spec{key: "live", slot: 1, alive: true})
			r.start()
			d := r.deps()
			d.Cgroups = &breakOnPop{fakeCgroups: r.cgroups, unit: unitOf(live),
				hook: func() { breakRecord(r, cr.ID) }}
			rep, err := Run(context.Background(), d)
			if err != nil {
				t.Fatal(err)
			}
			if !rep.Cordoned {
				t.Fatalf("the report reads %+v, want the create held", rep)
			}
			mendRecord(r, cr.ID)
			r.core.Sweep()
			r.core.Sweep()
			gone(t, r, cr.ID, records.EndCreateFailed, time.Time{})
			if !admits(r) || hasLine(r.core.Problems(), "recovery end "+cr.ID) {
				t.Errorf("admission or a line stays once the end ran: %v", r.core.Problems())
			}
		})
	t.Run("an unfreed tombstone's VMM is killed once its record reads", func(t *testing.T) {
		r := newRig(t)
		tomb := r.vm(spec{key: "tomb", slot: 0, alive: true})
		// the earlier core saved the tombstone, then stopped before the kill
		tomb.State, tomb.EndReason, tomb.EndedAt = records.StateGone, records.EndDestroyed, t0
		if err := r.store.Put(tomb); err != nil {
			t.Fatal(err)
		}
		live := r.vm(spec{key: "live", slot: 1, alive: true})
		r.start()
		d := r.deps()
		d.Cgroups = &breakOnPop{fakeCgroups: r.cgroups, unit: unitOf(live),
			hook: func() { breakRecord(r, tomb.ID) }}
		rep, err := Run(context.Background(), d)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Cordoned || !running(r, tomb) {
			t.Fatalf("the report reads %+v, VMM running %v, want the tombstone held", rep,
				running(r, tomb))
		}
		mendRecord(r, tomb.ID)
		r.core.Sweep()
		r.core.Sweep()
		if running(r, tomb) || !admits(r) || hasLine(r.core.Problems(), "recovery end "+tomb.ID) {
			t.Errorf("once the record read: VMM running %v, admits %v, lines %v",
				running(r, tomb), admits(r), r.core.Problems())
		}
	})
}

// TestAFailedOrphanReadHoldsUntilASweepRunsTheStep runs step 7 at a sweep, admission held till then
func TestAFailedOrphanReadHoldsUntilASweepRunsTheStep(t *testing.T) {
	r := newRig(t)
	live := r.vm(spec{key: "live", slot: 1, alive: true})
	// a settled tombstone the step-7 read trips on, its parts gone long ago
	old := r.vm(spec{key: "old", slot: 2})
	old.State, old.EndReason, old.EndedAt, old.SlotFreedAt = records.StateGone,
		records.EndDestroyed, t0, t0
	if err := r.store.Put(old); err != nil {
		t.Fatal(err)
	}
	r.parts.remove("netns", "bn2")
	r.parts.remove("scope", unitOf(old))
	r.parts.remove("jail", filepath.Base(filepath.Dir(old.Jail)))
	// the earlier core's pooled slot left netns bn0 and a scope, which no record names
	r.parts.add("netns", "bn0")
	r.parts.add("scope", "bugnet-vm-bn0-0000abcd.scope")
	cd := r.coreDeps()
	cd.Slots = refusing{r.slots}
	r.core = core.NewCore(cd)
	t.Cleanup(r.core.Close)
	d := r.deps()
	d.Agents = onCall{r.agents, sync.OnceFunc(func() { breakRecord(r, old.ID) })}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Cordoned || !slices.Contains(r.parts.list("netns"), "bn0") {
		t.Fatalf("the report reads %+v, netns %v, want the orphan step held", rep,
			r.parts.list("netns"))
	}
	r.core.Sweep()
	if admits(r) || !hasLine(r.core.Problems(), "orphans unread") {
		t.Errorf("no line for the held orphan step: %v", r.core.Problems())
	}
	// a builder slot has no record, so the sweep's orphan step would take its parts
	canary, _ := r.cfg.SizeNamed("canary")
	if b, err := r.core.NewBuilder(context.Background(), canary); err == nil ||
		!strings.Contains(err.Error(), "recovery has not finished") {
		if b != nil {
			_ = b.Close()
		}
		t.Errorf("a builder while the orphan step is held answered %v", err)
	}
	if err := r.core.Recovered(); err == nil {
		t.Error("a template build may make a volume while the orphan step is held")
	}
	mendRecord(r, old.ID)
	r.core.Sweep()
	if slices.Contains(r.parts.list("netns"), "bn0") ||
		slices.Contains(r.parts.list("scope"), "bugnet-vm-bn0-0000abcd.scope") {
		t.Errorf("the sweep's orphan step left netns %v and scopes %v",
			r.parts.list("netns"), r.parts.list("scope"))
	}
	if !slices.Contains(r.parts.list("scope"), unitOf(live)) {
		t.Errorf("the sweep's orphan step took the live VM's scope: %v", r.parts.list("scope"))
	}
	r.core.Sweep()
	if !admits(r) {
		t.Fatalf("admission stays closed once the step ran: %v", r.core.Problems())
	}
	for i := range 2 {
		if _, err := r.core.Create(context.Background(), r.prod(),
			req("n"+string(rune('a'+i)), "canary", time.Hour)); err != nil {
			t.Errorf("a create after the held orphan step: %v", err)
		}
	}
	if err := r.core.Recovered(); err != nil {
		t.Errorf("once the orphan step ran recovery reads %v", err)
	}
	b, err := r.core.NewBuilder(context.Background(), canary)
	if err != nil {
		t.Fatalf("a builder once the orphan step ran: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Error(err)
	}
}

// TestAKeptTombstoneStillKillsItsScope ends a VMM whose end stopped before its kill
func TestAKeptTombstoneStillKillsItsScope(t *testing.T) {
	r := newRig(t)
	high := r.vm(spec{key: "high", slot: 6, alive: true})
	// the earlier core saved the tombstone, then stopped before the kill
	high.State, high.EndReason, high.EndedAt = records.StateGone, records.EndVMMCrash, t0
	if err := r.store.Put(high); err != nil {
		t.Fatal(err)
	}
	r.cfg.Admission.MaxVMs = 4
	r.recover()
	if running(r, high) {
		t.Error("the VMM of a tombstone on a slot no config rebuilds still runs")
	}
	got := r.record(high.ID)
	if got.State != records.StateGone || got.EndReason != records.EndVMMCrash ||
		!got.SlotFreedAt.IsZero() {
		t.Errorf("the tombstone reads %s %s freed at %v, want its end kept and unfreed",
			got.State, got.EndReason, got.SlotFreedAt)
	}
	for kind, name := range map[string]string{"netns": "bn6",
		"jail": filepath.Base(filepath.Dir(high.Jail))} {
		if !slices.Contains(r.parts.list(kind), name) {
			t.Errorf("the %s %s went, which only a slot's teardown removes", kind, name)
		}
	}
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "recovery end "+high.ID) {
		t.Errorf("no line for the slot rebuild it skipped: %v", r.core.Problems())
	}
}

// TestHeldNumbersPastMaxVMsLeaveThePoolWhole fills the pool beside a kept number past max_vms
func TestHeldNumbersPastMaxVMsLeaveThePoolWhole(t *testing.T) {
	r := newRig(t)
	high := r.vm(spec{key: "high", slot: 6, alive: true})
	r.cfg.Admission.MaxVMs = 4
	r.recover()
	if got := r.record(high.ID); got.State != records.StateGone {
		t.Fatalf("the VM past max_vms reads %s", got.State)
	}
	r.core.Sweep()
	r.core.FillPool()
	want := min(len(r.cfg.Sizes)*r.cfg.Pool.SlotsPerSize, r.cfg.Admission.MaxVMs-1)
	deadline := time.Now().Add(10 * time.Second)
	for len(r.slots.built()) < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if built := r.slots.built(); len(built) != want {
		t.Errorf("the pool built %v, want %d slots beside the kept number 6", built, want)
	}
}

// TestEachVMWaitsForItsOwnStatus gives a late status its own wait after a silent waiter
func TestEachVMWaitsForItsOwnStatus(t *testing.T) {
	r := newRig(t)
	a := r.vm(spec{key: "a", slot: 0, waiter: true})
	b := r.vm(spec{key: "b", slot: 1, waiter: true})
	if a.ID > b.ID {
		a, b = b, a
	}
	// a's waiter holds its scope and writes nothing, b's guest powered off with a late status
	r.waiters.end(a, nil)
	at := r.clock().Add(-time.Second)
	r.waiters.end(b, &waiter.Status{PID: b.PID, At: at})
	r.start()
	d := r.deps()
	d.Waiters = &silentFor{flakyWaiters: &flakyWaiters{Waiters: r.waiters, late: 5},
		none: a.ID + ".exit"}
	if _, err := Run(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	gone(t, r, a.ID, records.EndVMMCrash, r.clock())
	gone(t, r, b.ID, records.EndGuestExit, at)
}

// silentFor answers no status for the file none, and late for the rest
type silentFor struct {
	*flakyWaiters
	none string
}

func (w *silentFor) Status(path string) (waiter.Status, bool, error) {
	if filepath.Base(path) == w.none {
		return waiter.Status{}, false, nil
	}
	return w.flakyWaiters.Status(path)
}

// TestHeldVMsShareOneStatusWaitASweep bounds a sweep's status waits to one, the rest held
func TestHeldVMsShareOneStatusWaitASweep(t *testing.T) {
	r := newRig(t)
	a := r.vm(spec{key: "a", slot: 0, alive: true})
	b := r.vm(spec{key: "b", slot: 1, alive: true})
	r.start()
	d := r.deps()
	var mu sync.Mutex
	var slept time.Duration
	d.Sleep = func(x time.Duration) { mu.Lock(); slept += x; mu.Unlock() }
	start := &flaky{n: -1}
	d.Waiters = &flakyWaiters{Waiters: r.waiters, start: start}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Cordoned || rep.Adopted != 0 {
		t.Fatalf("the report reads %+v, want both VMs held", rep)
	}
	// both VMMs end, each waiter holding its scope and writing nothing
	r.waiters.end(a, nil)
	r.waiters.end(b, nil)
	start.set(0)
	mu.Lock()
	slept = 0
	mu.Unlock()
	r.core.Sweep()
	mu.Lock()
	first := slept
	mu.Unlock()
	ended := 0
	for _, rec := range []records.Record{a, b} {
		if r.record(rec.ID).State == records.StateGone {
			ended++
		}
	}
	if first > statusWait+time.Second || ended != 1 || admits(r) {
		t.Errorf("one sweep slept %v and ended %d VMs, admits %v, want one wait of %v and one "+
			"VM held", first, ended, admits(r), statusWait)
	}
	r.core.Sweep()
	gone(t, r, a.ID, records.EndVMMCrash, time.Time{})
	gone(t, r, b.ID, records.EndVMMCrash, time.Time{})
	if !admits(r) {
		t.Errorf("admission stays closed once both VMs ended: %v", r.core.Problems())
	}
}

// TestACutWaitIsNeverReadAsOverdue waits again for a status the sweep's shared wait cut short
func TestACutWaitIsNeverReadAsOverdue(t *testing.T) {
	r := newRig(t)
	// the holds run in id order, so the silent waiter is the one that takes the whole wait
	aKey := "a"
	id := func(k string) string { return records.VMID(core.SelfClient, core.MainDeployment, k) }
	for i := 0; id(aKey) > id("b"); i++ {
		aKey = "a" + strconv.Itoa(i)
	}
	a := r.vm(spec{key: aKey, slot: 0, alive: true})
	b := r.vm(spec{key: "b", slot: 1, alive: true, life: 70 * time.Minute})
	r.start()
	d := r.deps()
	start := &flaky{n: -1}
	d.Waiters = &flakyWaiters{Waiters: r.waiters, start: start, late: 2}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Cordoned || rep.Adopted != 0 {
		t.Fatalf("the report reads %+v, want both VMs held", rep)
	}
	// a's waiter holds its scope and writes nothing, b's guest powered off before its expiry
	r.waiters.end(a, nil)
	at := b.ExpiresAt.Add(-time.Minute)
	r.waiters.end(b, &waiter.Status{PID: b.PID, At: at})
	start.set(0)
	r.advance(b.ExpiresAt.Sub(r.clock()) + 5*time.Minute)
	r.core.Sweep()
	if got := r.record(b.ID); got.State == records.StateGone {
		t.Errorf("a cut wait ended b %s at %v, want it held for the next sweep's wait",
			got.EndReason, got.EndedAt)
	}
	r.core.Sweep()
	gone(t, r, a.ID, records.EndVMMCrash, time.Time{})
	gone(t, r, b.ID, records.EndGuestExit, at)
	if !admits(r) {
		t.Errorf("admission stays closed once both VMs ended: %v", r.core.Problems())
	}
}

// TestHeldVMEndsByLifetimeInASweep ends a held VM by the later check's overdue branch
func TestHeldVMEndsByLifetimeInASweep(t *testing.T) {
	r := newRig(t)
	rec := r.vm(spec{key: "k", slot: 0, alive: true, life: 70 * time.Minute})
	r.start()
	d := r.deps()
	d.Waiters = &flakyWaiters{Waiters: r.waiters, start: &flaky{n: -1}}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Cordoned || r.record(rec.ID).State != records.StateRunning {
		t.Fatalf("the report reads %+v, want the unread VM held before its expiry", rep)
	}
	r.advance(10 * time.Minute)
	r.core.Sweep()
	gone(t, r, rec.ID, records.EndLifetime, r.clock())
	if !admits(r) {
		t.Errorf("admission stays closed once the held VM ended: %v", r.core.Problems())
	}
}

// onceStart reads each pid's start time once, then fails, as /proc gone bad mid-recovery
type onceStart struct {
	*flakyWaiters
	mu   sync.Mutex
	seen map[int]bool
}

func (w *onceStart) StartTime(pid int) (uint64, error) {
	w.mu.Lock()
	first := !w.seen[pid]
	w.seen[pid] = true
	w.mu.Unlock()
	if !first {
		return 0, errFiles
	}
	return w.flakyWaiters.StartTime(pid)
}

// TestFailedAdoptThenUnreadIsHeld holds a VM whose fate after a failed adoption did not read
func TestFailedAdoptThenUnreadIsHeld(t *testing.T) {
	r := newRig(t)
	rec := r.vm(spec{key: "k", slot: 0, alive: true})
	cd := r.coreDeps()
	cd.Waiters = &flakyWaiters{Waiters: r.waiters, status: &flaky{n: -1}}
	r.core = core.NewCore(cd)
	t.Cleanup(r.core.Close)
	d := r.deps()
	d.Waiters = &onceStart{flakyWaiters: &flakyWaiters{Waiters: r.waiters}, seen: map[int]bool{}}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if got := r.record(rec.ID); got.State == records.StateGone || !running(r, rec) {
		t.Errorf("a VM whose adoption failed and whose fate did not read ended %q, VMM running "+
			"%v, steps %v", got.EndReason, running(r, rec), r.steps())
	}
	r.core.Sweep()
	if !rep.Cordoned || admits(r) || !running(r, rec) {
		t.Errorf("the report reads %+v, admits %v after a sweep, want the VM held", rep,
			admits(r))
	}
}

// TestCoreRecordsLineClearsOnceRecoveryRead clears the core's failed start read once recovery read
func TestCoreRecordsLineClearsOnceRecoveryRead(t *testing.T) {
	r := newRig(t)
	torn := filepath.Join(r.dir, "vms",
		records.VMID(core.SelfClient, core.MainDeployment, "torn")+".json")
	if err := os.WriteFile(torn, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "core records") {
		t.Fatalf("no line for the core's failed start read: %v", r.core.Problems())
	}
	if err := os.Remove(torn); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), r.deps()); err != nil {
		t.Fatal(err)
	}
	r.core.Sweep()
	if hasLine(r.core.Problems(), "core records") {
		t.Errorf("the core's start read, made good by recovery's, stays a line: %v",
			r.core.Problems())
	}
}

// TestAStateRecoveryCouldNotWriteClearsOnceTheDiskAgrees drops the line once disk and core agree
func TestAStateRecoveryCouldNotWriteClearsOnceTheDiskAgrees(t *testing.T) {
	r := newRig(t)
	rec := r.vm(spec{key: "k", slot: 0, alive: true})
	r.start()
	d := r.deps()
	// the pinged state's write fails, the record a folder from its events read on
	d.Cgroups = &breakOnPop{fakeCgroups: r.cgroups, unit: unitOf(rec),
		hook: func() { breakRecord(r, rec.ID) }}
	rep, err := Run(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Adopted != 1 {
		t.Fatalf("the report reads %+v, want the VM adopted", rep)
	}
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "recovery state "+rec.ID) {
		t.Fatalf("no line for the state recovery could not write: %v", r.core.Problems())
	}
	mendRecord(r, rec.ID)
	r.core.Sweep()
	if hasLine(r.core.Problems(), "recovery state "+rec.ID) {
		t.Errorf("the line stays once the disk holds the state the core holds: %v",
			r.core.Problems())
	}
}

// TestAStartWhoseRecordsDoNotReadRunsTheStepsInASweep adopts and ends every VM once a read works
func TestAStartWhoseRecordsDoNotReadRunsTheStepsInASweep(t *testing.T) {
	r := newRig(t)
	due := r.vm(spec{key: "due", slot: 0, alive: true, life: 70 * time.Minute})
	live := r.vm(spec{key: "live", slot: 1, alive: true})
	other := r.vm(spec{key: "other", slot: 2, alive: true})
	r.start()
	// one record that does not read as recovery starts, the core's own read before it fine
	breakRecord(r, other.ID)
	rep, err := Run(context.Background(), r.deps())
	if err != nil || !rep.Cordoned {
		t.Fatalf("Run answered %+v, %v, want the steps held and no error", rep, err)
	}
	r.core.Sweep()
	if admits(r) || !hasLine(r.core.Problems(), "records unread") {
		t.Errorf("no line for the held steps: %v", r.core.Problems())
	}
	mendRecord(r, other.ID)
	r.advance(10 * time.Minute)
	r.core.Sweep()
	gone(t, r, due.ID, records.EndLifetime, r.clock())
	if running(r, due) {
		t.Error("the overdue VM's VMM still runs")
	}
	for _, rec := range []records.Record{live, other} {
		if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
			records.EndDestroyed); err != nil {
			t.Errorf("the core holds no process for %s once the steps ran: %v", rec.Key, err)
		}
	}
	r.core.Sweep()
	if !admits(r) {
		t.Errorf("admission stays closed once the steps ran: %v", r.core.Problems())
	}
}

// outside leaves a VM's VMM running with its scope empty, where no cgroup.kill reaches it
func outside(r *rig, rec records.Record) {
	r.t.Helper()
	unit := unitOf(rec)
	r.cgroups.setPopulated(unit, false)
	r.waiters.mu.Lock()
	defer r.waiters.mu.Unlock()
	delete(r.waiters.byName, strings.TrimSuffix(strings.TrimPrefix(unit, "bugnet-vm-"), ".scope"))
}

// TestAStrayVMMHoldsAdmissionAcrossRestarts holds while a VMM outside its scope runs (R68)
func TestAStrayVMMHoldsAdmissionAcrossRestarts(t *testing.T) {
	r := newRig(t)
	rec := r.vm(spec{key: "k", slot: 0, alive: true})
	outside(r, rec)
	// the first core ends the record vmm_crash, the next two start over its tombstone
	for n := range 3 {
		if n > 0 {
			r.core.Close()
		}
		r.start()
		if _, err := Run(context.Background(), r.deps()); err != nil {
			t.Fatal(err)
		}
		r.core.Sweep()
		if admits(r) || !hasLine(r.core.Problems(), "runs outside its scope") {
			t.Fatalf("core %d admits %v with a stray VMM, lines %v", n+1, admits(r),
				r.core.Problems())
		}
		if got := r.record(rec.ID); got.State != records.StateGone ||
			got.EndReason != records.EndVMMCrash {
			t.Fatalf("core %d: the record reads %s %s", n+1, got.State, got.EndReason)
		}
		if !running(r, rec) {
			t.Fatal("the stray VMM ended, so the rig shows nothing")
		}
	}
	// the operator ends the stray VMM, and the next sweep opens admission
	r.waiters.end(rec, nil)
	r.core.Sweep()
	r.core.Sweep()
	if !admits(r) || hasLine(r.core.Problems(), "runs outside its scope") {
		t.Errorf("admission stays closed once the stray VMM ended: %v", r.core.Problems())
	}
}

// TestHeldVMsDrainUnderOneLine keeps the cordon line the same while held VMs end one a sweep
func TestHeldVMsDrainUnderOneLine(t *testing.T) {
	r := newRig(t)
	var recs []records.Record
	for i := range 5 {
		recs = append(recs, r.vm(spec{key: "k" + strconv.Itoa(i), slot: i, alive: true}))
	}
	r.start()
	d := r.deps()
	start := &flaky{n: -1}
	d.Waiters = &flakyWaiters{Waiters: r.waiters, start: start}
	if _, err := Run(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	// every VMM ends, each waiter holding its scope and writing nothing
	for _, rec := range recs {
		r.waiters.end(rec, nil)
	}
	start.set(0)
	cordon := func() string {
		for _, l := range r.core.Problems() {
			if strings.HasPrefix(l, "cordoned") {
				return l
			}
		}
		return ""
	}
	var lines []string
	for range len(recs) - 1 {
		r.core.Sweep()
		lines = append(lines, cordon())
	}
	for _, l := range lines[1:] {
		if l != lines[0] || l == "" {
			t.Fatalf("the cordon line changed while held VMs drained: %q", lines)
		}
	}
	r.core.Sweep()
	if l := cordon(); l != "" {
		t.Errorf("a cordon line stays once every held VM ended: %q", l)
	}
}
