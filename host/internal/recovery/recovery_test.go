package recovery

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// codeOf answers the refusal code of err, unspecified for none
func codeOf(err error) hostv1.RefusalCode {
	var rf *core.Refused
	if errors.As(err, &rf) {
		return rf.Code
	}
	return hostv1.RefusalCode_REFUSAL_CODE_UNSPECIFIED
}

// admits says whether the core admits a canary of the test version now
func admits(r *rig) bool {
	for _, s := range r.core.Host(r.prod(), testVersion).Sizes {
		if s.Name == "canary" {
			return s.Admits
		}
	}
	return false
}

// unitOf is the scope unit a record names
func unitOf(rec records.Record) string {
	return filepath.Base(rec.Cgroup)
}

// gone checks a record ended with reason at, and that the core freed its slot
func gone(t *testing.T, r *rig, id, reason string, at time.Time) {
	t.Helper()
	got := r.record(id)
	if got.State != records.StateGone || got.EndReason != reason {
		t.Errorf("VM %s reads %s %s, want gone %s", id, got.State, got.EndReason, reason)
	}
	if !at.IsZero() && !got.EndedAt.Equal(at) {
		t.Errorf("VM %s ended at %v, want %v", id, got.EndedAt, at)
	}
	if !got.SlotAt.IsZero() && got.SlotFreedAt.IsZero() {
		t.Errorf("VM %s's slot was never freed", id)
	}
}

func TestStaysCordonedWithoutHostTable(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		breakIt    func(r *rig)
		mendIt     func(r *rig)
	}{
		{"host table missing", "host table missing",
			func(r *rig) { r.hashErr = errors.New("table inet bugnet_host is not loaded") },
			func(r *rig) { r.hashErr = nil }},
		{"host table changed", "host table changed",
			func(r *rig) { r.hash = "0badc0de" }, func(r *rig) { r.hash = shippedHash }},
		{"jail tmpfs without nosuid", "lacks nosuid",
			func(r *rig) {
				r.mount.Options = slices.DeleteFunc(slices.Clone(r.mount.Options),
					func(o string) bool { return o == "nosuid" })
			},
			func(r *rig) { r.mount.Options = append(r.mount.Options, "nosuid") }},
		{"jail tmpfs with noexec", "has noexec",
			func(r *rig) { r.mount.Options = append(slices.Clone(r.mount.Options), "noexec") },
			func(r *rig) {
				r.mount.Options = slices.DeleteFunc(r.mount.Options,
					func(o string) bool { return o == "noexec" })
			}},
		{"jail tmpfs of another size", "lacks size=12582912k",
			func(r *rig) {
				r.mount.Options = slices.Clone(r.mount.Options)
				r.mount.Options[3] = "size=1048576k"
			},
			func(r *rig) { r.mount.Options[3] = "size=12582912k" }},
		{"jail folder on no tmpfs", "not tmpfs",
			func(r *rig) { r.mount.FSType = "ext4" }, func(r *rig) { r.mount.FSType = "tmpfs" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.set(func() { tc.breakIt(r) })
			rep := r.recover()
			if !rep.Cordoned || !strings.Contains(rep.Reason, tc.line) {
				t.Fatalf("the report reads cordoned %v %q, want %q", rep.Cordoned, rep.Reason,
					tc.line)
			}
			r.core.Sweep()
			if !hasLine(r.core.Problems(), tc.line) {
				t.Errorf("no problem line %q: %v", tc.line, r.core.Problems())
			}
			_, err := r.core.Create(context.Background(), r.prod(),
				req("k", "canary", time.Hour))
			if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED {
				t.Errorf("a create answered %v, want cordoned", err)
			}
			// an operator's uncordon leaves it, the next check once it reads right clears it
			r.core.Uncordon()
			r.core.Sweep()
			if admits(r) {
				t.Error("admission opened after an uncordon with the host still wrong")
			}
			r.set(func() { tc.mendIt(r) })
			r.core.Sweep()
			if !admits(r) {
				t.Errorf("admission stays closed once the host reads right: %v",
					r.core.Problems())
			}
		})
	}
	t.Run("a host that reads right opens admission", func(t *testing.T) {
		r := newRig(t)
		if rep := r.recover(); rep.Cordoned || rep.Reason != "" {
			t.Errorf("the report reads cordoned %v %q", rep.Cordoned, rep.Reason)
		}
		r.core.Sweep()
		if !admits(r) {
			t.Errorf("admission is closed: %v", r.core.Problems())
		}
	})
}

func TestEarlierBootIsHostReboot(t *testing.T) {
	r := newRig(t)
	a := r.vm(spec{key: "a", boot: earlierBoot, slot: 0})
	b := r.vm(spec{key: "b", boot: earlierBoot, slot: 1, state: records.StateDegraded})
	// a VM made after the last heartbeat ended no earlier than it began
	late := r.vm(spec{key: "late", boot: earlierBoot, slot: 2})
	late.CreatedAt = t0.Add(5 * time.Second)
	if err := r.store.Put(late); err != nil {
		t.Fatal(err)
	}
	rep := r.recover()
	gone(t, r, a.ID, records.EndHostReboot, t0)
	gone(t, r, b.ID, records.EndHostReboot, t0)
	gone(t, r, late.ID, records.EndHostReboot, late.CreatedAt)
	if len(rep.Ended) != 3 || rep.Ended[a.ID] != records.EndHostReboot || rep.Adopted != 0 {
		t.Errorf("the report reads %+v", rep)
	}
	// what a reboot left on disk goes, each VM's volume
	for _, rec := range []records.Record{a, b, late} {
		if slices.Contains(r.pool.ids(), rec.ThinID) {
			t.Errorf("VM %s's volume %d stays", rec.ID, rec.ThinID)
		}
	}
}

func TestOverdueLifetimesFirst(t *testing.T) {
	r := newRig(t)
	// made an hour before the last beat with half an hour to live, past its expiry now
	over := r.vm(spec{key: "over", slot: 0, life: 30 * time.Minute, alive: true})
	paused := r.vm(spec{key: "paused", slot: 1, life: 30 * time.Minute, alive: true,
		paused: true})
	live := r.vm(spec{key: "live", slot: 2, alive: true})
	// one that ended on its own before its expiry ends by why it ended
	early := r.vm(spec{key: "early", slot: 3, life: 30 * time.Minute, waiter: true})
	at := early.ExpiresAt.Add(-time.Minute)
	r.waiters.end(early, &waiter.Status{PID: early.PID, At: at})
	rep := r.recover()
	gone(t, r, over.ID, records.EndLifetime, r.clock())
	gone(t, r, paused.ID, records.EndLifetime, r.clock())
	gone(t, r, early.ID, records.EndGuestExit, at)
	if got := r.record(live.ID); got.State != records.StateRunning || rep.Adopted != 1 {
		t.Errorf("the live VM reads %s, %d adopted", got.State, rep.Adopted)
	}
	steps := r.steps()
	for _, rec := range []records.Record{over, paused} {
		kill := index(steps, "kill "+unitOf(rec))
		if kill < 0 || kill > index(steps, "ping "+live.ID) {
			t.Errorf("VM %s did not end before the adoption: %v", rec.ID, steps)
		}
		if slices.Contains(steps, "ping "+rec.ID) {
			t.Errorf("the overdue VM %s was pinged as one to adopt", rec.ID)
		}
	}
	if slices.Contains(steps, "resume") {
		t.Errorf("the paused VM was resumed to end it: %v", steps)
	}
}

func TestAdoptSilentAgentAsDegraded(t *testing.T) {
	r := newRig(t)
	silent := r.vm(spec{key: "silent", slot: 0, alive: true})
	fine := r.vm(spec{key: "fine", slot: 1, alive: true, state: records.StateDegraded})
	// a VM the core paused while idle reads running and is not pinged
	paused := r.vm(spec{key: "paused", slot: 2, alive: true, paused: true,
		state: records.StateDegraded})
	r.agents.setSilent(silent.ID, true)
	rep := r.recover()
	if rep.Adopted != 3 || rep.Degraded != 1 || len(rep.Ended) != 0 {
		t.Errorf("the report reads %+v, want 3 adopted and 1 degraded", rep)
	}
	for id, want := range map[string]records.State{silent.ID: records.StateDegraded,
		fine.ID: records.StateRunning, paused.ID: records.StateRunning} {
		if got := r.record(id); got.State != want {
			t.Errorf("VM %s reads %s on disk, want %s", id, got.State, want)
		}
		if got, err := r.core.Get(r.prod(), id); err != nil || got.State != want {
			t.Errorf("the core reads VM %s %s, %v, want %s", id, got.State, err, want)
		}
	}
	if slices.Contains(r.steps(), "ping "+paused.ID) {
		t.Error("recovery pinged the paused VM")
	}
	// the core pings the silent VM every sweep and never kills it
	for range 3 {
		r.clearLog()
		r.advance(10 * time.Second)
		r.core.Sweep()
		steps := r.steps()
		if !slices.Contains(steps, "ping "+silent.ID) {
			t.Errorf("a sweep did not ping the degraded VM: %v", steps)
		}
		if slices.Contains(steps, "kill "+unitOf(silent)) {
			t.Fatalf("the degraded VM was killed: %v", steps)
		}
	}
	if got, _ := r.core.Get(r.prod(), silent.ID); got.State != records.StateDegraded {
		t.Errorf("the silent VM reads %s 30s on", got.State)
	}
	r.agents.setSilent(silent.ID, false)
	r.advance(10 * time.Second)
	r.core.Sweep()
	if got := r.record(silent.ID); got.State != records.StateRunning {
		t.Errorf("the VM whose agent answers again reads %s", got.State)
	}
}

func TestGoneProcessReason(t *testing.T) {
	stAt := t0.Add(-10 * time.Minute)
	for _, tc := range []struct {
		name   string
		st     *waiter.Status
		ev     cgroup.MemEvents
		waiter bool
		want   string
		at     time.Time
	}{
		{"oom grown", &waiter.Status{Signaled: true, Signal: 9, At: stAt},
			cgroup.MemEvents{OOM: 1, OOMKill: 1}, true, records.EndOOM, stAt},
		{"oom_kill grown alone", &waiter.Status{Signaled: true, Signal: 9, At: stAt},
			cgroup.MemEvents{OOMKill: 1}, true, records.EndHostOOM, stAt},
		{"exit 0 after a guest reset", &waiter.Status{At: stAt}, cgroup.MemEvents{}, true,
			records.EndGuestExit, stAt},
		{"a signal", &waiter.Status{Signaled: true, Signal: 11, At: stAt}, cgroup.MemEvents{},
			true, records.EndVMMCrash, stAt},
		{"an error exit", &waiter.Status{Code: 1, At: stAt}, cgroup.MemEvents{}, true,
			records.EndVMMCrash, stAt},
		{"a status with the waiter gone", &waiter.Status{At: stAt}, cgroup.MemEvents{}, false,
			records.EndGuestExit, stAt},
		{"no status from a waiter that holds", nil, cgroup.MemEvents{}, true,
			records.EndVMMCrash, time.Time{}},
		{"no status and oom from a waiter that holds", nil, cgroup.MemEvents{OOM: 1}, true,
			records.EndOOM, time.Time{}},
		{"process and waiter gone with no status", nil, cgroup.MemEvents{OOM: 1}, false,
			records.EndDaemonLost, t0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			rec := r.vm(spec{key: "k", slot: 0, waiter: tc.waiter})
			if tc.st != nil {
				st := *tc.st
				st.PID = rec.PID
				r.waiters.end(rec, &st)
			}
			r.cgroups.setEvents(unitOf(rec), tc.ev)
			at := tc.at
			if at.IsZero() {
				at = r.clock()
			}
			rep := r.recover()
			gone(t, r, rec.ID, tc.want, at)
			if rep.Ended[rec.ID] != tc.want {
				t.Errorf("the report names %q", rep.Ended[rec.ID])
			}
			if slices.Contains(r.parts.list("scope"), unitOf(rec)) {
				t.Error("the VM's scope stays")
			}
		})
	}
	t.Run("a VM adopted after an earlier restart powers off", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "k", slot: 0, alive: true})
		if rep := r.recover(); rep.Adopted != 1 {
			t.Fatalf("the first recovery adopted %d", rep.Adopted)
		}
		// the core stops, then the guest's poweroff -f resets it and its waiter writes exit 0
		r.core.Close()
		r.advance(time.Minute)
		at := r.clock()
		r.waiters.end(rec, &waiter.Status{PID: rec.PID, At: at})
		r.advance(time.Minute)
		rep := r.recover()
		gone(t, r, rec.ID, records.EndGuestExit, at)
		if rep.Ended[rec.ID] != records.EndGuestExit {
			t.Errorf("the report names %q", rep.Ended[rec.ID])
		}
	})
}

func TestAdmissionWaitsForChrony(t *testing.T) {
	r := newRig(t)
	r.set(func() { r.synced = false })
	rep := r.recover()
	if !rep.Cordoned || rep.Reason != "chrony unsynced" {
		t.Fatalf("the report reads cordoned %v %q, want chrony unsynced alone", rep.Cordoned,
			rep.Reason)
	}
	// every other step is done, the templates read back and recovery over
	if slices.Contains(r.steps(), "reload templates") == false {
		t.Error("the templates were not read back")
	}
	for range 3 {
		r.advance(10 * time.Second)
		r.core.Sweep()
		if admits(r) {
			t.Fatal("admission opened with chrony unsynced")
		}
	}
	if lines := r.core.Problems(); !hasLine(lines, "chrony unsynced") ||
		hasLine(lines, "recovery") {
		t.Errorf("the problem lines read %v, want chrony unsynced alone", lines)
	}
	r.set(func() { r.synced = true })
	if admits(r) {
		t.Error("admission opened before the next check")
	}
	r.advance(10 * time.Second)
	r.core.Sweep()
	if !admits(r) {
		t.Fatalf("admission stays closed with chrony synced: %v", r.core.Problems())
	}
	if _, err := r.core.Create(context.Background(), r.prod(),
		req("k", "canary", time.Hour)); err != nil {
		t.Errorf("a create once chrony synced: %v", err)
	}
}

func TestCreatingTornDown(t *testing.T) {
	r := newRig(t)
	now := r.vm(spec{key: "now", state: records.StateCreating})
	before := r.vm(spec{key: "before", state: records.StateCreating, boot: earlierBoot})
	// the slot its create built is named by no record, as the record lacks it until running
	r.parts.add("scope", "bugnet-vm-bn0-00000abc.scope")
	r.parts.add("netns", "bn0")
	r.parts.add("jail", "bn0-00000abc")
	rep := r.recover()
	for _, rec := range []records.Record{now, before} {
		gone(t, r, rec.ID, records.EndCreateFailed, time.Time{})
		if rep.Ended[rec.ID] != records.EndCreateFailed {
			t.Errorf("the report names %q for %s", rep.Ended[rec.ID], rec.ID)
		}
	}
	if left := append(append(r.parts.list("scope"), r.parts.list("netns")...),
		r.parts.list("jail")...); len(left) != 0 {
		t.Errorf("the create's slot stays: %v", left)
	}
	r.core.Sweep()
	got, err := r.core.Create(context.Background(), r.prod(), req("now", "canary", time.Hour))
	if err != nil || got.State != records.StateGone || got.EndReason != records.EndCreateFailed {
		t.Errorf("a retry of the key answers %s %s, %v, want the tombstone", got.State,
			got.EndReason, err)
	}
}

func TestOrphansReclaimed(t *testing.T) {
	r := newRig(t)
	lab := r.vm(spec{key: "lab", client: "lab", slot: 4, alive: true})
	// a tombstone whose slot its core never freed keeps its parts until the core frees them
	ended := r.vm(spec{key: "ended", slot: 5, waiter: true})
	ended.State, ended.EndReason, ended.EndedAt = records.StateGone, records.EndDestroyed, t0
	if err := r.store.Put(ended); err != nil {
		t.Fatal(err)
	}
	r.parts.add("scope", "bugnet-vm-bn9-0000000a.scope")
	r.parts.add("netns", "bn9")
	r.parts.add("jail", "bn9-0000000a")
	r.parts.add("helper", "/helpers/helper-201009-0123456789abcdef")
	// names that are no slot's netns stay
	for _, ns := range []string{"bntest-1", "bnscratch-2", "bn01", "other"} {
		r.parts.add("netns", ns)
	}
	stray := records.VMID(core.SelfClient, core.MainDeployment, "pruned")
	orphanVol := r.pool.add(false)
	pending := r.pool.add(true)
	tplDir := filepath.Join(r.cfg.Firecracker.TemplatesDir, testVersion, "canary")
	if err := os.MkdirAll(tplDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{filepath.Join(tplDir, ".copy-0123456789abcdef"),
		filepath.Join(tplDir, "mem"), filepath.Join(r.cfg.Relay.CertDir, ".gate-12345"),
		filepath.Join(r.cfg.Relay.CertDir, "gate.pem"),
		r.store.SlotExitPath("bn9-0000000a"), r.store.SlotErrPath("bn9-0000000a"),
		r.store.ExitPath(stray), r.store.ErrPath(stray), r.store.ExitPath(lab.ID)} {
		if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	rep := r.recover()
	// a scope, netns, jail, helper group, copy, gate file, slot, stray VM and three volumes
	if rep.Orphans != 11 {
		t.Errorf("the report counts %d orphans, want 11: %v", rep.Orphans, r.steps())
	}
	if got := r.parts.list("scope"); !slices.Equal(got, []string{unitOf(lab)}) {
		t.Errorf("the scopes left are %v, want the lab VM's", got)
	}
	if got := r.parts.list("netns"); !slices.Equal(got,
		[]string{"bn01", "bn4", "bnscratch-2", "bntest-1", "other"}) {
		t.Errorf("the netns left are %v", got)
	}
	if got := r.parts.list("jail"); !slices.Equal(got, []string{filepath.Base(filepath.Dir(
		lab.Jail))}) {
		t.Errorf("the jails left are %v", got)
	}
	if got := r.parts.list("helper"); len(got) != 0 {
		t.Errorf("the helper groups left are %v", got)
	}
	vols := r.pool.ids()
	for _, id := range []uint32{orphanVol, pending, ended.ThinID} {
		if slices.Contains(vols, id) {
			t.Errorf("volume %d stays", id)
		}
	}
	if !slices.Contains(vols, lab.ThinID) || !slices.Contains(vols, 7) {
		t.Errorf("the volumes left are %v, want the lab VM's and the template's", vols)
	}
	relay := r.cfg.Relay.CertDir
	for f, want := range map[string]bool{
		filepath.Join(tplDir, ".copy-0123456789abcdef"): false,
		filepath.Join(tplDir, "mem"):                    true,
		filepath.Join(relay, ".gate-12345"):             false,
		filepath.Join(relay, "gate.pem"):                true,
		r.store.SlotExitPath("bn9-0000000a"):            false,
		r.store.SlotErrPath("bn9-0000000a"):             false,
		r.store.ExitPath(stray):                         false,
		r.store.ErrPath(stray):                          false,
		r.store.ExitPath(lab.ID):                        true,
	} {
		if _, err := os.Stat(f); (err == nil) != want {
			t.Errorf("%s stays %v, want %v", f, err == nil, want)
		}
	}
	if got, err := r.core.Get(r.prod(), lab.ID); err != nil ||
		got.State != records.StateRunning {
		t.Errorf("the core reads the lab VM %s, %v", got.State, err)
	}
	if slices.Contains(r.steps(), "kill "+unitOf(lab)) {
		t.Error("the lab VM was killed")
	}
	gone(t, r, ended.ID, records.EndDestroyed, t0)
}

func TestTemplatesReloadBeforeAdmission(t *testing.T) {
	t.Run("the templates read back before admission opens", func(t *testing.T) {
		r := newRig(t)
		var cordoned bool
		r.tpls.onReload = func() { cordoned = r.core.Host(r.prod(), testVersion).Cordoned }
		rep := r.recover()
		steps := r.steps()
		attach := index(steps, "attach "+r.pool.origins[0])
		reload := index(steps, "reload templates")
		if attach < 0 || reload < 0 || attach > reload {
			t.Errorf("the base and the templates read back as %v, want the base first", steps)
		}
		if !cordoned {
			t.Error("admission was open while the templates read back")
		}
		r.core.Sweep()
		if rep.Cordoned || !admits(r) {
			t.Errorf("admission closed once the templates read back: %v", r.core.Problems())
		}
	})
	t.Run("templates that do not read back keep admission closed", func(t *testing.T) {
		r := newRig(t)
		r.tpls.reloadErr = errors.New("template 2026.12.1/canary: no such file")
		rep := r.recover()
		if !rep.Cordoned || !strings.Contains(rep.Reason, "templates not read back") {
			t.Fatalf("the report reads cordoned %v %q", rep.Cordoned, rep.Reason)
		}
		r.core.Sweep()
		if admits(r) {
			t.Fatal("admission opened with the templates unread")
		}
		r.tpls.mu.Lock()
		r.tpls.reloadErr = nil
		r.tpls.mu.Unlock()
		r.core.Sweep()
		if !admits(r) {
			t.Errorf("admission stays closed once the templates read back: %v",
				r.core.Problems())
		}
	})
	t.Run("a base that does not attach keeps admission closed", func(t *testing.T) {
		r := newRig(t)
		r.pool.attachErr = errors.New("losetup: no such file")
		rep := r.recover()
		if !rep.Cordoned || !strings.Contains(rep.Reason, "origins not attached") {
			t.Fatalf("the report reads cordoned %v %q", rep.Cordoned, rep.Reason)
		}
		r.pool.mu.Lock()
		r.pool.attachErr = nil
		r.pool.mu.Unlock()
		r.core.Sweep()
		if !admits(r) {
			t.Errorf("admission stays closed once the base attached: %v", r.core.Problems())
		}
	})
}

func TestRecoveryBeforePoolFill(t *testing.T) {
	r := newRig(t)
	live := r.vm(spec{key: "live", slot: 0, alive: true})
	// an end whose teardown fails again keeps its number held past recovery
	stuck := r.vm(spec{key: "stuck", slot: 1, waiter: true})
	stuck.State, stuck.EndReason, stuck.EndedAt = records.StateGone, records.EndDestroyed, t0
	if err := r.store.Put(stuck); err != nil {
		t.Fatal(err)
	}
	r.slots.setStuck(1, true)
	ended := r.vm(spec{key: "ended", slot: 2})
	c := r.start()
	// a pool fill before recovery builds nothing
	c.FillPool()
	if got := r.slots.built(); len(got) != 0 {
		t.Fatalf("the pool built slots %v before recovery", got)
	}
	rep, err := Run(context.Background(), r.deps())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Adopted != 1 || rep.Ended[ended.ID] != records.EndDaemonLost {
		t.Errorf("the report reads %+v", rep)
	}
	c.Sweep()
	c.FillPool()
	want := len(r.cfg.Sizes)
	deadline := time.Now().Add(10 * time.Second)
	for len(r.slots.built()) < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	built := r.slots.built()
	if len(built) != want {
		t.Fatalf("the pool built %v, want %d slots", built, want)
	}
	for _, n := range built {
		if n == live.Slot || n == stuck.Slot {
			t.Errorf("a pooled slot took number %d, which a recovered record holds", n)
		}
	}
	if !slices.Contains(built, ended.Slot) {
		t.Errorf("the pool never took number %d, freed by its end: %v", ended.Slot, built)
	}
	// the core retries the stuck teardown under its own line, recovery adds none
	if lines := c.Problems(); !hasLine(lines, "core teardown bn1-") ||
		hasLine(lines, "recovery "+stuck.ID) {
		t.Errorf("the lines for the stuck teardown read %v", lines)
	}
}

func TestRunNeedsItsParts(t *testing.T) {
	r := newRig(t)
	r.start()
	for name, breakIt := range map[string]func(d *Deps){
		"no boot id": func(d *Deps) { d.BootID = "" },
		"no pool":    func(d *Deps) { d.Pool = nil },
		"no core":    func(d *Deps) { d.Core = nil },
		"no records": func(d *Deps) { d.Records = nil },
	} {
		d := r.deps()
		breakIt(&d)
		if _, err := Run(context.Background(), d); err == nil {
			t.Errorf("%s: Run answered nil", name)
		}
	}
	if h := r.core.Host(r.prod(), testVersion); !h.Cordoned ||
		!strings.Contains(h.CordonReason, "recovery") {
		t.Errorf("a failed recovery left the core cordoned %v %q", h.Cordoned, h.CordonReason)
	}
}

func TestARefusedEndIsALineAndKeepsItsSlot(t *testing.T) {
	r := newRig(t)
	bad := r.vm(spec{key: "bad", slot: 0})
	// a jail outside the jail folder is no slot's, so the core takes no end of it
	bad.Jail = "/elsewhere/bn0-00000001/firecracker/bn0-00000001/root"
	if err := r.store.Put(bad); err != nil {
		t.Fatal(err)
	}
	rep := r.recover()
	if _, ok := rep.Ended[bad.ID]; ok {
		t.Errorf("the report ends the record the core refused: %+v", rep)
	}
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "recovery "+bad.ID+" end") {
		t.Errorf("no line for the refused end: %v", r.core.Problems())
	}
	if got := r.record(bad.ID); got.State != records.StateRunning {
		t.Errorf("the refused record reads %s", got.State)
	}
	r.core.FillPool()
	deadline := time.Now().Add(10 * time.Second)
	for len(r.slots.built()) < len(r.cfg.Sizes) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if built := r.slots.built(); slices.Contains(built, bad.Slot) || len(built) == 0 {
		t.Errorf("the pool built %v, which must skip number %d", built, bad.Slot)
	}
}

func TestHeartbeatUnread(t *testing.T) {
	t.Run("a start with no record needs none", func(t *testing.T) {
		r := newRig(t)
		if err := os.Remove(filepath.Join(r.dir, "heartbeat")); err != nil {
			t.Fatal(err)
		}
		r.recover()
		r.core.Sweep()
		if hasLine(r.core.Problems(), "heartbeat") {
			t.Errorf("a line for a heartbeat no end needed: %v", r.core.Problems())
		}
	})
	t.Run("an unseen end with no heartbeat reads now", func(t *testing.T) {
		r := newRig(t)
		if err := os.Remove(filepath.Join(r.dir, "heartbeat")); err != nil {
			t.Fatal(err)
		}
		a := r.vm(spec{key: "a", boot: earlierBoot})
		r.recover()
		gone(t, r, a.ID, records.EndHostReboot, r.clock())
		r.core.Sweep()
		if !hasLine(r.core.Problems(), "recovery heartbeat") {
			t.Errorf("no line for the unread heartbeat: %v", r.core.Problems())
		}
	})
}
