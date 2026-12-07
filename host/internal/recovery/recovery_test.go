package recovery

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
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
	if !slices.Contains(r.steps(), "reload templates") {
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
		// a sweep's reload removes every build's temp folders, so no build starts meanwhile
		if err := r.core.Recovered(); err == nil {
			t.Error("a template build may run while a sweep's reload may clear its folder")
		}
		r.tpls.mu.Lock()
		r.tpls.reloadErr = nil
		r.tpls.mu.Unlock()
		r.core.Sweep()
		if !admits(r) {
			t.Errorf("admission stays closed once the templates read back: %v",
				r.core.Problems())
		}
		if err := r.core.Recovered(); err != nil {
			t.Errorf("once the templates read back a build is refused: %v", err)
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
		hasLine(lines, "recovery end "+stuck.ID) {
		t.Errorf("the lines for the stuck teardown read %v", lines)
	}
}

// noBoot is a host whose boot id did not read
type noBoot struct{ fakeFacts }

func (noBoot) BootID() (string, error) { return "", errors.New("boot_id: permission denied") }

func TestRunNeedsItsParts(t *testing.T) {
	r := newRig(t)
	r.start()
	for name, breakIt := range map[string]func(d *Deps){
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
	t.Run("a core that read no boot id", func(t *testing.T) {
		r := newRig(t)
		live := r.vm(spec{key: "live", slot: 0, alive: true})
		cd := r.coreDeps()
		cd.Facts = noBoot{fakeFacts{r: r}}
		r.core = core.NewCore(cd)
		t.Cleanup(r.core.Close)
		if _, err := Run(context.Background(), r.deps()); err == nil ||
			!strings.Contains(err.Error(), "boot id") {
			t.Errorf("Run answered %v, want no boot id", err)
		}
		// no record is told from a reboot's, so none ends
		if got := r.record(live.ID); got.State != records.StateRunning ||
			!slices.Contains(r.parts.list("scope"), unitOf(live)) {
			t.Errorf("the live VM reads %s with steps %v", got.State, r.steps())
		}
	})
}

func TestARefusedEndIsALineAndKeepsItsSlot(t *testing.T) {
	r := newRig(t)
	bad := r.vm(spec{key: "bad", slot: 0})
	// a jail outside the jail folder is no slot's, so the core ends it and takes no slot of it
	bad.Jail = "/elsewhere/bn0-00000001/firecracker/bn0-00000001/root"
	if err := r.store.Put(bad); err != nil {
		t.Fatal(err)
	}
	// a tombstone whose cgroup is no VM scope's is refused whole
	odd := r.vm(spec{key: "odd", slot: 1})
	odd.Cgroup = "system.slice/other.scope"
	odd.State, odd.EndReason, odd.EndedAt = records.StateGone, records.EndDestroyed, t0
	if err := r.store.Put(odd); err != nil {
		t.Fatal(err)
	}
	rep := r.recover()
	if rep.Ended[bad.ID] != records.EndDaemonLost {
		t.Errorf("the report reads %+v, want the bad VM ended", rep)
	}
	got := r.record(bad.ID)
	if got.State != records.StateGone || !got.SlotFreedAt.IsZero() {
		t.Errorf("the bad record reads %s freed at %v, want gone and unfreed", got.State,
			got.SlotFreedAt)
	}
	if !slices.Contains(r.steps(), "kill "+unitOf(bad)) ||
		!slices.Contains(r.parts.list("netns"), "bn0") {
		t.Errorf("the end did %v and left netns %v, want its scope killed and bn0 kept",
			r.steps(), r.parts.list("netns"))
	}
	r.advance(2 * time.Hour)
	r.core.Sweep()
	for _, id := range []string{bad.ID, odd.ID} {
		if !hasLine(r.core.Problems(), "recovery end "+id) {
			t.Errorf("no line for the slot kept of %s: %v", id, r.core.Problems())
		}
	}
	r.core.FillPool()
	deadline := time.Now().Add(10 * time.Second)
	for len(r.slots.built()) < len(r.cfg.Sizes) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if built := r.slots.built(); slices.Contains(built, bad.Slot) ||
		slices.Contains(built, odd.Slot) || len(built) == 0 {
		t.Errorf("the pool built %v, which must skip numbers %d and %d", built, bad.Slot,
			odd.Slot)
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

// errFiles is a read of the host that failed, as EMFILE or EIO would fail it
var errFiles = errors.New("too many open files")

// flaky fails a read n times, or for good when n is below zero
type flaky struct {
	mu sync.Mutex
	n  int
}

func (f *flaky) fail() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n == 0 {
		return false
	}
	if f.n > 0 {
		f.n--
	}
	return true
}

func (f *flaky) set(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n = n
}

// flakyCgroups fails recovery's reads of cgroup.events as pop says
type flakyCgroups struct {
	*fakeCgroups
	pop *flaky
}

func (g flakyCgroups) Populated(s cgroup.Scope) (bool, error) {
	if g.pop.fail() {
		return false, errFiles
	}
	return g.fakeCgroups.Populated(s)
}

// flakyWaiters fails reads of /proc and of the status files as start and status say
type flakyWaiters struct {
	core.Waiters
	start, status *flaky
	// late answers no status on that many first reads of each file, as a waiter still writing it
	late int
	mu   sync.Mutex
	seen map[string]int
}

func (w *flakyWaiters) StartTime(pid int) (uint64, error) {
	if w.start != nil && w.start.fail() {
		return 0, errFiles
	}
	return w.Waiters.StartTime(pid)
}

func (w *flakyWaiters) Status(path string) (waiter.Status, bool, error) {
	if w.status != nil && w.status.fail() {
		return waiter.Status{}, false, errors.New("read status: input/output error")
	}
	w.mu.Lock()
	if w.seen == nil {
		w.seen = map[string]int{}
	}
	w.seen[path]++
	early := w.seen[path] <= w.late
	w.mu.Unlock()
	if early {
		return waiter.Status{}, false, nil
	}
	return w.Waiters.Status(path)
}

func (w *flakyWaiters) Exited(pid int) (<-chan struct{}, error) {
	if w.status != nil && w.status.fail() {
		return nil, errors.New("pidfd_open: too many open files")
	}
	return w.Waiters.Exited(pid)
}

// adopted checks the core holds a VM running, its VMM never killed
func adopted(t *testing.T, r *rig, rec records.Record) {
	t.Helper()
	if got, err := r.core.Get(r.prod(), rec.ID); err != nil ||
		got.State != records.StateRunning {
		t.Errorf("the core reads VM %s %s, %v, want it adopted running", rec.ID, got.State, err)
	}
	if slices.Contains(r.steps(), "kill "+unitOf(rec)) {
		t.Errorf("VM %s was killed: %v", rec.ID, r.steps())
	}
}

func TestUnreadReadsKeepTheVM(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pop, start int
	}{
		{"a scope that does not read once", 1, 0},
		{"a scope that never reads, its VMM matching", -1, 0},
		{"a start time that does not read once", 0, 1},
		{"a start time that does not read twice", 0, readTries - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			rec := r.vm(spec{key: "k", slot: 0, alive: true})
			r.start()
			d := r.deps()
			d.Cgroups = flakyCgroups{r.cgroups, &flaky{n: tc.pop}}
			d.Waiters = &flakyWaiters{Waiters: r.waiters, start: &flaky{n: tc.start}}
			rep, err := Run(context.Background(), d)
			if err != nil {
				t.Fatal(err)
			}
			if rep.Adopted != 1 || len(rep.Ended) != 0 || rep.Cordoned {
				t.Errorf("the report reads %+v, want the VM adopted", rep)
			}
			adopted(t, r, rec)
		})
	}
	t.Run("a start time that never reads holds admission until it does", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "k", slot: 0, alive: true})
		r.start()
		start := &flaky{n: -1}
		d := r.deps()
		d.Waiters = &flakyWaiters{Waiters: r.waiters, start: start}
		rep, err := Run(context.Background(), d)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Cordoned || !strings.Contains(rep.Reason, "VMM "+strconv.Itoa(rec.PID)+
			" of "+rec.ID+" unread") || rep.Adopted != 0 || len(rep.Ended) != 0 {
			t.Fatalf("the report reads %+v, want a hold for the unread VM", rep)
		}
		r.advance(10 * time.Second)
		r.core.Sweep()
		if got := r.record(rec.ID); got.State != records.StateRunning || admits(r) {
			t.Errorf("the VM reads %s, admits %v, want it kept and admission closed",
				got.State, admits(r))
		}
		if slices.Contains(r.steps(), "kill "+unitOf(rec)) {
			t.Fatalf("the unread VM was killed: %v", r.steps())
		}
		if !hasLine(r.core.Problems(), rec.ID+" unread") {
			t.Errorf("no line for the unread VM: %v", r.core.Problems())
		}
		start.set(0)
		r.advance(10 * time.Second)
		r.core.Sweep()
		adopted(t, r, rec)
		if !admits(r) {
			t.Errorf("admission stays closed once the VM read: %v", r.core.Problems())
		}
	})
	t.Run("an overdue VM that does not read ends by its lifetime", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "k", slot: 0, alive: true, life: 30 * time.Minute})
		r.start()
		d := r.deps()
		d.Waiters = &flakyWaiters{Waiters: r.waiters, start: &flaky{n: -1}}
		if _, err := Run(context.Background(), d); err != nil {
			t.Fatal(err)
		}
		gone(t, r, rec.ID, records.EndLifetime, r.clock())
	})
}

func TestUnreadableStatusNeverPaysDaemonLost(t *testing.T) {
	stAt := t0.Add(-10 * time.Minute)
	for _, tc := range []struct {
		name   string
		fails  int
		ev     cgroup.MemEvents
		want   string
		at     time.Time
		waiter bool
	}{
		{"a status that does not read once", 1, cgroup.MemEvents{}, records.EndGuestExit, stAt,
			false},
		{"a status that never reads", -1, cgroup.MemEvents{}, records.EndVMMCrash, time.Time{},
			false},
		{"a status that never reads after an oom", -1, cgroup.MemEvents{OOM: 1},
			records.EndOOM, time.Time{}, false},
		{"a status that never reads with the waiter holding", -1, cgroup.MemEvents{},
			records.EndVMMCrash, time.Time{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			// the guest powered off and the waiter wrote exit 0, which may not read back
			rec := r.vm(spec{key: "k", slot: 0, waiter: tc.waiter})
			r.waiters.end(rec, &waiter.Status{PID: rec.PID, At: stAt})
			r.cgroups.setEvents(unitOf(rec), tc.ev)
			r.start()
			d := r.deps()
			d.Waiters = &flakyWaiters{Waiters: r.waiters, status: &flaky{n: tc.fails}}
			rep, err := Run(context.Background(), d)
			if err != nil {
				t.Fatal(err)
			}
			at := tc.at
			if at.IsZero() {
				at = r.clock()
			}
			gone(t, r, rec.ID, tc.want, at)
			if rep.Ended[rec.ID] == records.EndDaemonLost {
				t.Error("a status that exists but did not read paid daemon_lost")
			}
			r.core.Sweep()
			if tc.fails < 0 && !hasLine(r.core.Problems(), "recovery status "+rec.ID) {
				t.Errorf("no line for the unread status: %v", r.core.Problems())
			}
		})
	}
	t.Run("a scope that never reads with no status is no daemon's loss", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "k", slot: 0})
		r.start()
		d := r.deps()
		d.Cgroups = flakyCgroups{r.cgroups, &flaky{n: -1}}
		if _, err := Run(context.Background(), d); err != nil {
			t.Fatal(err)
		}
		gone(t, r, rec.ID, records.EndVMMCrash, r.clock())
	})
}

func TestStatusLandsLate(t *testing.T) {
	r := newRig(t)
	// the guest powered off a moment ago, its waiter holds the scope and writes exit 0 now
	rec := r.vm(spec{key: "k", slot: 0, waiter: true})
	at := r.clock().Add(-time.Second)
	r.waiters.end(rec, &waiter.Status{PID: rec.PID, At: at})
	r.start()
	d := r.deps()
	// ten reads at 20 ms are 200 ms, within the 5 s the core's own watch waits
	d.Waiters = &flakyWaiters{Waiters: r.waiters, late: 10}
	if _, err := Run(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	gone(t, r, rec.ID, records.EndGuestExit, at)
}

func TestAdoptTriedAgain(t *testing.T) {
	t.Run("an adoption that fails once", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "k", slot: 0, alive: true})
		cd := r.coreDeps()
		cd.Waiters = &flakyWaiters{Waiters: r.waiters, status: &flaky{n: 1}}
		r.core = core.NewCore(cd)
		t.Cleanup(r.core.Close)
		rep, err := Run(context.Background(), r.deps())
		if err != nil {
			t.Fatal(err)
		}
		if rep.Adopted != 1 {
			t.Errorf("the report reads %+v, want the VM adopted on a second try", rep)
		}
		adopted(t, r, rec)
		r.core.Sweep()
		if hasLine(r.core.Problems(), "recovery adopt") {
			t.Errorf("a line stays for the adoption that passed: %v", r.core.Problems())
		}
	})
	t.Run("a size host.toml dropped ends the VM and its line clears", func(t *testing.T) {
		r := newRig(t)
		rec := r.vm(spec{key: "old", slot: 0, alive: true})
		rec.Size = "2x9"
		if err := r.store.Put(rec); err != nil {
			t.Fatal(err)
		}
		rep := r.recover()
		gone(t, r, rec.ID, records.EndVMMCrash, r.clock())
		if rep.Ended[rec.ID] != records.EndVMMCrash {
			t.Errorf("the report reads %+v", rep)
		}
		r.core.Sweep()
		if !hasLine(r.core.Problems(), "recovery adopt "+rec.ID) {
			t.Errorf("no line for the VM the core could not take: %v", r.core.Problems())
		}
		r.advance(2 * time.Hour)
		r.core.Sweep()
		if hasLine(r.core.Problems(), rec.ID) {
			t.Errorf("a line for the ended VM stays: %v", r.core.Problems())
		}
	})
	t.Run("a slot past a lowered max_vms ends the VM and keeps its parts", func(t *testing.T) {
		r := newRig(t)
		high := r.vm(spec{key: "high", slot: 6, alive: true})
		r.cfg.Admission.MaxVMs = 4
		rep := r.recover()
		got := r.record(high.ID)
		if got.State != records.StateGone || got.EndReason != records.EndVMMCrash ||
			!got.SlotFreedAt.IsZero() || rep.Ended[high.ID] != records.EndVMMCrash {
			t.Errorf("the VM reads %s %s freed at %v, want vmm_crash and unfreed", got.State,
				got.EndReason, got.SlotFreedAt)
		}
		r.waiters.mu.Lock()
		_, running := r.waiters.start[high.PID]
		r.waiters.mu.Unlock()
		if running {
			t.Error("the VMM on the slot no config rebuilds still runs")
		}
		for kind, name := range map[string]string{"netns": "bn6",
			"jail": filepath.Base(filepath.Dir(high.Jail))} {
			if !slices.Contains(r.parts.list(kind), name) {
				t.Errorf("the %s %s went, which only a slot's teardown removes", kind, name)
			}
		}
		r.advance(2 * time.Hour)
		r.core.Sweep()
		if !hasLine(r.core.Problems(), "recovery end "+high.ID) {
			t.Errorf("no line for the kept parts: %v", r.core.Problems())
		}
	})
}

// refusing is the production netslot.Setup rule, a slot whose netns stands is refused
type refusing struct{ *fakeSlots }

func (s refusing) Setup(sl netslot.Slot, p netslot.Policy) error {
	if slices.Contains(s.r.parts.list("netns"), sl.NS) {
		return errors.New("netslot: slot is in use, " + sl.NS + " exists")
	}
	return s.fakeSlots.Setup(sl, p)
}

func TestStuckOrphansRetried(t *testing.T) {
	r := newRig(t)
	r.parts.add("netns", "bn0")
	r.slots.setStuck(0, true)
	vol := r.pool.add(false)
	// the volume stays busy past the core's 50 tries, as a device a killed VMM still held
	r.pool.busy = 51
	cd := r.coreDeps()
	cd.Slots = refusing{r.slots}
	r.core = core.NewCore(cd)
	t.Cleanup(r.core.Close)
	rep, err := Run(context.Background(), r.deps())
	if err != nil {
		t.Fatal(err)
	}
	if rep.Orphans != 0 {
		t.Errorf("the report counts %d orphans, none of them gone", rep.Orphans)
	}
	r.core.Sweep()
	for i := range 3 {
		if _, err := r.core.Create(context.Background(), r.prod(),
			req("k"+strconv.Itoa(i), "canary", time.Hour)); err != nil {
			t.Errorf("a create after recovery: %v", err)
		}
	}
	if lines := r.core.Problems(); !hasLine(lines, "core teardown bn0") ||
		!hasLine(lines, "core volume "+strconv.Itoa(int(vol))) {
		t.Errorf("the lines read %v, want the stuck netns and volume", lines)
	}
	r.slots.setStuck(0, false)
	r.core.Sweep()
	if slices.Contains(r.parts.list("netns"), "bn0") || slices.Contains(r.pool.ids(), vol) {
		t.Errorf("a sweep left the netns %v and volumes %v", r.parts.list("netns"),
			r.pool.ids())
	}
	r.core.Sweep()
	if lines := r.core.Problems(); hasLine(lines, "bn0") || hasLine(lines, "volume") {
		t.Errorf("the lines stay once the orphans went: %v", lines)
	}
	if _, err := r.core.Create(context.Background(), r.prod(),
		req("k3", "canary", time.Hour)); err != nil {
		t.Errorf("a create once number 0 was freed: %v", err)
	}
}

func TestTemplateVolumesUnread(t *testing.T) {
	r := newRig(t)
	orphan := r.pool.add(false)
	r.tpls.volsErr = errors.New("template 2026.12.1/2x2: unexpected end of JSON input")
	rep := r.recover()
	if vols := r.pool.ids(); !slices.Contains(vols, 7) || !slices.Contains(vols, orphan) {
		t.Errorf("the volumes left are %v, want every one with the template list unread", vols)
	}
	if rep.Orphans != 0 {
		t.Errorf("the report counts %d orphans", rep.Orphans)
	}
	r.core.Sweep()
	if !hasLine(r.core.Problems(), "recovery orphan volumes") {
		t.Errorf("no line for the unread template list: %v", r.core.Problems())
	}
}

func TestRecoveryHoldsNumbersTheCoreMissed(t *testing.T) {
	r := newRig(t)
	// a tombstone the core refuses, so nothing but the start's hold keeps its number
	odd := r.vm(spec{key: "odd", slot: 0})
	odd.Cgroup = "system.slice/other.scope"
	odd.State, odd.EndReason, odd.EndedAt = records.StateGone, records.EndDestroyed, t0
	if err := r.store.Put(odd); err != nil {
		t.Fatal(err)
	}
	// a torn record fails the core's own read at its start
	torn := filepath.Join(r.dir, "vms",
		records.VMID(core.SelfClient, core.MainDeployment, "torn")+".json")
	if err := os.WriteFile(torn, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.start()
	if err := os.Remove(torn); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), r.deps()); err != nil {
		t.Fatal(err)
	}
	r.core.Sweep()
	r.core.FillPool()
	deadline := time.Now().Add(10 * time.Second)
	for len(r.slots.built()) < len(r.cfg.Sizes) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if built := r.slots.built(); slices.Contains(built, odd.Slot) || len(built) == 0 {
		t.Errorf("the pool built %v, which must skip number %d", built, odd.Slot)
	}
}
