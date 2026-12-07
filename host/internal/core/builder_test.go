package core

import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
)

func size4x8(t *testing.T, r *rig) hostcfg.Size {
	t.Helper()
	s, ok := r.cfg.SizeNamed("4x8")
	if !ok {
		t.Fatal("host.toml has no 4x8")
	}
	return s
}

// TestBuilderSlotIsCutHeldAndCharged cuts a builder's network, holds its number and charges it
func TestBuilderSlotIsCutHeldAndCharged(t *testing.T) {
	r := newRig(t)
	c := r.core
	size := size4x8(t, r)
	b, err := c.NewBuilder(context.Background(), size)
	if err != nil {
		t.Fatal(err)
	}
	bl := b.(*Builder)
	n := bl.sl.n
	if !slices.Contains(r.steps(), "cut "+strconv.Itoa(n)) {
		t.Errorf("the builder's network was not cut: %v", r.steps())
	}
	c.mu.Lock()
	held, charge := c.held[n], c.inflight[bl.charge]
	c.mu.Unlock()
	// the guest's part is what a cold boot may touch, 1 GiB of the 4x8's 8 GiB
	want := builderGuestMiB + r.cfg.Admission.OverheadFor(size.MemoryMiB) + builderHeadroomMiB
	if !held || charge != want {
		t.Errorf("slot %d held %v with %d MiB in flight, want %d", n, held, charge, want)
	}
	// a VM's create never takes the builder's number
	rec := r.create(r.prod(), "after-builder", "2x2", time.Hour)
	if rec.Slot == n {
		t.Errorf("a VM took the builder's slot %d", n)
	}
	// the scope caps the builder at its charge, the snapshot's page cache in its headroom
	if got := bl.sl.scope.Limits.MemoryMax; got != (want << 20) {
		t.Errorf("the builder's memory.max is %d, want its charge %d", got, want<<20)
	}
	if b.UID() != r.cfg.Firecracker.JailUIDBase+n || b.Jail() == nil {
		t.Errorf("uid %d jail %v", b.UID(), b.Jail())
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	held = c.held[n]
	_, charged := c.inflight[bl.charge]
	c.mu.Unlock()
	if held || charged {
		t.Errorf("after its close the builder holds slot %v, charge %v", held, charged)
	}
	if err := b.Close(); err != nil {
		t.Errorf("a second close: %v", err)
	}
}

// TestBuilderBootsUnderKVMLock moves the threads a template's boot made into the builder's leaf
func TestBuilderBootsUnderKVMLock(t *testing.T) {
	r := newRig(t)
	b, err := r.core.NewBuilder(context.Background(), size4x8(t, r))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	r.cgroups.mu.Lock()
	r.cgroups.kvm = []int{11}
	r.cgroups.mu.Unlock()
	locked := false
	err = b.KVM(func() error {
		// a load waits for the lock, so no other VM's threads land in this diff
		locked = !r.core.kvmMu.TryLock()
		r.cgroups.mu.Lock()
		r.cgroups.kvm = []int{11, 12, 13}
		r.cgroups.mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !locked {
		t.Error("the boot ran without kvmMu")
	}
	if !slices.Contains(r.steps(), "kvm threads [12 13]") {
		t.Errorf("the boot's threads were not moved: %v", r.steps())
	}
}

func TestBuilderRefusals(t *testing.T) {
	r := newRig(t)
	size := size4x8(t, r)
	// no room for the builder's charge
	r.host.set(3000, 0)
	if _, err := r.core.NewBuilder(context.Background(), size); err == nil ||
		!strings.Contains(err.Error(), "no room") || strings.Contains(err.Error(), "nil") {
		t.Errorf("a builder with no room gave %v", err)
	}
	r.host.set(12000, 0)
	// a core that has not recovered holds every recorded number still
	fresh := NewCore(r.deps)
	t.Cleanup(fresh.Close)
	if _, err := fresh.NewBuilder(context.Background(), size); err == nil ||
		!strings.Contains(err.Error(), "recovery") {
		t.Errorf("a builder before recovery gave %v", err)
	}
	// a slot that fails to build gives its number and charge back
	r.fail = "cut " + strconv.Itoa(0)
	if _, err := r.core.NewBuilder(context.Background(), size); err == nil {
		t.Fatal("a builder whose cut failed was made")
	}
	r.fail = ""
	r.core.mu.Lock()
	held, inflight := len(r.core.held), len(r.core.inflight)
	r.core.mu.Unlock()
	if held != 0 || inflight != 0 {
		t.Errorf("a failed builder left %d numbers and %d charges", held, inflight)
	}
}

// TestBuilderOfEverySizeOnTheServer admits a builder of each shipped size on the idle server
func TestBuilderOfEverySizeOnTheServer(t *testing.T) {
	r := newRig(t)
	// free -m on 62.210.129.131 with nothing running, 2026-12-07
	r.host.mu.Lock()
	r.host.total, r.host.avail = 15963, 15392
	r.host.mu.Unlock()
	r.core.Sweep()
	for _, s := range r.cfg.Sizes {
		charge := builderChargeMiB(r.cfg, s)
		if charge > int64(s.MemoryMiB)+r.cfg.Admission.OverheadFor(s.MemoryMiB)+builderHeadroomMiB {
			t.Errorf("a %s builder is charged %d MiB, over its whole guest", s.Name, charge)
		}
		b, err := r.core.NewBuilder(context.Background(), s)
		if err != nil {
			t.Errorf("size %s, charge %d MiB: %v", s.Name, charge, err)
			continue
		}
		t.Logf("size %s: a builder of %d MiB", s.Name, charge)
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := r.cfg.SizeNamed("4x12"); !ok {
		t.Error("host.toml has no 4x12, the size the old charge could never admit")
	}
}

// TestUsingCountsTheVersion counts creates apart from VMs, records the core does not hold too
func TestUsingCountsTheVersion(t *testing.T) {
	r := newRig(t)
	r.create(r.prod(), "u1", "2x2", time.Hour)
	r.create(r.prod(), "u2", "canary", time.Hour)
	if vms, creating := r.core.Using(testVersion); vms != 2 || creating != 0 {
		t.Errorf("Using %s gave %d VMs and %d creates, want 2 and 0", testVersion, vms, creating)
	}
	if vms, creating := r.core.Using("2026.11.9"); vms != 0 || creating != 0 {
		t.Errorf("another version reads %d and %d", vms, creating)
	}
	// a running record the core does not hold, as an unadopted VM leaves, counts
	rec := records.Record{ID: records.VMID(SelfClient, "main", "orphan"), Key: "orphan",
		Client: SelfClient, Deployment: "main", Size: "2x2", ImageVersion: "2026.11.9",
		State: records.StateRunning, CreatedAt: t0, ExpiresAt: t0.Add(time.Hour)}
	if err := r.store.Put(rec); err != nil {
		t.Fatal(err)
	}
	if vms, _ := r.core.Using("2026.11.9"); vms != 1 {
		t.Errorf("an unheld record of 2026.11.9 counts %d", vms)
	}
}

// TestClonesCheckAsTheLab runs a template check through the core's own creates, as the lab
func TestClonesCheckAsTheLab(t *testing.T) {
	r := newRig(t)
	r.agents.script(agentwire.CallExec, func(_ context.Context, rec records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
		// each clone reads its own id as its random bytes, machine and boot id
		u := strings.Repeat(rec.ID[3:7], 16)
		body := "tmp=1777 0\nrand=" + u + "\nmachine=" + rec.ID + "\nboot=" + rec.ID +
			"\nhostname=bugnet\nhosts=1\nhostkey=" + rec.ID + "\n"
		return envelope.End{Code: envelope.CodeOK, HasExit: true},
			out(envelope.Envelope{Kind: envelope.KindOut, Body: []byte(body)})
	})
	k, err := r.core.Clones()
	if err != nil {
		t.Fatal(err)
	}
	problems, err := templates.Check(context.Background(), k, testVersion, "4x8")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Errorf("two clones of a good template gave %v", problems)
	}
	all, err := r.store.All()
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for _, rec := range all {
		if rec.Deployment != CheckDeployment {
			continue
		}
		seen++
		if rec.Client != "lab" || rec.State != records.StateGone ||
			rec.EndReason != records.EndDestroyed || rec.Size != "4x8" {
			t.Errorf("a clone's record %+v", rec)
		}
	}
	if seen != 2 {
		t.Errorf("the check made %d clones, want 2", seen)
	}
}
