package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// The cordons recovery holds, the first until it ran and each hold until its check passes (R38)
const (
	cordonRecovery = "recovery"
	cordonHold     = "hold "
)

// ErrNotTaken is an EndRecord the core refused before it took the VM, so nothing retries it
var ErrNotTaken = errors.New("the core did not take the record")

// holdRecorded holds every number a record's unfreed slot names, the latest SlotAt its owner (R38)
func (c *Core) holdRecorded() {
	all, err := c.d.Records.All()
	if err != nil {
		c.note("records", err)
		return
	}
	owner := map[int]records.Record{}
	for _, r := range all {
		if r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero() {
			continue
		}
		if o, ok := owner[r.Slot]; !ok || r.SlotAt.After(o.SlotAt) {
			owner[r.Slot] = r
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for n, r := range owner {
		c.held[n], c.recordHolds[n] = true, r.ID
	}
}

// recordedSlot rebuilds the slot a record holds from its jail and scope, nil once it was freed
func (c *Core) recordedSlot(r records.Record, size hostcfg.Size) (*slot, error) {
	if r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero() {
		return nil, nil
	}
	if r.Slot < 0 || r.Slot >= c.cfg.Admission.MaxVMs {
		return nil, fmt.Errorf("VM %s names slot %d of %d", r.ID, r.Slot, c.cfg.Admission.MaxVMs)
	}
	name := filepath.Base(filepath.Dir(r.Jail))
	fc := c.cfg.Firecracker
	ns := netslot.New(r.Slot, c.cfg.Admission.MaxVMs)
	ns.UID = r.UID
	scope := cgroup.VMScope(name, cgroup.LimitsFor(size,
		c.cfg.Admission.OverheadFor(size.MemoryMiB), c.cfg.IO))
	spec := jail.Spec{ID: name, UID: r.UID, GID: r.UID,
		ChrootBase: filepath.Join(fc.JailDir, name), NetNS: ns.NS,
		ParentCgroup: waiter.VMMCgroup(scope), ExecFile: filepath.Join(fc.Dir, "firecracker")}
	if err := spec.Check(); err != nil || spec.Root() != r.Jail || scope.Rel() != r.Cgroup {
		return nil, fmt.Errorf("VM %s's jail %s and scope %s are not a slot's: %v", r.ID, r.Jail,
			r.Cgroup, err)
	}
	sl := &slot{n: r.Slot, name: name, size: size, net: ns, spec: spec, scope: scope, bound: true}
	sl.made.netns, sl.made.jail, sl.made.files, sl.made.scope = true, true, true, true
	return sl, nil
}

// EndRecord ends a VM an earlier core left through the destroy path, a tombstone keeping its end
func (c *Core) EndRecord(r records.Record, reason string, at time.Time) error {
	// the disk's copy decides, so a stale one never ends a VM twice
	id := r.ID
	r, ok, err := c.d.Records.Get(id)
	switch {
	case err != nil:
		return fmt.Errorf("%w: %w", ErrNotTaken, err)
	case !ok:
		return fmt.Errorf("%w: VM %s has no record", ErrNotTaken, id)
	case r.State == records.StateGone && (r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero()):
		return nil
	}
	size, _ := c.cfg.SizeNamed(r.Size)
	sl, err := c.recordedSlot(r, size)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotTaken, err)
	}
	gone := r.State == records.StateGone
	vctx, cancel := context.WithCancel(context.Background())
	v := &vm{id: r.ID, rec: r, size: size, slot: sl, thin: r.ThinID, ctx: vctx, cancel: cancel,
		ready: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1),
		lastPing: r.LastPing}
	v.readyOnce.Do(func() { close(v.ready) })
	c.mu.Lock()
	if c.vms[r.ID] != nil || c.tombs[r.ID] != nil {
		c.mu.Unlock()
		cancel()
		return fmt.Errorf("%w: VM %s is the core's already", ErrNotTaken, r.ID)
	}
	if sl != nil {
		if c.held[sl.n] && c.recordHolds[sl.n] != r.ID {
			// a later VM holds the number, so its netns and its hold stay that VM's
			sl.shared, sl.made.netns = true, false
		} else {
			c.held[sl.n] = true
			delete(c.recordHolds, sl.n)
		}
	}
	if gone {
		v.ending, v.torn = true, sl == nil
		c.tombs[r.ID] = v
	} else {
		c.vms[r.ID] = v
	}
	c.mu.Unlock()
	if !gone {
		return c.end(v, reason, nil, at)
	}
	cancel()
	close(v.done)
	// a tombstone's disk is recovery's, which alone knows every live record's (spec 3.11)
	return c.finishTomb(v)
}

// HoldWhile keeps admission closed while check fails, each sweep checking again, its error back
func (c *Core) HoldWhile(what string, check func() error) error {
	err := check()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.holds[what] = check
		c.cordons[cordonHold+what] = err.Error()
		return err
	}
	delete(c.holds, what)
	delete(c.cordons, cordonHold+what)
	return nil
}

// checkHolds runs each hold's check again, one that passes opening its part of admission
func (c *Core) checkHolds() {
	c.mu.Lock()
	holds := maps.Clone(c.holds)
	c.mu.Unlock()
	for _, what := range slices.Sorted(maps.Keys(holds)) {
		_ = c.HoldWhile(what, holds[what])
	}
}

// EndRecovery lets admission and the slot pool start, recovery's last act (R38)
func (c *Core) EndRecovery() {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.cordons, cordonRecovery)
}

// Note keeps a failure of what as a problem line, a nil error clearing it
func (c *Core) Note(what string, err error) {
	c.note(what, err)
}
