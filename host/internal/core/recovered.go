package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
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

// HoldTemplates is recovery's hold on the templates' reload, which removes builds' temp folders
const HoldTemplates = "templates"

// ErrNotTaken is an EndRecord whose slot the core did not take, so nothing retries its teardown
var ErrNotTaken = errors.New("the core did not take the record's slot")

// ErrRecordUnread is an EndRecord whose record did not read, which ended nothing, recovery retries
var ErrRecordUnread = errors.New("the record did not read")

// holdRecorded holds the numbers the records name as the core starts, a failed read a line
func (c *Core) holdRecorded() {
	all, err := c.d.Records.All()
	c.note("records", err)
	if err == nil {
		c.HoldRecorded(all)
	}
}

// HoldRecorded holds each number an unfreed slot of all names and no one holds yet (R38)
func (c *Core) HoldRecorded(all []records.Record) {
	owner := map[int]records.Record{}
	for _, r := range all {
		if r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero() {
			continue
		}
		// two records on one number leave it to the later SlotAt
		if o, ok := owner[r.Slot]; !ok || r.SlotAt.After(o.SlotAt) {
			owner[r.Slot] = r
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for n, r := range owner {
		if !c.held[n] {
			c.held[n], c.recordHolds[n] = true, r.ID
		}
	}
	// a read that held every number makes the start's failed read good
	c.noteLocked("records", nil)
}

// BootID is the boot id the core read as it started, empty when it read none
func (c *Core) BootID() string {
	return c.bootID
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
	if err := spec.Check(); err != nil {
		return nil, fmt.Errorf("VM %s's jail is no slot's: %w", r.ID, err)
	}
	if spec.Root() != r.Jail || scope.Rel() != r.Cgroup {
		return nil, fmt.Errorf("VM %s's jail %s and scope %s are not a slot's", r.ID, r.Jail,
			r.Cgroup)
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
		return fmt.Errorf("%w: %w: %w", ErrNotTaken, ErrRecordUnread, err)
	case !ok:
		return fmt.Errorf("%w: VM %s has no record", ErrNotTaken, id)
	case r.State == records.StateGone && (r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero()):
		return nil
	}
	size, _ := c.cfg.SizeNamed(r.Size)
	gone := r.State == records.StateGone
	sl, slotErr := c.recordedSlot(r, size)
	if slotErr != nil {
		// a VM or tombstone this config cannot rebuild a slot for still ends by its scope
		if sl = keptSlot(r); sl == nil {
			return fmt.Errorf("%w: %w", ErrNotTaken, slotErr)
		}
	}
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
		err := c.end(v, reason, nil, at)
		if slotErr != nil {
			err = errors.Join(fmt.Errorf("%w: VM %s ended, its jail and netns stay: %w",
				ErrNotTaken, r.ID, slotErr), err)
		}
		return err
	}
	cancel()
	close(v.done)
	// a tombstone's disk is recovery's, which alone knows every live record's (spec 3.11)
	err = c.finishTomb(v)
	if slotErr != nil {
		err = errors.Join(fmt.Errorf("%w: VM %s's scope is killed, its jail and netns stay: %w",
			ErrNotTaken, r.ID, slotErr), err)
	}
	return err
}

// keptSlot is a record's scope alone, which an end kills while its jail and netns stay held
func keptSlot(r records.Record) *slot {
	scope := cgroup.Scope{Unit: path.Base(r.Cgroup), Slice: cgroup.VMSlice}
	if r.SlotAt.IsZero() || !r.SlotFreedAt.IsZero() || r.Cgroup == "" ||
		scope.Rel() != r.Cgroup {
		return nil
	}
	sl := &slot{n: r.Slot, name: scope.Unit, scope: scope, bound: true, kept: true}
	sl.made.scope = true
	return sl
}

// ReclaimNetns tears down a netns no record holds, its number kept from every slot until it goes
func (c *Core) ReclaimNetns(n int) error {
	ns := netslot.New(n, c.cfg.Admission.MaxVMs)
	c.mu.Lock()
	if c.held[n] {
		c.mu.Unlock()
		return fmt.Errorf("slot %d is held, so %s is no orphan", n, ns.NS)
	}
	c.held[n] = true
	c.mu.Unlock()
	sl := &slot{n: n, name: ns.NS, net: ns}
	sl.made.netns = true
	// a teardown that fails stays a leftover, which each sweep tears down again
	return c.dropSlot(sl)
}

// DeleteVolume deletes a volume no record holds, a sweep retrying it while it fails
func (c *Core) DeleteVolume(id uint32) error {
	err := c.deleteDisk(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noteLocked(fmt.Sprintf("volume %d", id), err)
	if err != nil && !slices.Contains(c.pendingDisks, id) {
		c.pendingDisks = append(c.pendingDisks, id)
	}
	return err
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

// Sweeps counts the sweeps begun, which a hold's check reads to share one wait a sweep
func (c *Core) Sweeps() uint64 {
	return c.sweeps.Load()
}

// Recovered answers an error until EndRecovery and while the templates' reload is held
func (c *Core) Recovered() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, waits := c.cordons[cordonRecovery]; waits {
		return errors.New("recovery has not finished, its orphan step may still run")
	}
	// a sweep's reload removes every build's temp folders, so no build runs while it may
	if _, waits := c.cordons[cordonHold+HoldTemplates]; waits {
		return errors.New("the templates did not read back, a sweep's reload may still run")
	}
	return nil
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
