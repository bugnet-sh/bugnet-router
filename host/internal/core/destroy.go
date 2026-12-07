package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// end ends a VM without calling its VMM, so a paused or hung one ends alike (spec 3.9)
func (c *Core) end(v *vm, reason string, evidence json.RawMessage, at time.Time) error {
	c.mu.Lock()
	if v.ending {
		c.mu.Unlock()
		<-v.done
		return nil
	}
	v.ending = true
	if v.timer != nil {
		v.timer.Stop()
	}
	// at is the end's own time, as the waiter wrote it, or now
	now := c.now()
	if at.IsZero() || at.After(now) {
		at = now
	}
	rec := v.rec
	rec.State, rec.EndReason, rec.EndedAt = records.StateGone, reason, at.UTC()
	rec.Paused, rec.LastPing = false, v.lastPing.UTC()
	if v.lastPing.IsZero() {
		rec.LastPing = time.Time{}
	}
	if len(evidence) > 0 {
		rec.Evidence = evidence
	}
	v.rec = rec
	c.mu.Unlock()
	defer close(v.done)
	var errs []error
	// the tombstone reaches the disk before the kill, so a crash in the teardown keeps why (3.2)
	if err := c.save(v); err != nil {
		errs = append(errs, err)
	}
	// the VM's context ends its helpers and any VMM act in flight, so ops is free soon
	v.cancel()
	v.ops.Lock()
	defer v.ops.Unlock()

	sl := v.slot
	// the disk goes with the VM, so its pages are dropped before a killed VMM's close writes them
	if v.thin != 0 {
		_ = c.d.Disks.Discard(v.thin)
	}
	if sl != nil && sl.made.scope {
		// cgroup.kill ends Firecracker, its waiter and any jailer, with no pid trusted
		if err := c.d.Cgroups.Kill(sl.scope); err != nil {
			errs = append(errs, err)
		}
	}
	// the memory binds leave the jail before it goes, then the slot, then the disk no one holds
	if v.mem.Cleanup != nil {
		if err := v.mem.Cleanup(); err != nil {
			errs = append(errs, err)
		}
	}
	torn := true
	if sl != nil {
		err := c.teardownSlot(sl)
		c.note("teardown "+sl.name, err)
		if err != nil {
			errs, torn = append(errs, err), false
		}
	}
	if v.thin != 0 {
		if err := c.deleteDisk(v.thin); err != nil {
			errs = append(errs, err)
			c.mu.Lock()
			c.pendingDisks = append(c.pendingDisks, v.thin)
			c.noteLocked(fmt.Sprintf("volume %d", v.thin), err)
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	// only a slot torn down is freed, until then whois names the VM for its traffic
	if sl != nil && torn && !sl.kept {
		v.rec.SlotFreedAt = c.now().UTC()
	}
	v.torn = torn
	// the VM reads as its tombstone until the disk holds its end, its slot number held as long
	delete(c.vms, v.id)
	delete(c.inflight, v.id)
	c.tombs[v.id] = v
	c.mu.Unlock()
	v.readyOnce.Do(func() { close(v.ready) })
	if err := c.settle(v); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// settle writes an ended VM's tombstone, then frees its slot number once torn down and on disk
func (c *Core) settle(v *vm) error {
	err := c.save(v)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil || !v.torn || c.tombs[v.id] != v {
		return err
	}
	// the number is free only once the disk says the slot was freed, so recovery never takes it
	if v.slot != nil && !v.slot.shared && !v.slot.kept {
		delete(c.held, v.slot.n)
	}
	delete(c.tombs, v.id)
	return nil
}

// watch ends the VM once its Firecracker's pidfd reads, by what its waiter wrote (spec 3.11)
func (c *Core) watch(v *vm) {
	exited := v.slot.exited
	c.bg.Go(func() {
		select {
		case <-exited:
		case <-v.ctx.Done():
			return
		case <-c.closing:
			return
		}
		deadline := time.Now().Add(c.statusWait)
		for {
			st, ok, err := c.d.Waiters.Status(c.d.Records.ExitPath(v.id))
			if ok && err == nil {
				c.vmmEnded(v, &st)
				return
			}
			if time.Now().After(deadline) {
				// no status in time while the core ran, under the daily cap (spec 3.11)
				c.vmmEnded(v, nil)
				return
			}
			select {
			case <-v.ctx.Done():
				return
			case <-c.closing:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	})
}

// vmmEnded ends a VM whose VMM ended on its own, by memory.events, then the waiter's status
func (c *Core) vmmEnded(v *vm, st *waiter.Status) {
	ev, err := c.d.Cgroups.Events(v.slot.scope)
	reason := ""
	if err == nil {
		// a scope starts with no events, so every one it counts is this VM's (R7)
		reason = cgroup.ExitReason(cgroup.MemEvents{}, ev)
	}
	var at time.Time
	switch {
	case reason != "":
	case st == nil:
		reason = records.EndVMMCrash
	case !st.Signaled && st.Code == 0:
		// Firecracker exits 0 on the guest's reset, which power-off and halt take too (R8)
		reason = records.EndGuestExit
	default:
		reason = records.EndVMMCrash
	}
	if st != nil {
		at = st.At
	}
	_ = c.end(v, reason, nil, at)
}
