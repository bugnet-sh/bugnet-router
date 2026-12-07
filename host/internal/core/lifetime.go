package core

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// arm sets the VM's lifetime timer to its expiry, which also the sweep checks (spec 3.9)
func (c *Core) arm(v *vm) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.ending {
		return
	}
	if v.timer != nil {
		v.timer.Stop()
	}
	v.timer = time.AfterFunc(max(v.rec.ExpiresAt.Sub(c.now()), 0), func() {
		select {
		case <-c.closing:
			return
		default:
		}
		c.mu.Lock()
		due := !c.now().Before(v.rec.ExpiresAt) && !v.ending
		c.mu.Unlock()
		if due {
			_ = c.end(v, records.EndLifetime, nil, time.Time{})
		} else {
			c.arm(v)
		}
	})
}

// Sweep is the core's 10 s round, which keeps every VM's state true without the router
func (c *Core) Sweep() {
	c.sweeps.Add(1)
	now := c.now()
	c.note("heartbeat", c.d.Heartbeat.Beat(now))
	c.refresh(now)
	c.checkExits()
	c.checkLifetimes(now)
	c.checkDisk()
	c.checkHostTable()
	c.checkHolds()
	c.updateWindow(now)
	c.watchNetwork(now)
	c.idle(now)
	c.ping(now)
	c.retryDeflates()
	c.retrySaves()
	c.prune(now)
	c.retryLeftovers()
	c.retryTombs()
	c.mu.Lock()
	c.dropSetupsLocked()
	c.mu.Unlock()
	c.computeProblems(now)
}

// running lists the VMs past their create and not ending, whose state the sweep keeps
func (c *Core) running() []*vm {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*vm
	for _, v := range c.vms {
		if !v.ending && v.rec.State != records.StateCreating && v.slot != nil {
			out = append(out, v)
		}
	}
	return out
}

// checkExits ends the VMs whose waiter wrote a status, a backstop to each VM's pidfd watch
func (c *Core) checkExits() {
	for _, v := range c.running() {
		st, ok, err := c.d.Waiters.Status(c.d.Records.ExitPath(v.id))
		if err == nil && ok {
			c.vmmEnded(v, &st)
		}
	}
}

// checkLifetimes ends every VM at or past its expiry, paused or not, timer or not
func (c *Core) checkLifetimes(now time.Time) {
	for _, v := range c.running() {
		c.mu.Lock()
		due := !now.Before(v.rec.ExpiresAt)
		c.mu.Unlock()
		if due {
			_ = c.end(v, records.EndLifetime, nil, time.Time{})
		}
	}
}

// ping asks each running VM's agent, a paused one never, and marks one silent 30 s degraded
func (c *Core) ping(now time.Time) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, pingsAtOnce)
	for _, v := range c.running() {
		c.mu.Lock()
		skip, flips := v.paused, v.flips
		c.mu.Unlock()
		if skip {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			err := c.agentCall(v.ctx, v, agentwire.Request{Call: agentwire.CallPing}, pingWait)
			c.mu.Lock()
			// a failed ping across a pause or resume, as an idle tick's, is no evidence of silence
			if v.ending || (err != nil && (v.paused || v.flips != flips)) {
				c.mu.Unlock()
				return
			}
			state := v.rec.State
			if err == nil {
				v.lastPing, v.heard = now, now
				state = records.StateRunning
			} else if now.Sub(v.heard) > silentAfter {
				state = records.StateDegraded
			}
			changed := state != v.rec.State
			v.rec.State, v.rec.LastPing = state, v.lastPing.UTC()
			c.mu.Unlock()
			if changed {
				_ = c.save(v)
			}
		})
	}
	wg.Wait()
}

// prune removes tombstones past their day with the drain's files of each (R28)
func (c *Core) prune(now time.Time) {
	// a tomb the core still holds names a slot still held, its record stays until it settles
	c.mu.Lock()
	held := slices.Collect(maps.Keys(c.tombs))
	c.mu.Unlock()
	ids, err := c.d.Records.Prune(now, c.cfg.Tombstone, held...)
	c.note("prune", err)
	if c.d.LogsDir == "" || len(ids) == 0 {
		return
	}
	es, err := os.ReadDir(c.d.LogsDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		c.note("prune", err)
	}
	for _, e := range es {
		// every file the drain keeps for a pruned VM, a rotation's temp files too (R28)
		if !slices.ContainsFunc(ids, func(id string) bool {
			return strings.HasPrefix(e.Name(), id)
		}) {
			continue
		}
		err := os.Remove(filepath.Join(c.d.LogsDir, e.Name()))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			c.note("prune", err)
		}
	}
}

// retrySaves writes each live VM's record the disk refused, so no lost write stands
func (c *Core) retrySaves() {
	c.mu.Lock()
	var vs []*vm
	for _, v := range c.vms {
		// a create's record is the create's to write, a refused one gives the admission back
		if v.unsaved && !v.ending && v.rec.State != records.StateCreating {
			vs = append(vs, v)
		}
	}
	c.mu.Unlock()
	for _, v := range vs {
		_ = c.save(v)
	}
}

// retryTombs finishes each ended VM's teardown and tombstone, freeing its number once both are done
func (c *Core) retryTombs() {
	c.mu.Lock()
	vs := slices.Collect(maps.Values(c.tombs))
	c.mu.Unlock()
	for _, v := range vs {
		_ = c.finishTomb(v)
	}
}

// finishTomb tears down an ended VM's slot if it still stands, then settles its tombstone
func (c *Core) finishTomb(v *vm) error {
	c.mu.Lock()
	sl, torn, unsaved := v.slot, v.torn, v.unsaved
	c.mu.Unlock()
	if sl != nil && !torn {
		err := c.teardownSlot(sl)
		c.note("teardown "+sl.name, err)
		if err != nil {
			if unsaved {
				_ = c.save(v)
			}
			return err
		}
		c.mu.Lock()
		v.torn = true
		if !sl.kept {
			v.rec.SlotFreedAt = c.now().UTC()
		}
		c.mu.Unlock()
	}
	return c.settle(v)
}

// noteGroupsLocked keeps the helper groups' line while any stays, err the newest failure
func (c *Core) noteGroupsLocked(err error) {
	n := len(c.helperGroups)
	switch {
	case n == 0:
		c.noteLocked("helper groups", nil)
	case err == nil:
		c.noteLocked("helper groups", fmt.Errorf("%d left", n))
	default:
		c.noteLocked("helper groups", fmt.Errorf("%d left, %w", n, err))
	}
}

// retryLeftovers finishes the pooled slots' teardowns, the disk deletes and the helper groups
func (c *Core) retryLeftovers() {
	c.mu.Lock()
	slots, disks := c.leftovers, c.pendingDisks
	c.leftovers, c.pendingDisks = nil, nil
	groups := slices.Collect(maps.Keys(c.helperGroups))
	c.mu.Unlock()
	var last error
	for _, g := range groups {
		err := helper.RemoveGroup(g)
		c.mu.Lock()
		if err == nil {
			delete(c.helperGroups, g)
		} else {
			last = err
		}
		c.mu.Unlock()
	}
	if len(groups) > 0 {
		c.mu.Lock()
		c.noteGroupsLocked(last)
		c.mu.Unlock()
	}
	for _, sl := range slots {
		_ = c.dropSlot(sl)
	}
	for _, id := range disks {
		err := c.d.Disks.Delete(id)
		c.mu.Lock()
		c.noteLocked(fmt.Sprintf("volume %d", id), err)
		if err != nil {
			c.pendingDisks = append(c.pendingDisks, id)
		}
		c.mu.Unlock()
	}
}
