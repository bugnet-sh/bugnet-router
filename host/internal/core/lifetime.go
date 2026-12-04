package core

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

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
	now := c.now()
	c.note("heartbeat", c.d.Heartbeat.Beat(now))
	c.refresh(now)
	c.checkExits()
	c.checkLifetimes(now)
	c.checkDisk()
	c.checkHostTable()
	c.updateWindow(now)
	c.watchNetwork(now)
	c.idle(now)
	c.ping(now)
	c.prune(now)
	c.retryLeftovers()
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
		st, ok, err := c.d.Waiters.Status(c.d.Records.ExitPath(v.rec.ID))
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
		skip := v.paused
		c.mu.Unlock()
		if skip {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			err := c.agentCall(v.ctx, v, agentwire.Request{Call: agentwire.CallPing}, pingWait)
			c.mu.Lock()
			if v.ending {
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
			rec := v.rec
			c.mu.Unlock()
			if changed {
				_ = c.d.Records.Put(rec)
			}
		})
	}
	wg.Wait()
}

// prune removes tombstones past their day with the drain's files of each (R28)
func (c *Core) prune(now time.Time) {
	ids, err := c.d.Records.Prune(now, c.cfg.Tombstone)
	c.note("prune", err)
	if c.d.LogsDir == "" {
		return
	}
	for _, id := range ids {
		for _, name := range []string{id, id + ".metrics"} {
			err := os.Remove(filepath.Join(c.d.LogsDir, name))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				c.note("prune", err)
			}
		}
	}
}

// retryLeftovers finishes the teardowns and disk deletes an end could not
func (c *Core) retryLeftovers() {
	c.mu.Lock()
	slots, disks := c.leftovers, c.pendingDisks
	c.leftovers, c.pendingDisks = nil, nil
	c.mu.Unlock()
	for _, sl := range slots {
		c.dropSlot(sl)
	}
	for _, id := range disks {
		if err := c.d.Disks.Delete(id); err != nil {
			c.mu.Lock()
			c.pendingDisks = append(c.pendingDisks, id)
			c.mu.Unlock()
		}
	}
}
