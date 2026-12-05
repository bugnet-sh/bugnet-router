package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// windowReason is the window cordon's reason, the one word the router's self_window job matches
const windowReason = "window"

// windowLook is how often a running window looks for live production VMs
const windowLook = time.Second

// SetOperatorDrainBy is bugnet-hostctl drain-by, zero clears it, no poll or sweep changes it
func (c *Core) SetOperatorDrainBy(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opDrain = t.UTC()
	if t.IsZero() {
		c.opDrain = time.Time{}
	}
}

// DrainBy is the earliest of the operator's value and the window's that is still in the future
func (c *Core) DrainBy() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drainByLocked(c.now())
}

func (c *Core) drainByLocked(now time.Time) time.Time {
	var out time.Time
	for _, t := range []time.Time{c.opDrain, c.winDrain} {
		if t.After(now) && (out.IsZero() || t.Before(out)) {
			out = t
		}
	}
	return out
}

// window is host.toml's weekly patch window
func (c *Core) window() window.Window {
	return window.Window{Day: c.cfg.Window.Day, At: c.cfg.Window.At}
}

// pending says whether a fix waits for the window, a fact it cannot read counting as one
func (c *Core) pending() bool {
	if c.d.Facts == nil {
		return false
	}
	reboot, err := c.d.Facts.RebootRequired()
	if err != nil {
		reboot = true
	}
	security, err := c.d.Facts.SecurityFC()
	if err != nil {
		reboot = true
	}
	// the live VMs' versions come from their records, which every create stamps (R39)
	c.mu.Lock()
	var live []string
	for _, v := range c.vms {
		if !v.ending {
			live = append(live, v.rec.FCVersion)
		}
	}
	c.mu.Unlock()
	return window.Pending(reboot, security, live)
}

// updateWindow keeps the window's drain_by on the core's own sweep, no router poll needed (8.5)
func (c *Core) updateWindow(now time.Time) {
	if c.d.Facts == nil {
		return
	}
	pending := c.pending()
	c.mu.Lock()
	defer c.mu.Unlock()
	_, cordoned := c.cordons[cordonWindow]
	switch {
	case c.windowRuns:
		// a running window holds its cordon until the reboot
	case !pending:
		c.winDrain = time.Time{}
		delete(c.cordons, cordonWindow)
	case cordoned:
		// the window's cordon stands until the reboot, an uncordon or the fix is gone
	case !c.winDrain.IsZero() && !now.Before(c.winDrain):
		// the window came with the fix still pending, so a late timer never reopens sales (R39)
		c.cordons[cordonWindow] = windowReason
	default:
		c.winDrain = window.DrainBy(now, c.window(), true)
	}
}

// RunWindow cordons, waits for production VMs, then reboots, at once when now or while a fix pends
func (c *Core) RunWindow(ctx context.Context, now bool) ([]string, error) {
	if c.d.Reboot == nil {
		return nil, errors.New("the core has no way to reboot the host")
	}
	if !now && !c.pending() {
		return []string{"nothing is pending, the window is skipped"}, nil
	}
	c.mu.Lock()
	if c.windowRuns {
		c.mu.Unlock()
		return nil, errors.New("a window runs already")
	}
	c.windowRuns = true
	c.cordons[cordonWindow] = windowReason
	c.mu.Unlock()
	lines := []string{fmt.Sprintf("cordoned for the window, waiting up to %v for production VMs",
		c.cfg.Window.MaxWait)}
	left, err := c.awaitProduction(ctx)
	if err != nil {
		c.mu.Lock()
		c.windowRuns = false
		c.mu.Unlock()
		return lines, err
	}
	switch left {
	case -1:
		return append(lines, "the window was called off by an uncordon"), nil
	case 0:
		lines = append(lines, "no production VM is live")
	case 1:
		lines = append(lines, "1 production VM is still live, the reboot ends it")
	default:
		lines = append(lines, fmt.Sprintf("%d production VMs are still live, the reboot ends them",
			left))
	}
	// the window keeps its cordon after the call, as the host goes down with no new start
	if err := c.d.Reboot(); err != nil {
		c.mu.Lock()
		c.windowRuns = false
		c.mu.Unlock()
		return lines, fmt.Errorf("reboot: %w", err)
	}
	return append(lines, "rebooting"), nil
}

// awaitProduction waits for no live production VM or max_wait, -1 when an uncordon calls it off
func (c *Core) awaitProduction(ctx context.Context) (int, error) {
	deadline := c.now().Add(c.cfg.Window.MaxWait)
	for {
		c.mu.Lock()
		_, on := c.cordons[cordonWindow]
		left := 0
		for _, v := range c.vms {
			if v.rec.Deployment == MainDeployment {
				left++
			}
		}
		if !on {
			c.windowRuns = false
			c.mu.Unlock()
			return -1, nil
		}
		c.mu.Unlock()
		if left == 0 || !c.now().Before(deadline) {
			return left, nil
		}
		if err := c.look(ctx); err != nil {
			return left, err
		}
	}
}

// look waits for the window's next look, cut short by ctx or the core's close
func (c *Core) look(ctx context.Context) error {
	if c.testSleep != nil {
		c.testSleep(windowLook)
		return ctx.Err()
	}
	t := time.NewTimer(windowLook)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closing:
		return errors.New("the core is closing")
	}
}
