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

// windowGrace is how long past its time a window may go with no run before the sweep starts one
const windowGrace = time.Minute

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
	return window.Pending(reboot, security, c.liveFC())
}

// liveFC is the Firecracker of every VM not ending, from the records every create stamps (R39)
func (c *Core) liveFC() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var live []string
	for _, v := range c.vms {
		if !v.ending {
			live = append(live, v.rec.FCVersion)
		}
	}
	return live
}

// windowPending reads afresh whether a fix pends, as window run reads it, a core with no facts yes
func (c *Core) windowPending() bool {
	return c.d.Facts == nil || c.pending()
}

// windowDueLocked holds the window's cordon once it came, on the pending read window run takes
func (c *Core) windowDueLocked(now time.Time, pending bool) bool {
	_, on := c.cordons[cordonWindow]
	switch {
	case c.windowRuns:
		// a running window holds its cordon until the reboot
		return true
	case !on && (c.winDrain.IsZero() || now.Before(c.winDrain)):
		return false
	case !pending:
		// with nothing pending window run skips the window, so no reader sees it cordon
		delete(c.cordons, cordonWindow)
		return false
	}
	c.cordons[cordonWindow] = windowReason
	return true
}

// updateWindow keeps the window's drain_by on the core's own sweep, no router poll needed (8.5)
func (c *Core) updateWindow(now time.Time) {
	if c.d.Facts == nil {
		return
	}
	pending := c.pending()
	c.mu.Lock()
	_, cordoned := c.cordons[cordonWindow]
	switch {
	case c.windowRuns:
		// a running window holds its cordon until the reboot
	case !pending:
		c.winDrain = time.Time{}
		delete(c.cordons, cordonWindow)
		c.noteLocked("window", nil)
	case cordoned || c.windowDueLocked(now, true):
		// the window came with the fix still pending, so a late timer never reopens sales (R39)
		c.backstopLocked(now)
	default:
		c.winDrain = window.DrainBy(now, c.window(), true)
	}
	c.mu.Unlock()
	c.saveWindow()
}

// backstopLocked starts the window a restart or a failed timer left with no run of its own
func (c *Core) backstopLocked(now time.Time) {
	if c.winDrain.IsZero() || now.Before(c.winDrain.Add(windowGrace)) ||
		c.winStarted.Equal(c.winDrain) || c.d.Reboot == nil {
		return
	}
	select {
	case <-c.closing:
		return
	default:
	}
	gen := c.startWindowLocked()
	c.bg.Go(func() {
		_, err := c.finishWindow(context.Background(), gen)
		c.note("window", err)
	})
}

// RunWindow cordons, waits for production VMs, then reboots, at once when now, else at the window
func (c *Core) RunWindow(ctx context.Context, now bool) ([]string, error) {
	if c.d.Reboot == nil {
		return nil, errors.New("the core has no way to reboot the host")
	}
	pending := now || c.pending()
	t := c.now()
	c.mu.Lock()
	switch {
	// a running window answers so whatever pends, as Host reads it cordoned for the window
	case c.windowRuns && !now:
		c.mu.Unlock()
		return []string{"a window runs already"}, nil
	case c.windowRuns:
		c.mu.Unlock()
		return nil, errors.New("a window runs already")
	case !pending:
		c.mu.Unlock()
		return []string{"nothing is pending, the window is skipped"}, nil
	case !now && c.winDrain.IsZero():
		c.mu.Unlock()
		return []string{"a fix is pending and no window is announced yet, nothing is done now"},
			nil
	case !now && t.Before(c.winDrain):
		// a start outside the window never ends a VM sold within its drain_by
		at := c.winDrain.UTC().Format(time.RFC3339)
		c.mu.Unlock()
		return []string{fmt.Sprintf("a fix is pending for the window at %s, nothing is done now",
			at)}, nil
	}
	gen := c.startWindowLocked()
	c.mu.Unlock()
	return c.finishWindow(ctx, gen)
}

// startWindowLocked cordons for a new run of the window and answers its generation
func (c *Core) startWindowLocked() int {
	c.winGen++
	c.windowRuns = true
	c.winStarted = c.winDrain
	c.cordons[cordonWindow] = windowReason
	return c.winGen
}

// finishWindow waits for production VMs, then reboots, unless an uncordon or ctx calls it off
func (c *Core) finishWindow(ctx context.Context, gen int) ([]string, error) {
	lines := []string{fmt.Sprintf("cordoned for the window, waiting up to %v for production VMs",
		c.cfg.Window.MaxWait)}
	left, err := c.awaitProduction(ctx, gen)
	if err != nil {
		// a run its caller left is started again by the sweep, a closing core starting none
		c.endRun(gen, true)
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
		// a failed reboot is not tried again on its own, its cordon line pages a person
		c.endRun(gen, false)
		return lines, fmt.Errorf("reboot: %w", err)
	}
	return append(lines, "rebooting"), nil
}

// endRun lets a later window run, unless an uncordon already handed the window to a newer run
func (c *Core) endRun(gen int, again bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.winGen != gen {
		return
	}
	c.windowRuns = false
	if again {
		c.winStarted = time.Time{}
	}
}

// awaitProduction waits for no live production VM or max_wait, -1 when an uncordon calls it off
func (c *Core) awaitProduction(ctx context.Context, gen int) (int, error) {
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
		// an uncordon moves the generation on, so a run it called off never reboots
		if c.winGen != gen || !on {
			if c.winGen == gen {
				// a called-off run leaves the backstop the window it was started for
				c.windowRuns, c.winStarted = false, time.Time{}
			}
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
		select {
		case <-c.closing:
			return errors.New("the core is closing")
		default:
		}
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

// saveWindow writes the window's value whenever it changed, so a core restart keeps it (R39)
func (c *Core) saveWindow() {
	if c.d.WindowStore == nil {
		return
	}
	c.winSaveMu.Lock()
	defer c.winSaveMu.Unlock()
	c.mu.Lock()
	drain, boot, same := c.winDrain, c.bootID, c.winDrain.Equal(c.winSaved)
	c.mu.Unlock()
	if same {
		return
	}
	err := c.d.WindowStore.SaveWindow(window.Saved{BootID: boot, DrainBy: drain})
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noteLocked("window state", err)
	if err == nil {
		c.winSaved = drain
	}
}

// restoreWindow takes the window's value an earlier core of this boot saved, a boot clearing it
func (c *Core) restoreWindow() {
	if c.d.WindowStore == nil || c.bootID == "" {
		return
	}
	s, err := c.d.WindowStore.LoadWindow()
	c.noteLocked("window state", err)
	if err == nil && s.BootID == c.bootID {
		c.winDrain, c.winSaved = s.DrainBy.UTC(), s.DrainBy.UTC()
	}
}
