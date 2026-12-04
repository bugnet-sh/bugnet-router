package core

import (
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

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

// updateWindow sets the window's drain_by on the core's own sweep, no router poll needed (8.5)
func (c *Core) updateWindow(now time.Time) {
	if c.d.Facts == nil {
		return
	}
	// a fact it cannot read counts as a pending fix, so sales shrink rather than cross a reboot
	reboot, err := c.d.Facts.RebootRequired()
	if err != nil {
		reboot = true
	}
	security, err := c.d.Facts.SecurityFC()
	if err != nil {
		reboot = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var live []string
	for _, v := range c.vms {
		if v.slot != nil && !v.ending {
			live = append(live, v.slot.fc)
		}
	}
	w := window.Window{Day: c.cfg.Window.Day, At: c.cfg.Window.At}
	c.winDrain = window.DrainBy(now, w, window.Pending(reboot, security, live))
}
