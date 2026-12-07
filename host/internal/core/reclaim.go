package core

import (
	"errors"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

const mib = 1 << 20

// refresh reads every VM's and the helpers' real use and the templates on disk (R5, R26, R27)
func (c *Core) refresh(now time.Time) {
	c.mu.Lock()
	type group struct {
		id, path string
	}
	var groups []group
	for id, v := range c.vms {
		if v.slot != nil && v.slot.made.scope {
			groups = append(groups, group{id, v.slot.scope.Group().Path})
		}
	}
	for _, ss := range c.pool {
		for _, sl := range ss {
			groups = append(groups, group{"", sl.scope.Group().Path})
		}
	}
	c.mu.Unlock()
	if c.d.HelpersCgroup != "" {
		groups = append(groups, group{"", c.d.HelpersCgroup})
	}
	var used int64
	var useErr error
	measured := map[string]int64{}
	for _, g := range groups {
		b, err := c.d.Cgroups.Use(g.path)
		if err != nil {
			useErr = errors.Join(useErr, err)
			continue
		}
		used += b
		if g.id != "" {
			measured[g.id] = b
		}
	}
	tpl, terr := admit.TemplatesMiB(c.cfg.Firecracker.TemplatesDir)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.usedMiB, c.useErr = (used+mib-1)/mib, useErr
	c.templatesMiB, c.templatesErr = tpl, terr
	// a VM counts at least its charge until it first pauses or settles, as the pause grows it
	settle := c.cfg.Admission.IdleAfter + c.cfg.Admission.BalloonWait + SweepEvery
	for id, b := range measured {
		v := c.vms[id]
		if _, held := c.inflight[id]; !held || v == nil || v.rec.State == records.StateCreating {
			continue
		}
		if v.paused || v.flips > 0 || now.Sub(v.rec.CreatedAt) >= settle {
			delete(c.inflight, id)
			continue
		}
		c.inflight[id] = max(v.charge-b/mib, 0)
	}
	_, _ = c.readLocked(now)
}

// readLocked takes a host reading with use, templates and charges in flight, failing closed (R26)
func (c *Core) readLocked(now time.Time) (admit.Reading, error) {
	if c.useErr != nil {
		return admit.Reading{}, c.useErr
	}
	if c.templatesErr != nil {
		return admit.Reading{}, c.templatesErr
	}
	r, err := c.d.Host.Read()
	if err != nil {
		return admit.Reading{}, err
	}
	r.UsedMiB, r.TemplatesMiB = c.usedMiB, c.templatesMiB
	for _, ch := range c.inflight {
		r.InFlightMiB += ch
	}
	c.d.Gate.Observe(r)
	held := c.d.Gate.CPUHeld()
	switch {
	case held && c.heldSince.IsZero():
		c.heldSince = now
	case !held:
		c.heldSince = time.Time{}
	}
	c.reading = r
	return r, nil
}

// Reading is the core's newest reading of the host, charges in flight included
func (c *Core) Reading() admit.Reading {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.reading
	r.InFlightMiB = 0
	for _, ch := range c.inflight {
		r.InFlightMiB += ch
	}
	return r
}

// ReclaimStep ends a VM every 2 s, lab, dev, newest main, from reclaim_below_mib to the floor
func (c *Core) ReclaimStep() {
	now := c.now()
	// MemAvailable alone, so an unreadable VM group never holds reclaim off
	r, err := c.d.Host.Read()
	if err != nil {
		// no reading ends nothing, a guess would end a paid VM
		return
	}
	c.d.Gate.Observe(r)
	a := c.cfg.Admission
	c.mu.Lock()
	// unreadable templates count as the whole budget, which reclaims sooner, never later
	r.TemplatesMiB = a.TemplateBudgetMiB
	if c.templatesErr == nil {
		r.TemplatesMiB = c.templatesMiB
	}
	free := admit.Free(r, a)
	switch {
	case !c.reclaiming && free < a.ReclaimBelowMiB:
		c.reclaiming = true
	case c.reclaiming && free >= a.HostFloorMiB:
		c.reclaiming = false
	}
	if !c.reclaiming || now.Sub(c.lastReclaim) < ReclaimEvery {
		c.mu.Unlock()
		return
	}
	var victims []admit.Victim
	for id, v := range c.vms {
		if !v.ending && v.rec.State != records.StateCreating {
			victims = append(victims, admit.Victim{ID: id, Deployment: v.rec.Deployment,
				CreatedAt: v.rec.CreatedAt})
		}
	}
	if len(victims) == 0 {
		c.mu.Unlock()
		return
	}
	v := c.vms[admit.ReclaimOrder(victims)[0].ID]
	c.lastReclaim = now
	c.mu.Unlock()
	_ = c.end(v, records.EndMemoryReclaim, nil, time.Time{})
}
