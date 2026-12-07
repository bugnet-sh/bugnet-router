package core

import (
	"context"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// balloonShare of an idle guest's memory goes to its balloon before the pause (Task 3a)
const balloonShare = 3.0 / 4

// share is CPU time over a span as a part of one vCPU
func share(cpu, span time.Duration) float64 {
	if span <= 0 {
		return 0
	}
	return float64(cpu) / float64(span)
}

// idle pauses each VM with no call, request or packet for idle_after and guest CPU under 2%
func (c *Core) idle(now time.Time) {
	var wg sync.WaitGroup
	for _, v := range c.running() {
		cpu, err := c.d.Cgroups.CPU(v.slot.scope)
		c.mu.Lock()
		if err != nil || v.paused {
			c.mu.Unlock()
			continue
		}
		known := !v.cpuAt.IsZero()
		// guest CPU at or over 2% counts as activity, so a busy VM pauses once it went quiet
		busy := known && share(cpu-v.cpu, now.Sub(v.cpuAt)) >= idleShare
		v.cpu, v.cpuAt = cpu, now
		// an open call is a router call to the VM, however quiet its guest (3.10)
		if busy || v.calls > 0 {
			v.active = now
		}
		// a degraded VM stays running for the sweep's pings, an owed record's pause write would fail
		due := known && now.Sub(v.active) >= c.cfg.Admission.IdleAfter && !v.unsaved &&
			v.rec.State != records.StateDegraded
		since := v.active
		c.mu.Unlock()
		if due {
			wg.Go(func() { c.pause(v, since) })
		}
	}
	wg.Wait()
}

// wait sleeps d, cut short by a wake or the VM's end, a test's Sleep standing in for it
func (c *Core) wait(v *vm, d time.Duration) {
	if c.testSleep != nil {
		c.testSleep(d)
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-v.wake:
	case <-v.ctx.Done():
	}
}

// pause fills the balloon while the VM still runs, waits balloon_wait, then pauses it (3.10)
func (c *Core) pause(v *vm, since time.Time) {
	v.ops.Lock()
	defer v.ops.Unlock()
	c.mu.Lock()
	stale := v.ending || v.paused || v.active.After(since)
	c.mu.Unlock()
	if stale {
		return
	}
	// drain a wake that came before this pause began
	select {
	case <-v.wake:
	default:
	}
	vm := v.slot.vmm
	ctx := v.ctx
	c.note("balloon "+v.id, vm.SetBalloon(ctx, int(float64(v.size.MemoryMiB)*balloonShare)))
	c.wait(v, c.cfg.Admission.BalloonWait)
	c.mu.Lock()
	woken := v.ending || v.active.After(since)
	c.mu.Unlock()
	// a wake while the balloon filled deflates it again and leaves the VM running
	if woken {
		_ = vm.SetBalloon(ctx, 0)
		return
	}
	// the record says paused first, so a crash between leaves a running VM a tick resumes (3.2)
	c.mu.Lock()
	if v.ending {
		c.mu.Unlock()
		return
	}
	v.rec.Paused = true
	c.mu.Unlock()
	if err := c.save(v); err != nil {
		c.unpause(ctx, v, vm, false)
		return
	}
	// the baseline comes before the pause, so a packet in between wakes the VM, never waits
	in := c.inboundOf(v)
	if err := vm.Pause(ctx); err != nil {
		c.unpause(ctx, v, vm, true)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if v.ending {
		return
	}
	v.paused, v.pausedAt, v.inbound = true, c.now(), in
	v.flips++
}

// unpause takes back a pause that did not happen, so the VM runs as its record says
func (c *Core) unpause(ctx context.Context, v *vm, api VMM, tried bool) {
	if tried {
		// a pause call that failed may still have taken, a resume makes sure the VM runs
		_ = api.Resume(ctx)
	}
	_ = api.SetBalloon(ctx, 0)
	c.mu.Lock()
	if v.ending {
		c.mu.Unlock()
		return
	}
	v.rec.Paused = false
	c.mu.Unlock()
	if tried {
		_ = c.save(v)
	}
}

// inboundOf reads the slot's inbound packet counter, the baseline a packet wakes the VM over
func (c *Core) inboundOf(v *vm) uint64 {
	in, err := c.d.Slots.ReadInbound()
	if err != nil {
		return 0
	}
	return in[v.slot.n]
}

// Second is the core's 1 s round, a packet for a paused VM wakes it and idle ticks come due
func (c *Core) Second() {
	now := c.now()
	var paused []*vm
	for _, v := range c.running() {
		c.mu.Lock()
		if v.paused {
			paused = append(paused, v)
		}
		c.mu.Unlock()
	}
	if len(paused) == 0 {
		return
	}
	in, err := c.d.Slots.ReadInbound()
	var wg sync.WaitGroup
	for _, v := range paused {
		c.mu.Lock()
		packet := err == nil && in[v.slot.n] != v.inbound
		tick := now.Sub(v.pausedAt) >= c.cfg.Admission.IdleTick
		c.mu.Unlock()
		switch {
		case packet:
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), wakeWait)
				defer cancel()
				_ = c.Wake(ctx, v.id)
			})
		case tick:
			wg.Go(func() { c.tick(v) })
		}
	}
	wg.Wait()
}

// tick runs a paused VM idle_tick_run without deflating, guest CPU at 2% a real wake (3.10)
func (c *Core) tick(v *vm) {
	v.ops.Lock()
	defer v.ops.Unlock()
	c.mu.Lock()
	ok := v.paused && !v.ending
	c.mu.Unlock()
	if !ok {
		return
	}
	select {
	case <-v.wake:
	default:
	}
	vm, ctx := v.slot.vmm, v.ctx
	before, err := c.d.Cgroups.CPU(v.slot.scope)
	if err != nil {
		return
	}
	if err := vm.Resume(ctx); err != nil {
		return
	}
	start := c.now()
	c.mu.Lock()
	// silence counts from the tick's resume, the guest could not answer while paused
	v.paused, v.heard = false, start
	v.flips++
	c.mu.Unlock()
	c.wait(v, c.cfg.Admission.IdleTickRun)
	after, err := c.d.Cgroups.CPU(v.slot.scope)
	c.mu.Lock()
	woken := v.ending || v.active.After(start)
	c.mu.Unlock()
	if err == nil && !woken && share(after-before, c.cfg.Admission.IdleTickRun) < idleShare {
		// the tick's own replies are no wake, so the baseline is taken again before the pause
		in := c.inboundOf(v)
		if vm.Pause(ctx) == nil {
			c.mu.Lock()
			v.paused, v.pausedAt, v.inbound = true, c.now(), in
			v.flips++
			c.mu.Unlock()
			return
		}
		// a pause call that failed may still have taken, a resume makes sure the VM runs
		_ = vm.Resume(ctx)
	}
	// a real wake deflates and counts as activity
	_ = vm.SetBalloon(ctx, 0)
	c.mu.Lock()
	if v.ending {
		c.mu.Unlock()
		return
	}
	v.paused, v.rec.Paused, v.active, v.heard = false, false, c.now(), c.now()
	c.mu.Unlock()
	_ = c.save(v)
}
