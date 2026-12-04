package core

import (
	"context"
	"sync"
	"time"
)

// balloonShare is how much of an idle guest's memory its balloon asks back before the pause
// Task 3a inflated 1,536 of 2,048 MiB in 1 to 3 s, deflate_on_oom keeps a guest that needs it
const balloonShare = 3.0 / 4

// share is CPU time over a span as a part of one vCPU
func share(cpu, span time.Duration) float64 {
	if span <= 0 {
		return 0
	}
	return float64(cpu) / float64(span)
}

// idle pauses each VM with no call, request or packet for idle_after and guest CPU under 2%
// Guest CPU at or over 2% counts as activity, so a busy VM pauses only once it went quiet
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
		busy := known && share(cpu-v.cpu, now.Sub(v.cpuAt)) >= idleShare
		v.cpu, v.cpuAt = cpu, now
		if busy {
			v.active = now
		}
		due := known && now.Sub(v.active) >= c.cfg.Admission.IdleAfter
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
// A wake while the balloon fills deflates it again and leaves the VM running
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
	if err := vm.SetBalloon(ctx, int(float64(v.size.MemoryMiB)*balloonShare)); err != nil {
		c.note("balloon", err)
	}
	c.wait(v, c.cfg.Admission.BalloonWait)
	c.mu.Lock()
	woken := v.ending || v.active.After(since)
	c.mu.Unlock()
	if woken {
		_ = vm.SetBalloon(ctx, 0)
		return
	}
	if err := vm.Pause(ctx); err != nil {
		_ = vm.SetBalloon(ctx, 0)
		return
	}
	in := c.inboundOf(v)
	c.mu.Lock()
	v.paused, v.pausedAt, v.inbound = true, c.now(), in
	v.rec.Paused = true
	rec := v.rec
	c.mu.Unlock()
	_ = c.d.Records.Put(rec)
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
				_ = c.Wake(ctx, v.rec.ID)
			})
		case tick:
			wg.Go(func() { c.tick(v) })
		}
	}
	wg.Wait()
}

// tick runs a paused VM for idle_tick_run without deflating, so its timers fire (spec 3.10)
// Guest CPU at or over 2% in that time is a real wake, else the VM pauses again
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
	v.paused = false
	c.mu.Unlock()
	c.wait(v, c.cfg.Admission.IdleTickRun)
	after, err := c.d.Cgroups.CPU(v.slot.scope)
	c.mu.Lock()
	woken := v.ending || v.active.After(start)
	c.mu.Unlock()
	if err == nil && !woken && share(after-before, c.cfg.Admission.IdleTickRun) < idleShare {
		if vm.Pause(ctx) == nil {
			c.mu.Lock()
			v.paused, v.pausedAt = true, c.now()
			c.mu.Unlock()
			return
		}
	}
	// a real wake deflates and counts as activity
	_ = vm.SetBalloon(ctx, 0)
	c.mu.Lock()
	v.paused, v.rec.Paused, v.active, v.heard = false, false, c.now(), c.now()
	rec := v.rec
	c.mu.Unlock()
	_ = c.d.Records.Put(rec)
}
