package core

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// freeSlotLocked answers the lowest slot number nothing holds, -1 when all max_vms are held
func (c *Core) freeSlotLocked() int {
	for n := range c.cfg.Admission.MaxVMs {
		if !c.held[n] {
			return n
		}
	}
	return -1
}

// heldInRangeLocked counts the held numbers a slot can take, one kept past max_vms none
func (c *Core) heldInRangeLocked() int {
	n := 0
	for k := range c.held {
		if k >= 0 && k < c.cfg.Admission.MaxVMs {
			n++
		}
	}
	return n
}

// takePooledLocked takes a ready slot of the size whose Firecracker still runs
func (c *Core) takePooledLocked(size string) *slot {
	for len(c.pool[size]) > 0 {
		sl := c.pool[size][0]
		c.pool[size] = c.pool[size][1:]
		select {
		case <-sl.exited:
			// a pooled Firecracker that ended is torn down off the create path
			c.bg.Go(func() { _ = c.dropSlot(sl) })
			continue
		default:
		}
		return sl
	}
	return nil
}

// FillPool builds the ready slots each size lacks, in the background (spec 3.1)
func (c *Core) FillPool() {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.closing:
		return
	default:
	}
	if on, _ := c.cordonedLocked(); on {
		return
	}
	for _, s := range c.cfg.Sizes {
		for len(c.pool[s.Name])+c.building[s.Name] < c.cfg.Pool.SlotsPerSize {
			// the pool never takes the last slot number, which a create may need
			n := c.freeSlotLocked()
			if n < 0 || c.heldInRangeLocked()+1 >= c.cfg.Admission.MaxVMs {
				return
			}
			c.held[n] = true
			c.building[s.Name]++
			c.bg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), createWait)
				defer cancel()
				sl, err := c.buildSlot(ctx, n, s)
				if err != nil && sl != nil {
					_ = c.dropSlot(sl)
				}
				c.mu.Lock()
				defer c.mu.Unlock()
				c.building[s.Name]--
				switch {
				case err == nil:
					c.pool[s.Name] = append(c.pool[s.Name], sl)
				case sl == nil:
					delete(c.held, n)
				}
			})
		}
	}
}

// slotName is a fresh name for a slot build, so no scope, jail or file of an older build clashes
func (c *Core) slotName(n int) (string, error) {
	b := make([]byte, 4)
	if _, err := io.ReadFull(c.d.Random, b); err != nil {
		return "", err
	}
	return fmt.Sprintf("bn%d-%s", n, hex.EncodeToString(b)), nil
}

// buildSlot makes slot n for size, on a failure answering what it made for the caller to tear down
func (c *Core) buildSlot(ctx context.Context, n int, size hostcfg.Size) (*slot, error) {
	return c.buildSlotWith(ctx, n, size,
		int64(size.MemoryMiB)+c.cfg.Admission.OverheadFor(size.MemoryMiB))
}

// buildSlotWith is buildSlot with maxMiB as the scope's memory.max, a builder's its charge
func (c *Core) buildSlotWith(ctx context.Context, n int, size hostcfg.Size,
	maxMiB int64) (_ *slot, err error) {
	name, err := c.slotName(n)
	if err != nil {
		return nil, err
	}
	fc := c.cfg.Firecracker
	uid := fc.JailUIDBase + n
	ns := netslot.New(n, c.cfg.Admission.MaxVMs)
	ns.UID = uid
	limits := cgroup.LimitsFor(size, c.cfg.Admission.OverheadFor(size.MemoryMiB), c.cfg.IO)
	limits.MemoryMax = maxMiB << 20
	scope := cgroup.VMScope(name, limits)
	spec := jail.Spec{ID: name, UID: uid, GID: uid,
		ChrootBase: filepath.Join(fc.JailDir, name), NetNS: ns.NS,
		ParentCgroup: waiter.VMMCgroup(scope), ExecFile: filepath.Join(fc.Dir, "firecracker")}
	if err := spec.Check(); err != nil {
		return nil, err
	}
	sl := &slot{n: n, name: name, size: size, net: ns, spec: spec, scope: scope}
	// slot builds of one number never overlap, the core holds n for this one alone (M6)
	if err := c.d.Slots.Setup(ns, c.d.Policy); err != nil {
		return sl, fmt.Errorf("netns: %w", err)
	}
	sl.made.netns = true
	if err := c.d.Jails.Make(spec); err != nil {
		return sl, fmt.Errorf("jail: %w", err)
	}
	sl.made.jail = true
	if err := c.spawn(sl); err != nil {
		return sl, err
	}
	if err := c.awaitFirecracker(ctx, sl); err != nil {
		return sl, err
	}
	if sl.fifos, err = c.d.Jails.Logs(sl.dir, uid); err != nil {
		return sl, fmt.Errorf("log pipes: %w", err)
	}
	if err := sl.vmm.ConfigureLogs(ctx, LogFIFO, MetricsFIFO); err != nil {
		return sl, fmt.Errorf("configure logs: %w", err)
	}
	if sl.exited, err = c.d.Waiters.Exited(sl.pid); err != nil {
		return sl, fmt.Errorf("watch Firecracker %d: %w", sl.pid, err)
	}
	return sl, nil
}

// spawn opens the slot's status and error files and starts its waiter in its scope (R7)
func (c *Core) spawn(sl *slot) error {
	status, err := os.OpenFile(c.d.Records.SlotExitPath(sl.name),
		os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = status.Close() }()
	sl.made.files = true
	errFile, err := os.OpenFile(c.d.Records.SlotErrPath(sl.name),
		os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = errFile.Close() }()
	fc := c.cfg.Firecracker
	argv := append([]string{filepath.Join(fc.Dir, "jailer")}, jail.JailerArgs(sl.spec)...)
	// the scope exists from here, whatever Spawn answers, so the teardown removes it
	sl.made.scope = true
	if _, err := c.d.Waiters.Spawn(sl.scope, argv, status, errFile,
		fc.WaiterUIDBase+sl.n); err != nil {
		return fmt.Errorf("waiter: %w", err)
	}
	return nil
}

// awaitFirecracker waits for the jail's root, the pid file and the API socket
func (c *Core) awaitFirecracker(ctx context.Context, sl *slot) error {
	deadline := time.Now().Add(c.readyWait)
	for {
		dir, pid, err := c.d.Jails.Open(sl.spec)
		if err == nil {
			sl.dir, sl.pid = dir, pid
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("open jail: Firecracker of %s is not up: %w: %s", sl.name, err,
				c.waiterSaid(c.d.Records.SlotErrPath(sl.name)))
		}
		time.Sleep(5 * time.Millisecond)
	}
	start, err := c.d.Waiters.StartTime(sl.pid)
	if err != nil {
		return fmt.Errorf("the start time of Firecracker %d: %w", sl.pid, err)
	}
	sl.start = start
	sl.vmm = c.d.VMMs.Dial(sl.dir, sl.pid)
	return nil
}

// waiterSaid reads the start of a waiter's error file, what it and its jailer printed (R28)
func (c *Core) waiterSaid(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	return waiter.Tail(f)
}

// dropSlot tears down a slot no VM holds and frees its number once it is gone
func (c *Core) dropSlot(sl *slot) error {
	err := c.teardownSlot(sl)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noteLocked("teardown "+sl.name, err)
	if err != nil {
		c.leftovers = append(c.leftovers, sl)
		return err
	}
	delete(c.held, sl.n)
	return nil
}

// teardownSlot kills the slot's processes first, then removes each part it made, in order
func (c *Core) teardownSlot(sl *slot) error {
	var errs []error
	if sl.made.scope {
		if err := c.d.Cgroups.Kill(sl.scope); err != nil {
			errs = append(errs, err)
		}
	}
	if sl.made.jail {
		if err := c.d.Jails.Remove(sl.spec, sl.dir); err != nil {
			errs = append(errs, err)
		} else {
			c.unmake(&sl.made.jail)
		}
	}
	if sl.made.netns {
		if err := c.d.Slots.Teardown(sl.net); err != nil {
			errs = append(errs, err)
		} else {
			c.unmake(&sl.made.netns)
		}
	}
	if sl.made.scope {
		if err := c.d.Cgroups.Remove(sl.scope); err != nil {
			errs = append(errs, err)
		} else {
			c.unmake(&sl.made.scope)
		}
	}
	c.closePipes(sl)
	if sl.dir != nil {
		_ = sl.dir.Close()
		sl.dir = nil
	}
	// a slot no VM took keeps its files under its own name, which go with it
	if sl.made.files && !sl.bound {
		for _, p := range []string{c.d.Records.SlotExitPath(sl.name),
			c.d.Records.SlotErrPath(sl.name)} {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	if c.d.Detector != nil && !sl.shared {
		c.d.Detector.Forget(sl.n)
	}
	return errors.Join(errs...)
}

// unmake clears a part a teardown removed under the lock refresh reads the parts with
func (c *Core) unmake(part *bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	*part = false
}

// deleteDisk deletes a VM's volume, retrying while the device is still open (R28)
func (c *Core) deleteDisk(id uint32) error {
	var err error
	for range deleteTries {
		if err = c.d.Disks.Delete(id); !errors.Is(err, disk.ErrBusy) {
			return err
		}
		c.d.Sleep(deleteGap)
	}
	return err
}
