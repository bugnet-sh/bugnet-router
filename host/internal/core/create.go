package core

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// Create makes a VM as spec 3.3 says, or answers the record its key already made
func (c *Core) Create(ctx context.Context, cl Caller,
	req *hostv1.CreateVMRequest) (records.Record, error) {
	id := records.VMID(cl.Identity.Name, cl.Identity.Deployment, req.GetKey())
	if rec, ok, err := c.stored(id); err != nil {
		return records.Record{}, err
	} else if ok {
		return rec, nil
	}
	a, err := c.admit(cl, id, req)
	if err != nil {
		return records.Record{}, err
	}
	v := a.vm
	if !a.fresh {
		c.mu.Lock()
		defer c.mu.Unlock()
		return v.rec, nil
	}
	if err := c.save(v); err != nil {
		c.unadmit(v, a.slot, a.n)
		return records.Record{}, err
	}
	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), createWait)
	defer cancel()
	if err := c.build(bctx, v, a); err != nil {
		c.mu.Lock()
		reason := records.EndCreateFailed
		if v.escapedBy != "" {
			reason = v.escapedBy
		}
		c.mu.Unlock()
		_ = c.end(v, reason, nil, time.Time{})
		return records.Record{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED,
			"the create of %s failed: %v", id, err)
	}
	c.mu.Lock()
	rec := v.rec
	c.mu.Unlock()
	return rec, nil
}

// admitted is a create that passed the checks and admission, its charge in flight
type admitted struct {
	vm    *vm
	fresh bool
	tpl   memory.Template
	thin  uint32
	// slot is the pooled slot it takes, or n the slot number it builds on
	slot *slot
	n    int
}

// admit runs steps 1 and 2 of spec 3.3 under the lock that also adds the charge in flight
func (c *Core) admit(cl Caller, id string, req *hostv1.CreateVMRequest) (admitted, error) {
	now := c.now()
	pending := c.pending()
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := c.vms[id]; v != nil {
		return admitted{vm: v}, nil
	}
	size, ok := c.cfg.SizeNamed(req.GetSize())
	if !ok {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "no size %q",
			req.GetSize())
	}
	life := req.GetLifetime().AsDuration()
	if req.GetLifetime() == nil || req.GetLifetime().CheckValid() != nil || life < time.Second ||
		life > MaxLifetime {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID,
			"lifetime must be 1s to %v", MaxLifetime)
	}
	// a window that came refuses at once, so no sale lands between its time and the sweep (R39)
	c.windowDueLocked(now, pending)
	if on, why := c.cordonedLocked(); on {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_CORDONED, "cordoned: %s", why)
	}
	version := req.GetImageVersion()
	tpl, thin, ok := c.d.Templates.Get(version, size.Name)
	if version == "" || !ok {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING,
			"no template of %s at %q", size.Name, version)
	}
	if err := c.quotaLocked(cl, size); err != nil {
		return admitted{}, err
	}
	r, err := c.readLocked(now)
	if err != nil {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM,
			"no reading of the host's memory: %v", err)
	}
	charge := admit.Charge(c.cfg.Admission, c.d.Templates.NonZeroMiB(version, size.Name))
	// a create already left the router, so busy CPUs slow it and never refuse it (spec 3.10)
	if !c.d.Gate.Fits(r, charge) {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM,
			"no room for %s: %d MiB used, %d in flight, %d MiB free", size.Name, r.UsedMiB,
			r.InFlightMiB, admit.Free(r, c.cfg.Admission))
	}
	if drain := c.drainByLocked(now); !admit.FitsDrain(now, drain, life) {
		return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM,
			"a life of %v passes drain_by %s", life, drain.Format(time.RFC3339))
	}
	a := admitted{fresh: true, tpl: tpl, thin: thin, n: -1}
	if a.slot = c.takePooledLocked(size.Name); a.slot == nil {
		if a.n = c.freeSlotLocked(); a.n < 0 {
			return admitted{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM,
				"every one of %d slots is held", c.cfg.Admission.MaxVMs)
		}
		c.held[a.n] = true
	}
	vctx, cancel := context.WithCancel(context.Background())
	a.vm = &vm{id: id, size: size, way: memory.WayOf(c.cfg.Admission.ShareTemplate), ctx: vctx,
		cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}),
		wake: make(chan struct{}, 1), active: now,
		rec: records.Record{ID: id, Key: req.GetKey(), Deployment: cl.Identity.Deployment,
			Client: cl.Identity.Name, Labels: req.GetLabels(), Size: size.Name,
			ImageVersion: version, TemplateID: tpl.ID, FCVersion: c.fcVersion,
			CreatedAt: now.UTC(),
			ExpiresAt: now.Add(life).UTC(), State: records.StateCreating,
			HostBootID: c.bootID}}
	a.vm.charge = charge
	c.inflight[id] = charge
	c.vms[id] = a.vm
	return a, nil
}

// quotaLocked holds each identity's VM cap and the lab's memory cap (spec 3.3 step 1, S22)
func (c *Core) quotaLocked(cl Caller, size hostcfg.Size) error {
	n, labMiB := 0, int64(size.MemoryMiB)
	for _, v := range c.vms {
		if v.rec.Client != cl.Identity.Name {
			continue
		}
		n++
		labMiB += int64(v.size.MemoryMiB)
	}
	if n >= cl.Identity.MaxVMs {
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA,
			"%s holds its %d VMs", cl.Identity.Name, cl.Identity.MaxVMs)
	}
	if cl.Identity.Deployment == "lab" && labMiB > c.cfg.Lab.MaxMemoryMiB {
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA,
			"lab VMs would hold %d MiB, over the lab's %d", labMiB, c.cfg.Lab.MaxMemoryMiB)
	}
	return nil
}

// unadmit gives back what admit took for a create whose record never reached the disk
func (c *Core) unadmit(v *vm, sl *slot, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.vms, v.id)
	delete(c.inflight, v.id)
	if sl != nil {
		c.pool[sl.size.Name] = append(c.pool[sl.size.Name], sl)
	} else if n >= 0 {
		delete(c.held, n)
	}
	v.cancel()
	v.readyOnce.Do(func() { close(v.ready) })
	close(v.done)
}

// build runs steps 4 to 8 of spec 3.3, leaving on v what it made for the end to tear down
func (c *Core) build(ctx context.Context, v *vm, a admitted) error {
	sl := a.slot
	if sl == nil {
		var err error
		sl, err = c.buildSlot(ctx, a.n, v.size)
		c.mu.Lock()
		// the end tears down what the build made and frees the number with it
		v.slot = sl
		if sl == nil {
			delete(c.held, a.n)
		}
		c.mu.Unlock()
		if err != nil {
			return err
		}
	}
	now := c.now()
	c.mu.Lock()
	v.slot = sl
	v.rec.Slot, v.rec.UID, v.rec.SlotAt = sl.n, sl.spec.UID, now.UTC()
	v.rec.Jail, v.rec.Cgroup = sl.spec.Root(), sl.scope.Rel()
	v.rec.PID, v.rec.PIDStartTime = sl.pid, sl.start
	c.mu.Unlock()
	if err := c.d.Records.BindSlotFiles(sl.name, v.id); err != nil {
		return err
	}
	c.mu.Lock()
	sl.bound = true
	c.mu.Unlock()
	c.passLogs(v.id, sl)

	thin, dev, err := c.d.Disks.Snapshot(a.thin)
	if err != nil {
		return fmt.Errorf("disk: %w", err)
	}
	c.mu.Lock()
	v.thin, v.rec.ThinID = thin, thin
	c.mu.Unlock()
	if err := c.d.Jails.Disk(sl.dir, dev, sl.spec.UID); err != nil {
		return fmt.Errorf("disk node: %w", err)
	}
	prep, err := c.d.Memory.Prepare(v.way, a.tpl, sl.dir, sl.vmmLeaf())
	if err != nil {
		return fmt.Errorf("memory: %w", err)
	}
	c.mu.Lock()
	v.mem = prep
	c.mu.Unlock()
	if err := c.load(ctx, sl, prep); err != nil {
		return err
	}
	rates := vmm.RatesFor(c.cfg.Network)
	if err := sl.vmm.SetNetLimits(ctx, vmm.IfaceID, rates, rates); err != nil {
		return fmt.Errorf("net limits: %w", err)
	}
	if err := sl.vmm.Resume(ctx); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	if err := c.identity(ctx, v); err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	if err := c.agentCall(ctx, v, agentwire.Request{Call: agentwire.CallPing},
		pingWait); err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	now = c.now()
	c.mu.Lock()
	if v.ending || v.escapedBy != "" {
		// an escape during the create ends the VM through the create's own end
		c.mu.Unlock()
		return fmt.Errorf("VM %s was ended during its create", v.id)
	}
	life := v.rec.ExpiresAt.Sub(v.rec.CreatedAt)
	expires := now.Add(life)
	// the life counts from now, unless that passes the drain_by its admission held to
	if !admit.FitsDrain(now, c.drainByLocked(now), life) {
		expires = v.rec.ExpiresAt
	}
	v.rec.CreatedAt, v.rec.ExpiresAt = now.UTC(), expires.UTC()
	v.rec.State, v.rec.LastPing = records.StateRunning, now.UTC()
	v.lastPing, v.heard, v.active = now, now, now
	c.mu.Unlock()
	if err := c.save(v); err != nil {
		return err
	}
	v.readyOnce.Do(func() { close(v.ready) })
	c.arm(v)
	c.watch(v)
	return nil
}

// load restores the template paused and moves the kernel threads KVM made for it into its leaf
func (c *Core) load(ctx context.Context, sl *slot, p memory.Prepared) error {
	return c.withKVM(sl, func() error {
		err := sl.vmm.LoadSnapshot(ctx, vmm.LoadSpec{StatePath: p.StatePath,
			MemPath: p.MemPath, ClockRealtime: true})
		if err != nil {
			return fmt.Errorf("load: %w", err)
		}
		return nil
	})
}

// withKVM runs f alone under kvmMu, then moves the KVM threads f made into the slot's leaf
func (c *Core) withKVM(sl *slot, f func() error) error {
	c.kvmMu.Lock()
	before, err := c.d.Cgroups.KVMThreads()
	if err == nil {
		err = f()
	}
	var after []int
	if err == nil {
		after, err = c.d.Cgroups.KVMThreads()
	}
	c.kvmMu.Unlock()
	if err != nil {
		return err
	}
	var fresh []int
	for _, tid := range after {
		if !contains(before, tid) {
			fresh = append(fresh, tid)
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	if err := c.d.Cgroups.AddThreads(sl.vmmLeaf().Path, fresh); err != nil {
		return fmt.Errorf("kvm threads: %w", err)
	}
	return nil
}

func contains(xs []int, x int) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// identity sends the one identity call of spec 3.5, the host's clock, entropy and fresh ids
func (c *Core) identity(ctx context.Context, v *vm) error {
	b := make([]byte, 32+16+16)
	if _, err := io.ReadFull(c.d.Random, b); err != nil {
		return err
	}
	boot := b[48:]
	// a version 4 UUID, as the kernel's own boot_id
	boot[6], boot[8] = boot[6]&0x0f|0x40, boot[8]&0x3f|0x80
	h := hex.EncodeToString(boot)
	req := agentwire.Request{Call: agentwire.CallIdentity, ClockUnixNano: c.now().UnixNano(),
		Entropy: b[:32], MachineID: hex.EncodeToString(b[32:48]),
		BootID: h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]}
	return c.agentCall(ctx, v, req, identityWait)
}

// agentCall runs one call through a helper and wants its end to say success
func (c *Core) agentCall(ctx context.Context, v *vm, req agentwire.Request,
	wait time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	ctx, stop := joinCtx(ctx, v.ctx)
	defer stop()
	end, err := c.callAgent(ctx, v, req, nil, func(envelope.Envelope) error { return nil })
	if err != nil {
		return err
	}
	if end.Code != envelope.CodeOK {
		return fmt.Errorf("the agent answered %s with code %d", req.Call, end.Code)
	}
	return nil
}
