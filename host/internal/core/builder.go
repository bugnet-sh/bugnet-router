package core

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// builderHeadroomMiB lets a builder's cgroup hold the snapshot's dirty page cache (Task 12)
const builderHeadroomMiB = 1024

// builderGuestMiB caps what a builder's guest touches before its snapshot, a cold boot's few MiB
const builderGuestMiB = 1024

// builderChargeMiB is a builder's charge in flight and its scope's memory.max, one number
func builderChargeMiB(cfg hostcfg.Config, size hostcfg.Size) int64 {
	guest := min(int64(size.MemoryMiB), builderGuestMiB)
	return guest + cfg.Admission.OverheadFor(size.MemoryMiB) + builderHeadroomMiB
}

var _ templates.Builders = (*Core)(nil)

// Builder is one template build's slot, its number held from VMs and its network cut (spec 4.3)
type Builder struct {
	c      *Core
	sl     *slot
	charge string
	drains sync.WaitGroup
	closed sync.Once
	err    error
}

// NewBuilder makes a builder slot of size with no network, charged until it closes (spec 4.3)
func (c *Core) NewBuilder(ctx context.Context, size hostcfg.Size) (templates.Builder, error) {
	charge := builderChargeMiB(c.cfg, size)
	c.mu.Lock()
	if _, waits := c.cordons[cordonRecovery]; waits {
		c.mu.Unlock()
		return nil, errors.New("recovery has not finished, no slot number is free yet")
	}
	r, err := c.readLocked(c.now())
	if err != nil {
		c.mu.Unlock()
		return nil, fmt.Errorf("no reading of the host for a %s builder: %w", size.Name, err)
	}
	if !c.d.Gate.Admit(r, charge) {
		c.mu.Unlock()
		return nil, fmt.Errorf("no room for a %s builder of %d MiB", size.Name, charge)
	}
	n := c.freeSlotLocked()
	if n < 0 {
		c.mu.Unlock()
		return nil, fmt.Errorf("every one of %d slots is held", c.cfg.Admission.MaxVMs)
	}
	id := fmt.Sprintf("builder %d", n)
	c.held[n], c.inflight[id] = true, charge
	c.mu.Unlock()
	sl, err := c.buildSlotWith(ctx, n, size, charge)
	if err == nil {
		err = c.d.Slots.Cut(sl.net)
	}
	if err != nil {
		if sl != nil {
			err = errors.Join(err, c.dropSlot(sl))
		}
		c.mu.Lock()
		if sl == nil {
			delete(c.held, n)
		}
		delete(c.inflight, id)
		c.mu.Unlock()
		return nil, fmt.Errorf("builder slot %d: %w", n, err)
	}
	b := &Builder{c: c, sl: sl, charge: id}
	// no VM takes the builder's pipes to the drain, so they are read here until it closes
	for _, f := range sl.fifos {
		if f != nil {
			b.drains.Go(func() { _, _ = io.Copy(io.Discard, f) })
		}
	}
	return b, nil
}

// Jail is the builder's jail root
func (b *Builder) Jail() *os.File { return b.sl.dir }

// UID is the builder's jail uid
func (b *Builder) UID() int { return b.sl.spec.UID }

// VMM is the builder's Firecracker, which a production slot dials as a vmm.Client
func (b *Builder) VMM() templates.Booter {
	if v, ok := b.sl.vmm.(templates.Booter); ok {
		return v
	}
	return noBoot{}
}

// noBoot is a VMM that cannot boot, a test's fake, which fails every build closed
type noBoot struct{}

var errNoBoot = errors.New("the slot's VMM cannot boot a template")

func (noBoot) Boot(context.Context, vmm.BootSpec) error       { return errNoBoot }
func (noBoot) Pause(context.Context) error                    { return errNoBoot }
func (noBoot) Snapshot(context.Context, string, string) error { return errNoBoot }

// Agent runs one call in the builder's guest through a helper, as any VM's call runs
func (b *Builder) Agent(ctx context.Context, req agentwire.Request,
	out func(envelope.Envelope) error) (envelope.End, error) {
	rec := records.Record{ID: b.charge, Jail: b.sl.spec.Root(), PID: b.sl.pid, Slot: b.sl.n}
	return b.c.d.Agents.Call(ctx, rec, req, nil, out)
}

// Disk makes the builder's root drive, the template's volume
func (b *Builder) Disk(dev string) error {
	return b.c.d.Jails.Disk(b.sl.dir, dev, b.sl.spec.UID)
}

// KVM runs the boot alone under kvmMu and moves its KVM threads into the builder's leaf (R40)
func (b *Builder) KVM(boot func() error) error { return b.c.withKVM(b.sl, boot) }

// Close tears the builder's slot down and gives back its number and its charge
func (b *Builder) Close() error {
	b.closed.Do(func() {
		b.err = b.c.dropSlot(b.sl)
		b.drains.Wait()
		b.c.mu.Lock()
		delete(b.c.inflight, b.charge)
		b.c.mu.Unlock()
	})
	return b.err
}

// Using counts the version's VMs and creates, records the core does not hold included
func (c *Core) Using(version string) (vms, creating int) {
	seen := map[string]bool{}
	c.mu.Lock()
	for id, v := range c.vms {
		if v.rec.ImageVersion != version {
			continue
		}
		seen[id] = true
		if v.rec.State == records.StateCreating {
			creating++
		} else {
			vms++
		}
	}
	for id, v := range c.tombs {
		if v.rec.ImageVersion == version && !seen[id] && !v.torn {
			seen[id] = true
			vms++
		}
	}
	c.mu.Unlock()
	all, err := c.d.Records.All()
	if err != nil {
		// an unread disk counts as a VM in its create, so the retire waits (fail closed)
		return vms, creating + 1
	}
	for _, r := range all {
		if r.ImageVersion == version && r.State != records.StateGone && !seen[r.ID] {
			vms++
		}
	}
	return vms, creating
}

// CheckDeployment is the deployment of a template check's clones, apart from lab VMs
const CheckDeployment = "check"

// cloneLife bounds a check clone, which the check ends as soon as it read it
const cloneLife = 15 * time.Minute

// maxProbe bounds what a check reads back from one clone
const maxProbe = 64 << 10

// Clones makes a check's VMs as the lab in deployment check, outside the lab's memory cap
func (c *Core) Clones() (templates.Clones, error) {
	cl, ok := LabCaller(c.cfg)
	if !ok {
		return nil, errors.New("host.toml has no local identity to run a check as")
	}
	cl.Identity.Deployment = CheckDeployment
	return clones{c: c, cl: cl}, nil
}

type clones struct {
	c  *Core
	cl Caller
}

func (k clones) Clone(ctx context.Context, version, size string) (string, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(k.c.d.Random, b); err != nil {
		return "", err
	}
	rec, err := k.c.Create(ctx, k.cl, &hostv1.CreateVMRequest{Key: "check-" + hex.EncodeToString(b),
		Deployment: CheckDeployment, Size: size, ImageVersion: version,
		Lifetime: durationpb.New(cloneLife), Labels: map[string]string{"bugnet_image_check": "1"}})
	if err != nil {
		return "", err
	}
	return rec.ID, nil
}

func (k clones) Exec(ctx context.Context, id string, argv []string) ([]byte, error) {
	var out []byte
	end, err := k.c.Call(ctx, id, agentwire.Request{Call: agentwire.CallExec, Argv: argv}, nil,
		func(e envelope.Envelope) error {
			if e.Kind != envelope.KindOut {
				return nil
			}
			if len(out)+len(e.Body) > maxProbe {
				return fmt.Errorf("VM %s printed over %d bytes", id, maxProbe)
			}
			out = append(out, e.Body...)
			return nil
		})
	switch {
	case err != nil:
		return nil, err
	case end.Code != envelope.CodeOK || !end.HasExit || end.Exit != 0:
		return nil, fmt.Errorf("VM %s: %v ended with code %d exit %d", id, argv, end.Code,
			end.Exit)
	}
	return out, nil
}

func (k clones) End(ctx context.Context, id string) error {
	return k.c.Destroy(ctx, k.cl, id, records.EndDestroyed)
}
