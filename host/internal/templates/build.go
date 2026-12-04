// Package templates builds a size's template, one cold boot to a sparse snapshot (spec 4.3)
// The routine lives here once, the core's template build and the live tests' testvm share it (S29)
package templates

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// The jail paths a build uses, the root drive being the one every clone keeps (spec 3.3)
const (
	KernelPath = "/vmlinux"
	RootPath   = "/rootfs"
)

// bootWait bounds the guest's boot to its agent's first answer
var bootWait = 60 * time.Second

// Booter is the builder slot's Firecracker, vmm.Client in production
type Booter interface {
	Boot(ctx context.Context, s vmm.BootSpec) error
	Pause(ctx context.Context) error
	Snapshot(ctx context.Context, statePath, memPath string) error
}

// Agent runs one call in the builder's guest through a helper
type Agent func(ctx context.Context, req agentwire.Request) (envelope.End, error)

// Build is one template build in a slot its caller made, its disk already at RootPath
type Build struct {
	ID    string
	Size  hostcfg.Size
	VMM   Booter
	Agent Agent
	Jail  *os.File
	// UID is the jail uid, which owns the snapshot files Firecracker writes
	UID int
	// Kernel is the host's guest kernel, bound read-only at KernelPath
	Kernel string
	// Dir is the template's folder, on the same root filesystem as Stage, made here (R5)
	Dir string
	// Stage is a root-only folder on that filesystem for the raw snapshot, kept by the caller
	Stage string
}

func (b Build) check() error {
	switch {
	case b.VMM == nil || b.Agent == nil || b.Jail == nil:
		return errors.New("templates: a build needs its VMM, agent and jail")
	case b.UID <= 0:
		return fmt.Errorf("templates: snapshot files for uid %d", b.UID)
	case b.Size.VCPU < 1 || b.Size.MemoryMiB < 1:
		return fmt.Errorf("templates: size %+v", b.Size)
	}
	for _, p := range []string{b.Kernel, b.Dir, b.Stage} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("templates: %q is not a clean absolute path", p)
		}
	}
	return nil
}

// ping waits for the guest's agent to answer, at most bootWait
func ping(ctx context.Context, a Agent) error {
	deadline := time.Now().Add(bootWait)
	for {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		end, err := a(cctx, agentwire.Request{Call: agentwire.CallPing})
		cancel()
		if err == nil && end.Code == envelope.CodeOK {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("templates: no ping in %v: %v", bootWait, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// run runs argv in the guest and wants exit 0
func run(ctx context.Context, a Agent, argv ...string) error {
	end, err := a(ctx, agentwire.Request{Call: agentwire.CallExec, Argv: argv})
	switch {
	case err != nil:
		return err
	case end.Code != envelope.CodeOK || !end.HasExit || end.Exit != 0:
		return fmt.Errorf("templates: %v ended with code %d exit %d", argv, end.Code, end.Exit)
	}
	return nil
}

// result names the template a build left, ready for memory.Prepare
func result(b Build, nonZero int64) memory.Template {
	return memory.Template{ID: b.ID, Dir: b.Dir, NonZeroBytes: nonZero}
}
