// Package templates builds and keeps the templates, one routine the core and testvm share (S29)
package templates

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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

// Agent runs one call in the builder's guest through a helper, out taking what it sends back
type Agent func(ctx context.Context, req agentwire.Request,
	out func(envelope.Envelope) error) (envelope.End, error)

// Boot is one template boot in a slot its caller made, its disk already at RootPath
type Boot struct {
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
	// Locked runs the boot under the core's KVM lock (R40), nil running it as it is
	Locked func(boot func() error) error
	// Prepare runs the guest steps of a production template before the snapshot, nil for none
	Prepare func(ctx context.Context, a Agent) error
}

func (b Boot) check() error {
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

// bootSpec is the cold boot of the build's size from the jail's kernel and root drive
func (b Boot) bootSpec() vmm.BootSpec {
	return vmm.BootSpec{KernelPath: KernelPath, RootPath: RootPath, VCPUs: b.Size.VCPU,
		MemoryMiB: b.Size.MemoryMiB}
}

// hostFiles is what a build does on the host's own files, Linux's in production
type hostFiles interface {
	Bind(jail *os.File, rel, src string, rw bool) error
	Unbind(jail *os.File, rel string) error
	// Dig punches every all-zero page out of a file and answers the bytes it still holds
	Dig(path string) (int64, error)
	Chown(path string, uid int) error
}

// BootAndSnapshot boots the build's slot and snapshots it to ext4 once its CRNG is ready (R32)
func BootAndSnapshot(ctx context.Context, b Boot) (memory.Template, error) {
	return bootAndSnapshot(ctx, b, systemFiles{})
}

func bootAndSnapshot(ctx context.Context, b Boot, fs hostFiles) (_ memory.Template,
	err error) {
	if err := b.check(); err != nil {
		return memory.Template{}, err
	}
	if err := fs.Bind(b.Jail, filepath.Base(KernelPath), b.Kernel, false); err != nil {
		return memory.Template{}, err
	}
	defer func() { err = errors.Join(err, fs.Unbind(b.Jail, filepath.Base(KernelPath))) }()
	boot := func() error { return b.VMM.Boot(ctx, b.bootSpec()) }
	if b.Locked != nil {
		err = b.Locked(boot)
	} else {
		err = boot()
	}
	if err != nil {
		return memory.Template{}, err
	}
	if err := ping(ctx, b.Agent); err != nil {
		return memory.Template{}, err
	}
	// a blocking read of the CRNG, so a clone reseeds on VMGenID (R11)
	if err := step(ctx, b.Agent, "head", "-c", "1", "/dev/random"); err != nil {
		return memory.Template{}, fmt.Errorf("templates: the guest CRNG: %w", err)
	}
	if b.Prepare != nil {
		if err := b.Prepare(ctx, b.Agent); err != nil {
			return memory.Template{}, err
		}
	}
	if err := step(ctx, b.Agent, "sync"); err != nil {
		return memory.Template{}, err
	}
	// the guest's page cache would be every clone's to carry, so it goes before the pause
	if err := step(ctx, b.Agent, "sh", "-c", "echo 3 > /proc/sys/vm/drop_caches"); err != nil {
		return memory.Template{}, fmt.Errorf("templates: drop the guest's caches: %w", err)
	}
	if err := b.VMM.Pause(ctx); err != nil {
		return memory.Template{}, err
	}
	stage, err := stageDir(b.Stage)
	if err != nil {
		return memory.Template{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		p := filepath.Join(stage, name)
		f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return memory.Template{}, err
		}
		_ = f.Close()
		if err := fs.Chown(p, b.UID); err != nil {
			return memory.Template{}, err
		}
		// ext4 files bound read-write into the jail, never the jail tmpfs (R32)
		if err := fs.Bind(b.Jail, name, p, true); err != nil {
			return memory.Template{}, err
		}
	}
	err = b.VMM.Snapshot(ctx, "/"+memory.StateFile, "/"+memory.MemFile)
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		err = errors.Join(err, fs.Unbind(b.Jail, name))
	}
	if err != nil {
		return memory.Template{}, err
	}
	nonZero, err := fs.Dig(filepath.Join(stage, memory.MemFile))
	if err != nil {
		return memory.Template{}, err
	}
	if err := store(fs, stage, b.Dir); err != nil {
		return memory.Template{}, err
	}
	return result(b, nonZero), nil
}

// ping waits for the guest's agent to answer, at most bootWait
func ping(ctx context.Context, a Agent) error {
	deadline := time.Now().Add(bootWait)
	for {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		end, err := a(cctx, agentwire.Request{Call: agentwire.CallPing}, discard)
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

func discard(envelope.Envelope) error { return nil }

// maxOutput bounds what a guest step may print back to the build
const maxOutput = 64 << 10

// output runs argv in the guest, wants exit 0 and answers its stdout
func output(ctx context.Context, a Agent, argv ...string) ([]byte, error) {
	var out []byte
	end, err := a(ctx, agentwire.Request{Call: agentwire.CallExec, Argv: argv},
		func(e envelope.Envelope) error {
			if e.Kind != envelope.KindOut {
				return nil
			}
			if len(out)+len(e.Body) > maxOutput {
				return fmt.Errorf("templates: %v printed over %d bytes", argv, maxOutput)
			}
			out = append(out, e.Body...)
			return nil
		})
	switch {
	case err != nil:
		return nil, err
	case end.Code != envelope.CodeOK || !end.HasExit || end.Exit != 0:
		return nil, fmt.Errorf("templates: %v ended with code %d exit %d", argv, end.Code,
			end.Exit)
	}
	return out, nil
}

// run runs argv in the guest and wants exit 0
func run(ctx context.Context, a Agent, argv ...string) error {
	_, err := output(ctx, a, argv...)
	return err
}

// step runs one guest step of the routine within guestWait, so a hung guest frees its builder
func step(ctx context.Context, a Agent, argv ...string) error {
	ctx, cancel := context.WithTimeout(ctx, guestWait)
	defer cancel()
	return run(ctx, a, argv...)
}

// stageDir makes a fresh root-only folder in parent for one build's raw snapshot
func stageDir(parent string) (string, error) {
	r := make([]byte, 6)
	if _, err := io.ReadFull(rand.Reader, r); err != nil {
		return "", err
	}
	d := filepath.Join(parent, ".build-"+hex.EncodeToString(r))
	if err := os.Mkdir(d, 0o700); err != nil {
		return "", err
	}
	return d, nil
}

// store moves the stage's two files into dir as root's and 0644, making dir if it is missing
func store(fs hostFiles, stage, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		p := filepath.Join(stage, name)
		if err := fs.Chown(p, 0); err != nil {
			return err
		}
		if err := os.Chmod(p, 0o644); err != nil {
			return err
		}
		if err := os.Rename(p, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// result names the template a build left, ready for memory.Prepare
func result(b Boot, nonZero int64) memory.Template {
	return memory.Template{ID: b.ID, Dir: b.Dir, NonZeroBytes: nonZero}
}
