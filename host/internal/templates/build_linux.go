package templates

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// page is the unit a zero page is dug out of the memory file in
const page = 4096

// BootAndSnapshot cold boots the build's slot and snapshots it once its CRNG is ready (R11)
// The snapshot goes to ext4 files bound into the jail, never the jail's tmpfs (R32)
// Its zero pages are dug out and both files land in Dir as root's, 0644, as Prepare wants
func BootAndSnapshot(ctx context.Context, b Build) (_ memory.Template, err error) {
	if err := b.check(); err != nil {
		return memory.Template{}, err
	}
	if err := jail.Bind(b.Jail, filepath.Base(KernelPath), b.Kernel, false); err != nil {
		return memory.Template{}, err
	}
	defer func() { err = errors.Join(err, jail.Unbind(b.Jail, filepath.Base(KernelPath))) }()
	if err := b.VMM.Boot(ctx, vmm.BootSpec{KernelPath: KernelPath, RootPath: RootPath,
		VCPUs: b.Size.VCPU, MemoryMiB: b.Size.MemoryMiB}); err != nil {
		return memory.Template{}, err
	}
	if err := ping(ctx, b.Agent); err != nil {
		return memory.Template{}, err
	}
	// a blocking read of the CRNG, so a clone reseeds on VMGenID (R11)
	if err := run(ctx, b.Agent, "head", "-c", "1", "/dev/random"); err != nil {
		return memory.Template{}, fmt.Errorf("templates: the guest CRNG: %w", err)
	}
	if err := run(ctx, b.Agent, "sync"); err != nil {
		return memory.Template{}, err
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
		if err := os.Chown(p, b.UID, b.UID); err != nil {
			return memory.Template{}, err
		}
		if err := jail.Bind(b.Jail, name, p, true); err != nil {
			return memory.Template{}, err
		}
	}
	err = b.VMM.Snapshot(ctx, "/"+memory.StateFile, "/"+memory.MemFile)
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		err = errors.Join(err, jail.Unbind(b.Jail, name))
	}
	if err != nil {
		return memory.Template{}, err
	}
	nonZero, err := dig(filepath.Join(stage, memory.MemFile))
	if err != nil {
		return memory.Template{}, err
	}
	if err := store(stage, b.Dir); err != nil {
		return memory.Template{}, err
	}
	return result(b, nonZero), nil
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

// dig punches every all-zero page out of a file and answers the bytes it still holds
func dig(path string) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	buf, zero := make([]byte, 1<<20), make([]byte, page)
	for off := int64(0); ; off += int64(len(buf)) {
		n, rerr := f.ReadAt(buf, off)
		for p := 0; p < n; p += page {
			chunk := buf[p:min(p+page, n)]
			if !bytes.Equal(chunk, zero[:len(chunk)]) {
				continue
			}
			if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|
				unix.FALLOC_FL_KEEP_SIZE, off+int64(p), int64(len(chunk))); err != nil {
				return 0, fmt.Errorf("templates: dig %s: %w", path, err)
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, rerr
		}
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	return st.Blocks * 512, nil
}

// store moves the stage's two files into dir as root's, 0644, in a 0755 folder of root's
func store(stage, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		p := filepath.Join(stage, name)
		if err := os.Chown(p, 0, 0); err != nil {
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
