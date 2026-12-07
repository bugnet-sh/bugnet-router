package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// The production parts of CoreDeps, each a thin face over its package (S21 wires them)

// systemctl asks systemd for the reboot, rebootWait bounds the ask itself
var (
	systemctl  = "/usr/bin/systemctl"
	rebootWait = 30 * time.Second
)

// SystemReboot asks systemd for a clean reboot, which returns once the reboot is queued
func SystemReboot() error {
	ctx, cancel := context.WithTimeout(context.Background(), rebootWait)
	defer cancel()
	out, err := exec.CommandContext(ctx, systemctl, "reboot").CombinedOutput()
	if err != nil {
		return fmt.Errorf("systemctl reboot: %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// SystemMemory is memory.Prepare
type SystemMemory struct{}

// Prepare readies a template's memory in the jail by way w
func (SystemMemory) Prepare(w memory.Way, t memory.Template, dir *os.File,
	vm *cgroup.Group) (memory.Prepared, error) {
	return memory.Prepare(w, t, dir, vm)
}

// SystemCgroups acts on the scopes under bugnet-vms.slice and reads real use (R5, R7)
type SystemCgroups struct{}

// Kill ends every process in the scope through cgroup.kill
func (SystemCgroups) Kill(s cgroup.Scope) error { return s.Group().Kill() }

// Remove stops the scope's unit and removes its cgroup
func (SystemCgroups) Remove(s cgroup.Scope) error { return s.Remove() }

// Use is admit.CgroupUse, memory.current less clean page cache, a gone group reading 0
func (SystemCgroups) Use(path string) (int64, error) { return admit.CgroupUse(path) }

// Events reads the scope's memory.events, which counts its leaves
func (SystemCgroups) Events(s cgroup.Scope) (cgroup.MemEvents, error) {
	return s.Group().Events()
}

// CPU reads the scope's CPU time
func (SystemCgroups) CPU(s cgroup.Scope) (time.Duration, error) { return s.Group().CPU() }

// KVMThreads is cgroup.KVMThreads
func (SystemCgroups) KVMThreads() ([]int, error) { return cgroup.KVMThreads() }

// AddThreads moves kernel threads into the group at path
func (SystemCgroups) AddThreads(path string, tids []int) error {
	return (&cgroup.Group{Path: path}).AddThreads(tids)
}

// SystemVMMs dials each jail's Firecracker through its handle, checking the peer (S16)
type SystemVMMs struct{}

// Dial gives the client of the Firecracker whose pid is pid
func (SystemVMMs) Dial(dir *os.File, pid int) VMM { return vmm.Dial(dir, pid) }

// SystemSlots is netslot
type SystemSlots struct{}

// Setup builds a slot and checks its table's hash
func (SystemSlots) Setup(s netslot.Slot, p netslot.Policy) error { return netslot.Setup(s, p) }

// Teardown removes a slot and the host's conntrack entries for it
func (SystemSlots) Teardown(s netslot.Slot) error { return netslot.Teardown(s) }

// Read reads a slot's counters
func (SystemSlots) Read(s netslot.Slot) (netslot.Counters, error) { return netslot.Read(s) }

// ReadInbound reads every slot's inbound counter
func (SystemSlots) ReadInbound() (map[int]uint64, error) { return netslot.ReadInbound() }

// Cut loads a slot's cut rules
func (SystemSlots) Cut(s netslot.Slot) error { return netslot.Cut(s) }

// AllowDev adds a dev_sources entry
func (SystemSlots) AllowDev(a netip.Addr, ttl time.Duration) error {
	return netslot.AllowDev(a, ttl)
}

// SystemWaiters starts waiters from Exe, bugnet-host itself, which runs the waiter kind
type SystemWaiters struct{ Exe string }

// Spawn starts the waiter as its scope's first process
func (w SystemWaiters) Spawn(s cgroup.Scope, argv []string, status, errFile *os.File,
	uid int) (int, error) {
	return waiter.Spawn(w.Exe, s, argv, status, errFile, uid)
}

// Status reads a waiter's status file
func (SystemWaiters) Status(path string) (waiter.Status, bool, error) { return waiter.Read(path) }

// Exited closes once the process ends, through its pidfd
func (SystemWaiters) Exited(pid int) (<-chan struct{}, error) { return pidExited(pid) }

// StartTime reads the process's start time from its stat
func (SystemWaiters) StartTime(pid int) (uint64, error) { return pidStartTime(pid) }

// SystemJails makes jail folders under the jail tmpfs and the files the core puts in a jail
type SystemJails struct{}

// rootfsNode is the VM's root drive at the jail's root, the path the template booted with
const rootfsNode = "rootfs"

// Make makes the jail's chroot base, which the jailer fills, 0711 so the VMM's uid reaches it
func (SystemJails) Make(spec jail.Spec) error {
	if err := os.Mkdir(spec.ChrootBase, 0o711); err != nil {
		return err
	}
	return os.Chmod(spec.ChrootBase, 0o711)
}

// Open opens the jail's root and reads the jailer's pid file, an error until the API socket is up
func (SystemJails) Open(spec jail.Spec) (*os.File, int, error) {
	// the root's parents are root's, so its path is safe to open, all below goes by its handle
	dir, err := openDir(spec.Root())
	if err != nil {
		return nil, 0, err
	}
	pid, err := readPID(dir, spec.PIDFile())
	if err == nil {
		err = socketAt(dir, jail.APISocket)
	}
	if err != nil {
		_ = dir.Close()
		return nil, 0, err
	}
	return dir, pid, nil
}

// Disk makes /rootfs in the jail, the block device dev, owned by the VM's uid
func (SystemJails) Disk(dir *os.File, dev string, uid int) error {
	rdev, err := jail.BlockDev(dev)
	if err != nil {
		return err
	}
	return jail.MakeNode(dir, rootfsNode, blockMode, rdev, uid)
}

// Logs makes the two FIFOs and opens their read ends, so Firecracker's open for write succeeds
func (SystemJails) Logs(dir *os.File, uid int) ([2]*os.File, error) {
	var out [2]*os.File
	for i, p := range []string{LogFIFO, MetricsFIFO} {
		name := filepath.Base(p)
		if err := jail.MakeNode(dir, name, fifoMode, 0, uid); err != nil {
			return closeAll(out), err
		}
		f, err := jail.OpenBeneath(dir, name, readNonBlock)
		if err != nil {
			return closeAll(out), err
		}
		out[i] = f
	}
	return out, nil
}

// Reopen opens the two FIFOs' read ends again under the jail's handle
func (SystemJails) Reopen(dir *os.File) ([2]*os.File, error) {
	var out [2]*os.File
	for i, p := range []string{LogFIFO, MetricsFIFO} {
		f, err := jail.OpenBeneath(dir, filepath.Base(p), readNonBlock)
		if err != nil {
			return closeAll(out), err
		}
		out[i] = f
	}
	return out, nil
}

func closeAll(fs [2]*os.File) [2]*os.File {
	for _, f := range fs {
		if f != nil {
			_ = f.Close()
		}
	}
	return [2]*os.File{}
}

// Remove undoes the binds the core and a template build put in the jail, then removes it
func (SystemJails) Remove(spec jail.Spec, dir *os.File) error {
	var errs []error
	if dir == nil {
		if d, err := openDir(spec.Root()); err == nil {
			dir = d
			defer func() { _ = d.Close() }()
		}
	}
	if dir != nil {
		errs = append(errs, memory.Release(dir))
		for _, rel := range []string{"vmlinux", memory.MemFile, memory.StateFile} {
			errs = append(errs, jail.Unbind(dir, rel))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("jail %s keeps a bind: %w", spec.ID, err)
	}
	return os.RemoveAll(spec.ChrootBase)
}
