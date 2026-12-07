package core

import (
	"context"
	"io"
	"net/netip"
	"os"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// Disks is the thin pool a VM's disk is a snapshot in, disk.Pool in production
type Disks interface {
	NewFromOrigin(sizeGiB int, originDev string) (uint32, string, error)
	Snapshot(srcID uint32) (uint32, string, error)
	// Delete answers disk.ErrBusy while the volume is open, which a teardown retries
	Delete(id uint32) error
	// Discard drops a volume's unwritten pages, so a VM's kill never waits on them reaching disk
	Discard(id uint32) error
	Health() (disk.Health, error)
}

// Memory readies a template's memory in a jail, way C's copy charged to the VM's vmm leaf (R27)
type Memory interface {
	Prepare(w memory.Way, t memory.Template, jailDir *os.File,
		vm *cgroup.Group) (memory.Prepared, error)
}

// Cgroups ends and reads VM scopes and the groups admission counts
type Cgroups interface {
	// Kill writes cgroup.kill of the scope, so no pid is trusted, and waits for it to empty
	Kill(s cgroup.Scope) error
	// Remove stops the scope's unit and removes its cgroup
	Remove(s cgroup.Scope) error
	// Use is a group's real use in bytes, admit.CgroupUse in production (R5, R27)
	Use(path string) (int64, error)
	Events(s cgroup.Scope) (cgroup.MemEvents, error)
	CPU(s cgroup.Scope) (time.Duration, error)
	// KVMThreads lists KVM's kernel threads, which a load diffs to find its VM's own
	KVMThreads() ([]int, error)
	AddThreads(path string, tids []int) error
}

// Templates is the store of built templates, one per image version and size (S28)
type Templates interface {
	Ready(version, size string) bool
	NonZeroMiB(version, size string) int64
	// Get answers a ready template with the thin id of its disk, which a VM's disk snapshots
	Get(version, size string) (memory.Template, uint32, bool)
}

// HostReader reads the host's memory and CPU pressure, admit.ReadHost in production
type HostReader interface {
	Read() (admit.Reading, error)
}

// JailMaker makes and removes the jail folders, and the files the core puts in a jail
type JailMaker interface {
	// Make makes the folder the jailer builds the jail in, the spec's chroot base
	Make(spec jail.Spec) error
	// Open opens the jail's root and reads the pid the jailer wrote, an error until both exist
	Open(spec jail.Spec) (*os.File, int, error)
	// Disk makes the VM's root drive at /rootfs, the block device dev owned by uid
	Disk(dir *os.File, dev string, uid int) error
	// Logs makes the VMM's log and metrics pipes and opens their read ends first (S5)
	Logs(dir *os.File, uid int) ([2]*os.File, error)
	// Reopen opens the read ends of an adopted VM's pipes again, its VMM still writing them
	Reopen(dir *os.File) ([2]*os.File, error)
	// Remove undoes the binds in the jail and removes its folder, dir may be nil
	Remove(spec jail.Spec, dir *os.File) error
}

// Waiters starts a VM's waiter in its scope and reads what it wrote (R7, R27)
type Waiters interface {
	Spawn(scope cgroup.Scope, jailerArgv []string, status, errFile *os.File,
		dropUID int) (int, error)
	Status(path string) (waiter.Status, bool, error)
	// Exited is closed once the process ends, through its pidfd
	Exited(pid int) (<-chan struct{}, error)
	// StartTime is the process's start time in clock ticks since boot, field 22 of its stat
	StartTime(pid int) (uint64, error)
}

// VMM is the part of a Firecracker API the core calls, vmm.Client in production
type VMM interface {
	ConfigureLogs(ctx context.Context, logFIFO, metricsFIFO string) error
	LoadSnapshot(ctx context.Context, s vmm.LoadSpec) error
	SetNetLimits(ctx context.Context, iface string, rx, tx vmm.RateLimits) error
	Resume(ctx context.Context) error
	Pause(ctx context.Context) error
	SetBalloon(ctx context.Context, mib int) error
}

// VMMDialer gives the API client of the Firecracker whose pid holds the jail's socket
type VMMDialer interface {
	Dial(jailDir *os.File, pid int) VMM
}

// SlotMaker builds and reads the network slots, netslot in production
type SlotMaker interface {
	Setup(s netslot.Slot, p netslot.Policy) error
	Teardown(s netslot.Slot) error
	Read(s netslot.Slot) (netslot.Counters, error)
	ReadInbound() (map[int]uint64, error)
	// Cut loads the slot's cut rules, the gate path alone left (spec 3.13)
	Cut(s netslot.Slot) error
	AllowDev(a netip.Addr, ttl time.Duration) error
}

// Facts reads what the host says of itself each sweep, for the problem lines and the window
type Facts interface {
	RebootRequired() (bool, error)
	ClockSynced() (bool, error)
	SMARTWarnings() ([]string, error)
	// CertExpiries names each certificate the host serves with its end of validity
	CertExpiries() (map[string]time.Time, error)
	// FCRelease is fc-release.json, the newest Firecracker release fcwatch saw
	FCRelease() (window.Release, error)
	// FCShipped is the Firecracker ship-host shipped, which SecurityFC and the lines compare
	FCShipped() (string, error)
	// SecurityFC is a shipped release fc-security marked a fix, empty for none
	SecurityFC() (string, error)
	// HostTable is nil while bugnet_host reads with the shipped hash
	HostTable() error
	// DiskIOError is the first kernel line naming an I/O error on a pool disk (R25)
	DiskIOError() (string, bool)
	BootID() (string, error)
}

// WindowStore keeps the window's announced time across a core restart, window.SavedAt in production
type WindowStore interface {
	LoadWindow() (window.Saved, error)
	SaveWindow(window.Saved) error
}

// CordonStore keeps the operator's and an escape's cordon across a restart and a reboot (R69)
type CordonStore interface {
	LoadCordons() (window.Cordons, error)
	SaveCordons(window.Cordons) error
}

// CoreDeps is what the core works with, each part behind an interface so tests use fakes
type CoreDeps struct {
	Cfg       hostcfg.Config
	Records   *records.Store
	Gate      *admit.Gate
	Disks     Disks
	Memory    Memory
	Cgroups   Cgroups
	Templates Templates
	Host      HostReader
	Jails     JailMaker
	Waiters   Waiters
	VMMs      VMMDialer
	Slots     SlotMaker
	Agents    AgentCaller
	Detector  *abuse.Detector
	Heartbeat records.Heartbeat
	Now       func() time.Time
	Facts     Facts
	// Policy is every slot's out chain, netslot.NewPolicy of host.toml in production
	Policy netslot.Policy
	// LogsDir holds the drain's files, which a pruned tombstone takes with it
	LogsDir string
	// HelpersCgroup is the helpers' parent group, whose use admission counts beside the VMs'
	HelpersCgroup string
	// Version is the daemon's release, as Host answers it
	Version string
	// FCVersion is the version firecracker --version printed at start, every create records it
	FCVersion string
	// Reboot asks for a clean reboot, the patch window's last step, SystemReboot in production
	Reboot func() error
	// WindowStore keeps the window's drain_by for a core restart in the same boot, nil for none
	WindowStore WindowStore
	// Cordons keeps the cordons only an uncordon clears, through a reboot too, nil for none
	Cordons CordonStore
	// Sleep waits out the balloon and an idle tick's run, time.Sleep unless a test sets it
	Sleep func(time.Duration)
	// Random is where tokens and identities come from, crypto/rand unless a test sets it
	Random io.Reader
}
