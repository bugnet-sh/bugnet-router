package testvm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// testRoot is where host-test.sh keeps its scratch, every testvm folder goes below it
const testRoot = "/var/tmp/bugnet-host-test"

// The builder slots' uid bases, and their slot numbers from the top down, apart from a core's
const (
	jailBase   = 200000
	helperBase = 201000
	waiterBase = 202000
	topSlot    = 511
)

// builderHeadroomMiB lets a builder's cgroup hold the snapshot's dirty page cache (Task 12)
const builderHeadroomMiB = 1024

// Built is one size's template with the thin volume its VMs' disks snapshot
type Built struct {
	Template memory.Template
	ThinID   uint32
}

// env is what every build of this test binary shares, made once and removed by Close
type env struct {
	work, exe, base, origin, helpers string
	pool                             *disk.Scratch
	cache                            cgroup.Scope
	next                             int
	built                            map[string]Built
}

var (
	mu     sync.Mutex
	shared *env
	setup  error
)

// Template builds a throwaway template of size once per test binary
// It boots the Alpine lab rootfs with this module's bugnet-run as /sbin/bugnet-init
// It goes through the jail, waiter, disk, vmm and netslot packages, in a scratch pool
func Template(t *testing.T, size hostcfg.Size) memory.Template {
	t.Helper()
	return Get(t, size).Template
}

// Get is Template with the thin id of the template's disk
func Get(t *testing.T, size hostcfg.Size) Built {
	t.Helper()
	bin := Live(t)
	e := theEnv(t, bin)
	mu.Lock()
	defer mu.Unlock()
	if b, ok := e.built[size.Name]; ok {
		return b
	}
	b, err := e.build(bin, size)
	if err != nil {
		t.Fatalf("testvm template %s: %v", size.Name, err)
	}
	e.built[size.Name] = b
	return b
}

// Pool is the scratch pool the templates' disks and their VMs' disks live in
func Pool(t *testing.T) *disk.Scratch {
	t.Helper()
	return theEnv(t, Live(t)).pool
}

// HelpersCgroup is the top-level group the helpers of this binary run under
func HelpersCgroup(t *testing.T) string {
	t.Helper()
	return theEnv(t, Live(t)).helpers
}

// Exe is the copy of this test binary a helper uid may run
func Exe(t *testing.T) string {
	t.Helper()
	return theEnv(t, Live(t)).exe
}

func templatesDir(t *testing.T) string {
	t.Helper()
	return filepath.Join(theEnv(t, Live(t)).work, "templates")
}

func theEnv(t *testing.T, bin string) *env {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if shared == nil && setup == nil {
		shared, setup = newEnv(bin)
	}
	if setup != nil {
		t.Fatalf("testvm: %v", setup)
	}
	return shared
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func newEnv(bin string) (_ *env, err error) {
	if err := os.MkdirAll(testRoot, 0o755); err != nil {
		return nil, err
	}
	work, err := os.MkdirTemp(testRoot, "testvm-")
	if err != nil {
		return nil, err
	}
	e := &env{work: work, next: topSlot, built: map[string]Built{}}
	defer func() {
		if err != nil {
			err = errors.Join(err, e.close())
		}
	}()
	if err := os.Chmod(work, 0o711); err != nil {
		return nil, err
	}
	if err := os.Mkdir(filepath.Join(work, "templates"), 0o755); err != nil {
		return nil, err
	}
	if e.exe, err = selfCopy(work); err != nil {
		return nil, err
	}
	if e.base, err = labBase(work, filepath.Join(bin, "bugnet-run")); err != nil {
		return nil, err
	}
	e.cache = cgroup.CacheScope(hostcfg.Admission{TemplateBudgetMiB: 256, OriginCacheMiB: 512})
	e.cache.Unit = "bugnet-host-cache-tvm" + randHex(4) + ".scope"
	g, err := e.cache.Hold()
	if err != nil {
		return nil, err
	}
	e.helpers = filepath.Join(cgroup.Root, "bugnet-host-testvm-helpers-"+randHex(4))
	if err := os.Mkdir(e.helpers, 0o755); err != nil {
		return nil, err
	}
	e.pool, err = disk.NewScratch(filepath.Join(work, "pool"), "bugnet-thin-t"+randHex(4),
		64<<20, 16<<30)
	if err != nil {
		return nil, err
	}
	e.pool.PreRead = disk.CachePreRead(g, e.exe)
	if e.origin, err = e.pool.AttachOrigin(e.base); err != nil {
		return nil, err
	}
	return e, nil
}

// Close removes every template, volume, group and folder this test binary's builds made
func Close() error {
	mu.Lock()
	defer mu.Unlock()
	if shared == nil {
		return nil
	}
	err := shared.close()
	shared = nil
	return err
}

func (e *env) close() error {
	var errs []error
	if e.pool != nil {
		for _, b := range e.built {
			errs = append(errs, e.pool.Delete(b.ThinID))
		}
		errs = append(errs, e.pool.Close())
	}
	// the base's loop sits outside the pool's folder, so the pool's close leaves it
	if e.base != "" {
		errs = append(errs, detachBase(e.base))
	}
	if e.cache.Unit != "" {
		errs = append(errs, e.cache.Remove())
	}
	if e.helpers != "" {
		if err := (&cgroup.Group{Path: e.helpers}).Remove(); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, os.RemoveAll(e.work))
	return errors.Join(errs...)
}

// detachBase detaches every loop device over the base, read from losetup's own listing
func detachBase(base string) error {
	out, err := exec.Command("/usr/sbin/losetup", "--noheadings", "--output", "NAME",
		"--associated", base).CombinedOutput()
	if err != nil {
		return fmt.Errorf("losetup -j %s: %v: %s", base, err, out)
	}
	var errs []error
	for _, dev := range strings.Fields(string(out)) {
		o, err := exec.Command("/usr/sbin/losetup", "--detach", dev).CombinedOutput()
		if err != nil {
			errs = append(errs, fmt.Errorf("detach %s: %v: %s", dev, err, o))
		}
	}
	return errors.Join(errs...)
}

// selfCopy copies this test binary into work, where a helper uid may run it
func selfCopy(work string) (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	b, err := os.ReadFile(self)
	if err != nil {
		return "", err
	}
	exe := filepath.Join(work, "host.test")
	return exe, os.WriteFile(exe, b, 0o755)
}

// labBase copies the lab rootfs and installs bugnet-run as init and agent, root's and read-only
func labBase(work, runner string) (string, error) {
	base := filepath.Join(work, "base.ext4")
	if out, err := exec.Command("/usr/bin/cp", "--sparse=always", LabRootfs,
		base).CombinedOutput(); err != nil {
		return "", fmt.Errorf("copy the lab rootfs: %v: %s", err, out)
	}
	script := strings.Join([]string{
		"mkdir /usr/local/lib/bugnet",
		"write " + runner + " /usr/local/lib/bugnet/bugnet-run",
		"sif /usr/local/lib/bugnet/bugnet-run mode 0100755",
		"sif /usr/local/lib/bugnet/bugnet-run uid 0",
		"sif /usr/local/lib/bugnet/bugnet-run gid 0",
		"symlink /sbin/bugnet-init /usr/local/lib/bugnet/bugnet-run",
	}, "\n") + "\n"
	cmds := filepath.Join(work, "debugfs.cmds")
	if err := os.WriteFile(cmds, []byte(script), 0o600); err != nil {
		return "", err
	}
	if out, err := exec.Command("/usr/sbin/debugfs", "-w", "-f", cmds,
		base).CombinedOutput(); err != nil {
		return "", fmt.Errorf("debugfs: %v: %s", err, out)
	}
	// debugfs answers 0 whatever its commands did, so the result is read back
	out, err := exec.Command("/usr/sbin/debugfs", "-R", "stat /sbin/bugnet-init",
		base).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "/usr/local/lib/bugnet/bugnet-run") {
		return "", fmt.Errorf("the base has no /sbin/bugnet-init: %v: %s", err, out)
	}
	return base, os.Chmod(base, 0o444)
}

// slot is one builder's jailed Firecracker in its netns and scope
type slot struct {
	n      int
	name   string
	net    netslot.Slot
	scope  cgroup.Scope
	spec   jail.Spec
	dir    *os.File
	pid    int
	status string
}

// build boots a builder slot on a new volume over the lab base and snapshots it
func (e *env) build(bin string, size hostcfg.Size) (_ Built, err error) {
	policy, err := liveConfigPolicy()
	if err != nil {
		return Built{}, err
	}
	thin, dev, err := e.pool.NewFromOrigin(size.DiskGiB, e.origin)
	if err != nil {
		return Built{}, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, e.pool.Delete(thin))
		}
	}()
	sl, err := e.newSlot(bin, size, policy)
	if sl != nil {
		defer func() { err = errors.Join(err, sl.remove()) }()
	}
	if err != nil {
		return Built{}, err
	}
	rdev, err := jail.BlockDev(dev)
	if err != nil {
		return Built{}, err
	}
	if err := jail.MakeNode(sl.dir, filepath.Base(templates.RootPath), unix.S_IFBLK|0o600, rdev,
		sl.spec.UID); err != nil {
		return Built{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	agents := Agents{Exe: e.exe, Parent: e.helpers}
	rec := records.Record{Jail: sl.spec.Root(), PID: sl.pid, Slot: sl.n}
	tpl, err := templates.BootAndSnapshot(ctx, templates.Build{
		ID: Version + "/" + size.Name, Size: size, VMM: vmm.Dial(sl.dir, sl.pid),
		Agent: func(ctx context.Context, req agentwire.Request) (envelope.End, error) {
			return agents.Call(ctx, rec, req, nil, func(envelope.Envelope) error { return nil })
		},
		Jail: sl.dir, UID: sl.spec.UID, Kernel: filepath.Join(bin, "vmlinux"),
		Dir:   filepath.Join(e.work, "templates", Version, size.Name),
		Stage: filepath.Join(e.work, "templates"),
	})
	if err != nil {
		return Built{}, err
	}
	// the builder ends before its volume goes inactive, which flushes it for the clones
	if err := sl.scope.Remove(); err != nil {
		return Built{}, err
	}
	if err := e.pool.Deactivate(thin); err != nil {
		return Built{}, err
	}
	return Built{Template: tpl, ThinID: thin}, nil
}

// liveConfigPolicy is the production slot policy with the server's installed mining list
func liveConfigPolicy() (netslot.Policy, error) {
	var cfg hostcfg.Config
	var err error
	for _, p := range []string{"../deploy-host/host.toml", "../../../deploy/host/host.toml"} {
		if cfg, err = hostcfg.Load(p); err == nil {
			break
		}
	}
	if err != nil {
		return netslot.Policy{}, err
	}
	return netslot.NewPolicy(cfg.Network)
}

// newSlot starts a builder's Firecracker at its API socket, its slot number from the top down
func (e *env) newSlot(bin string, size hostcfg.Size, p netslot.Policy) (_ *slot, err error) {
	n := e.next
	e.next--
	name := "tvm" + randHex(4)
	s := &slot{n: n, name: name, net: netslot.New(n, topSlot+1)}
	s.net.UID = jailBase + n
	adm := hostcfg.Admission{OverheadBaseMiB: 40, OverheadDivisor: 256}
	ioc := hostcfg.IO{Device: "sdb", ReadBps: 50_000_000, WriteBps: 50_000_000, ReadIOPS: 200,
		WriteIOPS: 200, Weight: 100}
	s.scope = cgroup.VMScope(name, cgroup.LimitsFor(size,
		adm.OverheadFor(size.MemoryMiB)+builderHeadroomMiB, ioc))
	s.spec = jail.Spec{ID: name, UID: jailBase + n, GID: jailBase + n,
		ChrootBase: filepath.Join("/run/bugnet-host/jail", name), NetNS: s.net.NS,
		ParentCgroup: waiter.VMMCgroup(s.scope), ExecFile: filepath.Join(bin, "firecracker")}
	if err := s.spec.Check(); err != nil {
		return nil, err
	}
	if err := netslot.Setup(s.net, p); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.remove())
		}
	}()
	if err := os.Mkdir(s.spec.ChrootBase, 0o711); err != nil {
		return s, err
	}
	s.status = filepath.Join(e.work, name+".exit")
	status, err := os.OpenFile(s.status, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return s, err
	}
	defer func() { _ = status.Close() }()
	errFile, err := os.OpenFile(s.status+".err", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return s, err
	}
	defer func() { _ = errFile.Close() }()
	argv := append([]string{filepath.Join(bin, "jailer")}, jail.JailerArgs(s.spec)...)
	if _, err := waiter.Spawn(e.exe, s.scope, argv, status, errFile, waiterBase+n); err != nil {
		return s, err
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.dir == nil {
		if time.Now().After(deadline) {
			return s, fmt.Errorf("the Firecracker of %s is not up in 10s: %s", name,
				waiter.Tail(errFile))
		}
		time.Sleep(10 * time.Millisecond)
		dir, err := os.Open(s.spec.Root())
		if err != nil {
			continue
		}
		pid, perr := pidOf(dir, s.spec.PIDFile())
		_, serr := os.Stat(filepath.Join(s.spec.Root(), jail.APISocket))
		if perr != nil || serr != nil {
			_ = dir.Close()
			continue
		}
		s.dir, s.pid = dir, pid
	}
	return s, nil
}

func pidOf(dir *os.File, rel string) (int, error) {
	f, err := jail.OpenBeneath(dir, rel, unix.O_RDONLY)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	b := make([]byte, 32)
	n, _ := f.Read(b)
	return strconv.Atoi(strings.TrimSpace(string(b[:max(n, 0)])))
}

// remove ends the builder and removes its jail, netns, scope and files
func (s *slot) remove() error {
	var errs []error
	errs = append(errs, s.scope.Remove())
	if s.dir != nil {
		errs = append(errs, jail.Unbind(s.dir, filepath.Base(templates.KernelPath)))
		_ = s.dir.Close()
	}
	errs = append(errs, os.RemoveAll(s.spec.ChrootBase), netslot.Teardown(s.net))
	if s.status != "" {
		for _, p := range []string{s.status, s.status + ".err"} {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Agents is an agent caller for live tests, a helper per call as the core's own will be
// It connects the jail's v.sock, checked against the record's pid, and hands it to a helper
// The helper runs as the slot's helper uid in a group of its own under Parent
type Agents struct {
	Exe, Parent string
}

// Call runs one agent call for the VM of r
func (a Agents) Call(ctx context.Context, r records.Record, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error) {
	dir, err := os.OpenFile(r.Jail, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return envelope.End{}, err
	}
	defer func() { _ = dir.Close() }()
	c, err := jail.Connect(ctx, dir, jail.VsockSocket, r.PID)
	if err != nil {
		return envelope.End{}, err
	}
	f, err := c.File()
	_ = c.Close()
	if err != nil {
		return envelope.End{}, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(time.Minute)
	}
	h, err := helper.Start(ctx, a.Exe, helper.Spawn{UID: helperBase + r.Slot,
		GID: helperBase + r.Slot, Cgroup: a.Parent, Vsock: f, Deadline: deadline})
	_ = f.Close()
	if err != nil {
		return envelope.End{}, err
	}
	return h.Call(ctx, req, in, out)
}
