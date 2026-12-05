//go:build linux

package recovery

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"
	"google.golang.org/protobuf/types/known/durationpb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/testvm"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// TestMain also runs this binary as the waiter, the copier, the pre-read and the helper
func TestMain(m *testing.M) {
	testvm.Dispatch()
	code := m.Run()
	if err := testvm.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "testvm close: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// liveTemplates serves testvm's templates and reads them back through the cache cgroup
type liveTemplates struct {
	built   map[string]testvm.Built
	preRead func(string) error
}

func (l *liveTemplates) Ready(version, size string) bool {
	_, _, ok := l.Get(version, size)
	return ok
}

func (l *liveTemplates) NonZeroMiB(version, size string) int64 {
	t, _, _ := l.Get(version, size)
	return (t.NonZeroBytes + 1<<20 - 1) >> 20
}

func (l *liveTemplates) Get(version, size string) (memory.Template, uint32, bool) {
	b, ok := l.built[size]
	if version != testvm.Version || !ok {
		return memory.Template{}, 0, false
	}
	return b.Template, b.ThinID, true
}

func (l *liveTemplates) Reload() error {
	var errs []error
	for _, b := range l.built {
		for _, f := range []string{memory.MemFile, memory.StateFile} {
			errs = append(errs, l.preRead(filepath.Join(b.Template.Dir, f)))
		}
	}
	return errors.Join(errs...)
}

func (l *liveTemplates) Volumes() ([]uint32, error) {
	var out []uint32
	for _, b := range l.built {
		out = append(out, b.ThinID)
	}
	return out, nil
}

// liveFacts reads a healthy host, the server's own facts are Task 22's
type liveFacts struct{}

func (liveFacts) RebootRequired() (bool, error)               { return false, nil }
func (liveFacts) ClockSynced() (bool, error)                  { return true, nil }
func (liveFacts) SMARTWarnings() ([]string, error)            { return nil, nil }
func (liveFacts) CertExpiries() (map[string]time.Time, error) { return nil, nil }
func (liveFacts) FCRelease() (window.Release, error) {
	return window.Release{Latest: "v1.18.0", SeenAt: time.Now()}, nil
}
func (liveFacts) FCShipped() (string, error)  { return "v1.18.0", nil }
func (liveFacts) SecurityFC() (string, error) { return "", nil }
func (liveFacts) HostTable() error            { return nil }
func (liveFacts) DiskIOError() (string, bool) { return "", false }
func (liveFacts) BootID() (string, error)     { return bootID() }

func bootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b)), err
}

type hostReader struct{}

func (hostReader) Read() (admit.Reading, error) { return admit.ReadHost() }

// live is one test's host, its state folder shared by the core that stops and the next one
type live struct {
	t      *testing.T
	cfg    hostcfg.Config
	dir    string
	tpls   *liveTemplates
	agents *core.Agents
	policy netslot.Policy
	exe    string
	hash   string
}

// quiet fails unless the host holds no VM part, so recovery here never takes another's
func quiet(t *testing.T, cfg hostcfg.Config) {
	t.Helper()
	if out, _ := exec.Command("/usr/bin/systemctl", "is-active",
		"bugnet-host.service").Output(); strings.TrimSpace(string(out)) == "active" {
		t.Fatal("bugnet-host runs on this host, recovery here would take its VMs")
	}
	p := NewParts(cfg, testvm.HelpersCgroup(t))
	scopes, err := p.Scopes()
	if err != nil {
		t.Fatal(err)
	}
	jails, err := p.Jails()
	if err != nil {
		t.Fatal(err)
	}
	var slots []string
	nss, err := p.Netns()
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range nss {
		if netnsRE.MatchString(ns) {
			slots = append(slots, ns)
		}
	}
	if len(scopes)+len(jails)+len(slots) > 0 {
		t.Fatalf("the host holds VM parts of another run: scopes %v, jails %v, netns %v",
			scopes, jails, slots)
	}
}

func newLive(t *testing.T) *live {
	t.Helper()
	cfg := testvm.Config(t)
	cfg.Admission.ShareTemplate = true
	cfg.Relay.CertDir = t.TempDir()
	canary, ok := cfg.SizeNamed("canary")
	if !ok {
		t.Fatal("no size canary")
	}
	tpls := &liveTemplates{built: map[string]testvm.Built{"canary": testvm.Get(t, canary)},
		preRead: testvm.Pool(t).PreRead}
	quiet(t, cfg)
	policy, err := netslot.NewPolicy(cfg.Network)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	hash, err := netslot.HostHash()
	if err != nil {
		t.Fatalf("bugnet_host: %v", err)
	}
	if _, err := bootID(); err != nil {
		t.Fatal(err)
	}
	return &live{t: t, cfg: cfg, dir: t.TempDir(), tpls: tpls, policy: policy, exe: exe,
		agents: core.NewAgents(cfg, testvm.Exe(t), testvm.HelpersCgroup(t)), hash: hash}
}

// store opens the state folder's records, as each core's start does
func (l *live) store() *records.Store {
	l.t.Helper()
	s, err := records.Open(l.dir)
	if err != nil {
		l.t.Fatal(err)
	}
	return s
}

// deps are a core's production parts over the test's state folder and testvm's templates
func (l *live) deps(s *records.Store) core.CoreDeps {
	return core.CoreDeps{
		Cfg: l.cfg, Records: s, Gate: admit.NewGate(l.cfg.Admission),
		Disks: testvm.Pool(l.t).Pool, Memory: core.SystemMemory{}, Cgroups: core.SystemCgroups{},
		Templates: l.tpls, Host: hostReader{}, Jails: core.SystemJails{},
		Waiters: core.SystemWaiters{Exe: l.exe}, VMMs: core.SystemVMMs{},
		Slots: core.SystemSlots{}, Agents: l.agents, Detector: abuse.New(l.cfg.Detector),
		Facts: liveFacts{}, Policy: l.policy,
		Heartbeat: records.NewHeartbeat(filepath.Join(l.dir, "heartbeat")),
		LogsDir:   filepath.Join(l.dir, "logs"), HelpersCgroup: testvm.HelpersCgroup(l.t),
		Version: "live", FCVersion: testvm.FCVersion(l.t),
	}
}

// first starts the core that makes the VM, on fresh state with nothing to recover
func (l *live) first(d core.CoreDeps) *core.Core {
	c := core.NewCore(d)
	c.EndRecovery()
	// the first reading and heartbeat, as Run's first sweep takes them
	c.Sweep()
	return c
}

// recover starts a new core over the same state folder and runs recovery before it
func (l *live) recover() (*core.Core, *records.Store, Report) {
	l.t.Helper()
	s := l.store()
	c := core.NewCore(l.deps(s))
	l.t.Cleanup(c.Close)
	start := time.Now()
	rep, err := Run(context.Background(), Deps{
		Cfg: l.cfg, Records: s, Heartbeat: records.NewHeartbeat(filepath.Join(l.dir,
			"heartbeat")),
		Pool: testvm.Pool(l.t).Pool, Cgroups: SystemCgroups{},
		Waiters: core.SystemWaiters{Exe: l.exe}, Templates: l.tpls, Agents: l.agents,
		Slots: core.SystemSlots{}, Jails: core.SystemJails{},
		Parts: NewParts(l.cfg, testvm.HelpersCgroup(l.t)), Core: c,
		HostHash: netslot.HostHash, HostTableHash: l.hash, Mount: ReadMount,
		ClockSynced: ClockSynced,
	})
	if err != nil {
		l.t.Fatalf("recovery: %v", err)
	}
	l.t.Logf("recovery took %v: %+v", time.Since(start).Round(time.Millisecond), rep)
	if rep.Cordoned {
		l.t.Errorf("recovery left the host cordoned: %s", rep.Reason)
	}
	c.Sweep()
	return c, s, rep
}

// prod is the production caller
func (l *live) prod() core.Caller {
	id := l.cfg.Identities[0]
	c := core.Caller{Identity: id}
	c.Source, _ = netip.ParseAddr(id.From)
	return c
}

func (l *live) req(key string) *hostv1.CreateVMRequest {
	return &hostv1.CreateVMRequest{Key: key, Deployment: core.MainDeployment, Size: "canary",
		Lifetime: durationpb.New(10 * time.Minute), ImageVersion: testvm.Version}
}

// noLeftovers checks the host holds nothing of the test's VMs but what keep names
func (l *live) noLeftovers(keep ...records.Record) {
	l.t.Helper()
	var units, jails, slots []string
	var thins []uint32
	for _, r := range keep {
		units = append(units, filepath.Base(r.Cgroup))
		jails = append(jails, filepath.Base(filepath.Dir(r.Jail)))
		slots = append(slots, "bn"+strconv.Itoa(r.Slot))
		thins = append(thins, r.ThinID)
	}
	p := NewParts(l.cfg, testvm.HelpersCgroup(l.t))
	for kind, list := range map[string]func() ([]string, error){"scope": p.Scopes,
		"jail": p.Jails, "netns": p.Netns, "helper group": p.Helpers} {
		got, err := list()
		if err != nil {
			l.t.Fatal(err)
		}
		for _, n := range got {
			if kind == "netns" && !netnsRE.MatchString(n) {
				continue
			}
			if !slices.Contains(units, n) && !slices.Contains(jails, n) &&
				!slices.Contains(slots, n) {
				l.t.Errorf("a %s %s stays", kind, n)
			}
		}
	}
	tpls, _ := l.tpls.Volumes()
	for _, v := range testvm.Pool(l.t).Volumes() {
		if !slices.Contains(tpls, v.ID) && !slices.Contains(thins, v.ID) {
			l.t.Errorf("volume %d stays", v.ID)
		}
	}
	es, err := os.ReadDir(filepath.Join(l.dir, "vms"))
	if err != nil {
		l.t.Fatal(err)
	}
	for _, e := range es {
		if strings.HasPrefix(e.Name(), "slot-") {
			l.t.Errorf("the slot file %s stays", e.Name())
		}
	}
	for _, m := range mountsUnder(l.t, l.cfg.Firecracker.JailDir) {
		if !slices.ContainsFunc(jails, func(j string) bool {
			return strings.HasPrefix(m, filepath.Join(l.cfg.Firecracker.JailDir, j)+"/")
		}) {
			l.t.Errorf("the mount %s stays", m)
		}
	}
}

// mountsUnder lists the mount points below dir, as this process sees them
func mountsUnder(t *testing.T, dir string) []string {
	t.Helper()
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if fs := strings.Fields(sc.Text()); len(fs) > 4 &&
			strings.HasPrefix(unescape(fs[4]), dir+"/") {
			out = append(out, unescape(fs[4]))
		}
	}
	return out
}

// stopper freezes a core at one create step, as a crash leaves its work there
type stopper struct {
	at      string
	reached chan struct{}
	once    sync.Once
}

// stop blocks for good at the named step, and lets every other step by
func (s *stopper) stop(name string) {
	if name != s.at {
		return
	}
	s.once.Do(func() { close(s.reached) })
	select {}
}

type stopSlots struct {
	core.SlotMaker
	s *stopper
}

func (w stopSlots) Setup(sl netslot.Slot, p netslot.Policy) error {
	w.s.stop("record")
	err := w.SlotMaker.Setup(sl, p)
	w.s.stop("netns")
	return err
}

type stopJails struct {
	core.JailMaker
	s *stopper
}

func (w stopJails) Make(spec jail.Spec) error {
	err := w.JailMaker.Make(spec)
	w.s.stop("jail")
	return err
}

func (w stopJails) Disk(dir *os.File, dev string, uid int) error {
	err := w.JailMaker.Disk(dir, dev, uid)
	w.s.stop("disk node")
	return err
}

type stopWaiters struct {
	core.Waiters
	s *stopper
}

func (w stopWaiters) Spawn(scope cgroup.Scope, argv []string, status, errFile *os.File,
	uid int) (int, error) {
	pid, err := w.Waiters.Spawn(scope, argv, status, errFile, uid)
	w.s.stop("waiter")
	return pid, err
}

type stopVMMs struct {
	core.VMMDialer
	s *stopper
}

func (w stopVMMs) Dial(dir *os.File, pid int) core.VMM {
	return stopVMM{VMM: w.VMMDialer.Dial(dir, pid), s: w.s}
}

type stopVMM struct {
	core.VMM
	s *stopper
}

func (w stopVMM) ConfigureLogs(ctx context.Context, log, metrics string) error {
	err := w.VMM.ConfigureLogs(ctx, log, metrics)
	w.s.stop("logs")
	return err
}

func (w stopVMM) LoadSnapshot(ctx context.Context, spec vmm.LoadSpec) error {
	err := w.VMM.LoadSnapshot(ctx, spec)
	w.s.stop("load")
	return err
}

func (w stopVMM) SetNetLimits(ctx context.Context, iface string, rx, tx vmm.RateLimits) error {
	err := w.VMM.SetNetLimits(ctx, iface, rx, tx)
	w.s.stop("limits")
	return err
}

func (w stopVMM) Resume(ctx context.Context) error {
	err := w.VMM.Resume(ctx)
	w.s.stop("resume")
	return err
}

type stopDisks struct {
	core.Disks
	s *stopper
}

func (w stopDisks) Snapshot(src uint32) (uint32, string, error) {
	// the slot's files are the VM's by now
	w.s.stop("bind")
	id, dev, err := w.Disks.Snapshot(src)
	w.s.stop("snapshot")
	return id, dev, err
}

type stopMemory struct {
	core.Memory
	s *stopper
}

func (w stopMemory) Prepare(way memory.Way, t memory.Template, dir *os.File,
	vm *cgroup.Group) (memory.Prepared, error) {
	p, err := w.Memory.Prepare(way, t, dir, vm)
	w.s.stop("memory")
	return p, err
}

type stopAgents struct {
	core.AgentCaller
	s *stopper
}

func (w stopAgents) Call(ctx context.Context, r records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	end, err := w.AgentCaller.Call(ctx, r, req, in, out)
	w.s.stop(req.Call)
	return end, err
}

// The create steps a crash can stop at, in the order spec 3.3 takes them
var createSteps = []string{"record", "netns", "jail", "waiter", "logs", "bind", "snapshot",
	"disk node", "memory", "load", "limits", "resume", agentwire.CallIdentity,
	agentwire.CallPing}

func TestRecoverFromACrashAtEachCreateStep(t *testing.T) {
	testvm.Live(t)
	for _, at := range createSteps {
		t.Run(at, func(t *testing.T) {
			l := newLive(t)
			stop := &stopper{at: at, reached: make(chan struct{})}
			d := l.deps(l.store())
			d.Slots = stopSlots{SlotMaker: d.Slots, s: stop}
			d.Jails = stopJails{JailMaker: d.Jails, s: stop}
			d.Waiters = stopWaiters{Waiters: d.Waiters, s: stop}
			d.VMMs = stopVMMs{VMMDialer: d.VMMs, s: stop}
			d.Disks = stopDisks{Disks: d.Disks, s: stop}
			d.Memory = stopMemory{Memory: d.Memory, s: stop}
			d.Agents = stopAgents{AgentCaller: d.Agents, s: stop}
			c1 := l.first(d)
			key := "crash-" + strings.ReplaceAll(at, " ", "-")
			created := make(chan error, 1)
			go func() {
				_, err := c1.Create(context.Background(), l.prod(), l.req(key))
				created <- err
			}()
			select {
			case <-stop.reached:
			case err := <-created:
				t.Fatalf("the create ended before step %s: %v", at, err)
			case <-time.After(time.Minute):
				t.Fatalf("the create never reached step %s", at)
			}
			// the core stops there for good, as a crash leaves it
			c1.Close()
			c2, s, rep := l.recover()
			id := records.VMID(core.SelfClient, core.MainDeployment, key)
			rec, ok, err := s.Get(id)
			if err != nil || !ok {
				t.Fatalf("the record of the stopped create is lost: %v %v", ok, err)
			}
			if rec.State != records.StateGone || rec.EndReason != records.EndCreateFailed ||
				rep.Ended[id] != records.EndCreateFailed {
				t.Errorf("the stopped create reads %s %s, the report %q", rec.State,
					rec.EndReason, rep.Ended[id])
			}
			l.noLeftovers()
			// a retry of the key answers the tombstone
			got, err := c2.Create(context.Background(), l.prod(), l.req(key))
			if err != nil || got.State != records.StateGone ||
				got.EndReason != records.EndCreateFailed {
				t.Errorf("a retry answers %s %s, %v", got.State, got.EndReason, err)
			}
		})
	}
}

func TestAdoptedVMPowersOffAsGuestExit(t *testing.T) {
	testvm.Live(t)
	l := newLive(t)
	c1 := l.first(l.deps(l.store()))
	rec, err := c1.Create(context.Background(), l.prod(), l.req("adopt-poweroff"))
	if err != nil || rec.State != records.StateRunning {
		t.Fatalf("create: %s %v", rec.State, err)
	}
	// a core restart leaves the VM running in its own scope with its limits (R7)
	c1.Close()
	group := &cgroup.Group{Path: filepath.Join(cgroup.Root, rec.Cgroup)}
	b, err := os.ReadFile(filepath.Join(group.Path, "memory.max"))
	size, _ := l.cfg.SizeNamed("canary")
	want := (int64(size.MemoryMiB) + l.cfg.Admission.OverheadFor(size.MemoryMiB)) << 20
	if err != nil || strings.TrimSpace(string(b)) != strconv.FormatInt(want, 10) {
		t.Errorf("the scope's memory.max reads %q, %v, want %d", b, err, want)
	}
	if err := unixKill0(rec.PID); err != nil {
		t.Fatalf("Firecracker %d did not outlive its core: %v", rec.PID, err)
	}
	c2, s, rep := l.recover()
	if rep.Adopted != 1 || rep.Degraded != 0 || len(rep.Ended) != 0 {
		t.Fatalf("the report reads %+v, want the VM adopted running", rep)
	}
	got, err := c2.Get(l.prod(), rec.ID)
	if err != nil || got.State != records.StateRunning {
		t.Fatalf("the adopted VM reads %s, %v", got.State, err)
	}
	l.noLeftovers(rec)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	_, _ = l.agents.Call(ctx, got, agentwire.Request{Call: agentwire.CallExec,
		Argv: []string{"poweroff", "-f"}}, nil, func(envelope.Envelope) error { return nil })
	var end records.Record
	for {
		if end, _, _ = s.Get(rec.ID); end.State == records.StateGone {
			break
		}
		if time.Since(start) > 15*time.Second {
			t.Fatalf("the adopted VM did not end 15s after poweroff -f: %s", end.State)
		}
		time.Sleep(20 * time.Millisecond)
	}
	st, ok, err := waiter.Read(s.ExitPath(rec.ID))
	if err != nil || !ok {
		t.Fatalf("no waiter status: %v %v", ok, err)
	}
	if end.EndReason != records.EndGuestExit || !end.EndedAt.Equal(st.At.UTC()) {
		t.Errorf("the VM ended %s at %v, its waiter wrote %+v", end.EndReason, end.EndedAt, st)
	}
	t.Logf("poweroff -f ended the adopted VM in %v", st.At.Sub(start).Round(time.Millisecond))
	// the core's end takes the slot down once its tombstone is written
	deadline := time.Now().Add(10 * time.Second)
	for {
		if end, _, _ = s.Get(rec.ID); !end.SlotFreedAt.IsZero() || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	l.noLeftovers()
}

func unixKill0(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Signal(syscall.Signal(0))
}
