package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// testVersion is the image version every fake template is ready at
const testVersion = "2026.12.1"

// rig is a core over fakes of every part, a fake clock and a real record store
type rig struct {
	t     *testing.T
	core  *Core
	deps  CoreDeps
	cfg   hostcfg.Config
	store *records.Store

	mu   sync.Mutex
	now  time.Time
	log  []string
	fail string
	// made counts what each fake made and has not yet removed, by kind
	made map[string]int
	// onSleep runs where the core waits, as guest work during an idle tick
	onSleep func()
	// onStep runs after each act a fake logs, with the act's name
	onStep func(name string)

	host    *fakeHost
	cgroups *fakeCgroups
	tpls    *fakeTemplates
	waiters *fakeWaiters
	vmms    *fakeVMMs
	slots   *fakeSlots
	agents  *fakeAgents
	facts   *fakeFacts
	disks   *fakeDisks
	jails   *fakeJails
}

// prodConfig is host.toml, from the checkout or host-test's deploy-host, its folders the test's
func prodConfig(t *testing.T) hostcfg.Config {
	t.Helper()
	var cfg hostcfg.Config
	var err error
	for _, p := range []string{"../../../deploy/host/host.toml", "../deploy-host/host.toml"} {
		if cfg, err = hostcfg.Load(p); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Firecracker.Dir = filepath.Join(dir, "bin")
	cfg.Firecracker.JailDir = filepath.Join(dir, "jail")
	cfg.Firecracker.TemplatesDir = filepath.Join(dir, "templates")
	for _, d := range []string{cfg.Firecracker.Dir, cfg.Firecracker.JailDir,
		cfg.Firecracker.TemplatesDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

// t0 is Monday 7 December 2026 at 16 hours UTC
var t0 = time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)

func newRig(t *testing.T) *rig {
	t.Helper()
	return newRigWith(t, prodConfig(t))
}

func newRigWith(t *testing.T, cfg hostcfg.Config) *rig {
	t.Helper()
	dir := t.TempDir()
	store, err := records.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, cfg: cfg, store: store, now: t0, made: map[string]int{}}
	r.host = &fakeHost{r: r, avail: 12000, total: 15958}
	r.cgroups = &fakeCgroups{r: r, use: map[string]int64{}, useErr: map[string]error{},
		events: map[string]cgroup.MemEvents{}, cpu: map[string]time.Duration{}}
	r.tpls = &fakeTemplates{r: r, ready: map[string]bool{}}
	for _, s := range cfg.Sizes {
		r.tpls.ready[testVersion+"/"+s.Name] = true
	}
	r.waiters = &fakeWaiters{r: r, status: map[string]waiter.Status{},
		exited: map[int]chan struct{}{}, next: 4000, byUnit: map[string]int{}}
	r.vmms = &fakeVMMs{r: r}
	r.slots = &fakeSlots{r: r, counters: map[int]netslot.Counters{}, inbound: map[int]uint64{}}
	r.agents = &fakeAgents{r: r}
	r.facts = &fakeFacts{r: r, release: window.Release{Latest: "v1.18.0", SeenAt: t0},
		shipped: "v1.18.0", boot: "boot-1"}
	r.disks = &fakeDisks{r: r, next: 100}
	r.jails = &fakeJails{r: r, dir: t.TempDir()}
	r.deps = CoreDeps{
		Cfg: cfg, Records: store, Gate: admit.NewGate(cfg.Admission),
		Disks: r.disks, Memory: &fakeMemory{r: r}, Cgroups: r.cgroups, Templates: r.tpls,
		Host: r.host, Jails: r.jails, Waiters: r.waiters,
		VMMs: r.vmms, Slots: r.slots, Agents: r.agents,
		Detector:  abuse.New(cfg.Detector),
		Heartbeat: records.NewHeartbeat(filepath.Join(dir, "heartbeat")),
		Now:       r.clock, Facts: r.facts, Policy: netslot.Policy{},
		LogsDir: filepath.Join(dir, "logs"), HelpersCgroup: "/helpers", Version: "test",
		// the first line of firecracker --version, which the core trims to 1.18.0
		FCVersion: "Firecracker v1.18.0\n",
		Reboot:    func() error { return r.step("reboot") },
		// the window's value lives on tmpfs in production, here beside the records
		WindowStore: window.SavedAt{Path: filepath.Join(dir, "window.json")},
		// the cordons live on the state disk in production, here beside the records too
		Cordons: window.CordonsAt{Path: filepath.Join(dir, window.CordonsName)},
		Sleep: func(time.Duration) {
			r.mu.Lock()
			f := r.onSleep
			r.mu.Unlock()
			if f != nil {
				f()
			}
		},
	}
	r.core = r.newCore()
	return r
}

// newCore makes a core over the rig's deps as recovery leaves one, its first reading taken
func (r *rig) newCore() *Core {
	c := NewCore(r.deps)
	c.statusWait = 50 * time.Millisecond
	c.readyWait = 100 * time.Millisecond
	r.t.Cleanup(c.Close)
	// the rig stands in for recovery, which adopts the live VMs and then opens admission
	adoptAll(c)
	c.EndRecovery()
	c.refresh(r.clock())
	return c
}

func (r *rig) clock() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

// advance moves the fake clock on
func (r *rig) advance(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.now = r.now.Add(d)
}

// step logs one act of a fake and fails it when the rig is told to
func (r *rig) step(name string) error {
	r.mu.Lock()
	r.log = append(r.log, name)
	fail, hook := r.fail == name, r.onStep
	r.mu.Unlock()
	if hook != nil {
		hook(name)
	}
	if fail {
		return fmt.Errorf("fake %s failed", name)
	}
	return nil
}

// add counts a thing a fake made, or removed with a negative n
func (r *rig) add(kind string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.made[kind] += n
}

// steps is a copy of the log
func (r *rig) steps() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.log)
}

// clearLog forgets the log so far
func (r *rig) clearLog() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = nil
}

// left lists what the fakes made and nothing removed
func (r *rig) left() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for k, n := range r.made {
		if n != 0 {
			out[k] = n
		}
	}
	return out
}

// identity is the caller of a host.toml identity by name
func (r *rig) identity(name string) Caller {
	for _, id := range r.cfg.Identities {
		if id.Name == name {
			c := Caller{Identity: id, Local: id.From == hostcfg.FromLocal}
			if a, err := netip.ParseAddr(id.From); err == nil {
				c.Source = a
			}
			return c
		}
	}
	r.t.Fatalf("no identity %s", name)
	return Caller{}
}

func (r *rig) prod() Caller { return r.identity(SelfClient) }

// req is a create request of size for key, living life
func req(key, size string, life time.Duration) *hostv1.CreateVMRequest {
	dep := "main"
	return &hostv1.CreateVMRequest{Key: key, Deployment: dep, Size: size,
		Lifetime: durationpb.New(life), ImageVersion: testVersion,
		Labels: map[string]string{"placement": key}}
}

// create makes a VM for c and fails the test on a refusal
func (r *rig) create(c Caller, key, size string, life time.Duration) records.Record {
	r.t.Helper()
	q := req(key, size, life)
	q.Deployment = c.Identity.Deployment
	rec, err := r.core.Create(context.Background(), c, q)
	if err != nil {
		r.t.Fatalf("create %s: %v", key, err)
	}
	return rec
}

// record reads a record from the store
func (r *rig) record(id string) records.Record {
	r.t.Helper()
	rec, ok, err := r.store.Get(id)
	if err != nil || !ok {
		r.t.Fatalf("record %s: %v %v", id, ok, err)
	}
	return rec
}

// codeOf answers the refusal code of err, unspecified for none
func codeOf(err error) hostv1.RefusalCode {
	var rf *Refused
	if errors.As(err, &rf) {
		return rf.Code
	}
	return hostv1.RefusalCode_REFUSAL_CODE_UNSPECIFIED
}

// fakeHost answers readings of a server with avail MiB free and cpu pressure
type fakeHost struct {
	r            *rig
	mu           sync.Mutex
	avail, total int64
	cpu          float64
	// availFn overrides avail when set
	availFn func() int64
	reads   int
}

func (h *fakeHost) Read() (admit.Reading, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reads++
	avail := h.avail
	if h.availFn != nil {
		avail = h.availFn()
	}
	_ = h.r.step("admission")
	return admit.Reading{At: h.r.clock(), TotalMiB: h.total, MemAvailableMiB: avail,
		CPUSomeAvg10: h.cpu}, nil
}

func (h *fakeHost) set(avail int64, cpu float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.avail, h.cpu = avail, cpu
}

type fakeDisks struct {
	r      *rig
	mu     sync.Mutex
	next   uint32
	health disk.Health
	busy   int
}

func (d *fakeDisks) NewFromOrigin(int, string) (uint32, string, error) {
	return 0, "", errors.New("the core makes no volume from an origin")
}

func (d *fakeDisks) Snapshot(_ uint32) (uint32, string, error) {
	if err := d.r.step("snapshot disk"); err != nil {
		return 0, "", err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.next++
	d.r.add("volume", 1)
	return d.next, fmt.Sprintf("/dev/mapper/thin-%d", d.next), nil
}

func (d *fakeDisks) Delete(_ uint32) error {
	d.mu.Lock()
	if d.busy > 0 {
		d.busy--
		d.mu.Unlock()
		return disk.ErrBusy
	}
	d.mu.Unlock()
	_ = d.r.step("delete disk")
	d.r.add("volume", -1)
	return nil
}

func (d *fakeDisks) Discard(id uint32) error {
	return d.r.step(fmt.Sprintf("discard disk %d", id))
}

func (d *fakeDisks) Health() (disk.Health, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.health, nil
}

type fakeMemory struct{ r *rig }

func (m *fakeMemory) Prepare(w memory.Way, _ memory.Template, dir *os.File,
	vm *cgroup.Group) (memory.Prepared, error) {
	if err := m.r.step("memory " + string(w)); err != nil {
		return memory.Prepared{}, err
	}
	if dir == nil || (w == memory.Private && vm == nil) {
		return memory.Prepared{}, errors.New("no jail or no group")
	}
	m.r.add("memory", 1)
	once := sync.Once{}
	return memory.Prepared{MemPath: "/mem", StatePath: "/vmstate", Cleanup: func() error {
		once.Do(func() { m.r.add("memory", -1) })
		return nil
	}}, nil
}

type fakeCgroups struct {
	r      *rig
	mu     sync.Mutex
	use    map[string]int64
	useErr map[string]error
	events map[string]cgroup.MemEvents
	cpu    map[string]time.Duration
	kvm    []int
}

func (g *fakeCgroups) Kill(_ cgroup.Scope) error {
	_ = g.r.step("kill")
	return nil
}

func (g *fakeCgroups) Remove(_ cgroup.Scope) error {
	_ = g.r.step("remove scope")
	g.r.add("scope", -1)
	return nil
}

func (g *fakeCgroups) Use(path string) (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.use[path], g.useErr[path]
}

func (g *fakeCgroups) Events(s cgroup.Scope) (cgroup.MemEvents, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.events[s.Unit], nil
}

func (g *fakeCgroups) CPU(s cgroup.Scope) (time.Duration, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cpu[s.Unit], nil
}

func (g *fakeCgroups) setCPU(unit string, d time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.cpu[unit] = d
}

func (g *fakeCgroups) KVMThreads() ([]int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.kvm), nil
}

func (g *fakeCgroups) AddThreads(_ string, tids []int) error {
	return g.r.step(fmt.Sprintf("kvm threads %v", tids))
}

type fakeTemplates struct {
	r     *rig
	mu    sync.Mutex
	ready map[string]bool
}

func (f *fakeTemplates) Ready(version, size string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready[version+"/"+size]
}

func (f *fakeTemplates) NonZeroMiB(_, _ string) int64 { return 200 }

func (f *fakeTemplates) Get(version, size string) (memory.Template, uint32, bool) {
	_ = f.r.step("template")
	if !f.Ready(version, size) {
		return memory.Template{}, 0, false
	}
	return memory.Template{ID: version + "/" + size, Dir: "/tpl/" + version + "/" + size,
		NonZeroBytes: 200 << 20}, 7, true
}

type fakeJails struct {
	r   *rig
	dir string
	mu  sync.Mutex
	// reopened are the pipes Reopen gave an adopting core
	reopened []*os.File
}

func (j *fakeJails) Make(_ jail.Spec) error {
	if err := j.r.step("jail"); err != nil {
		return err
	}
	j.r.add("jail", 1)
	return nil
}

func (j *fakeJails) Open(spec jail.Spec) (*os.File, int, error) {
	if err := j.r.step("open jail"); err != nil {
		return nil, 0, err
	}
	d, err := os.Open(j.dir)
	if err != nil {
		return nil, 0, err
	}
	return d, j.r.waiters.pidOf(spec.ID), nil
}

func (j *fakeJails) Disk(_ *os.File, _ string, _ int) error {
	return j.r.step("disk node")
}

func (j *fakeJails) Logs(_ *os.File, _ int) ([2]*os.File, error) {
	if err := j.r.step("log pipes"); err != nil {
		return [2]*os.File{}, err
	}
	var out [2]*os.File
	for i := range out {
		f, err := os.CreateTemp(j.dir, "fifo-")
		if err != nil {
			return [2]*os.File{}, err
		}
		out[i] = f
	}
	return out, nil
}

func (j *fakeJails) Reopen(d *os.File) ([2]*os.File, error) {
	fifos, err := j.Logs(d, 1)
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, f := range fifos {
		if f != nil {
			j.reopened = append(j.reopened, f)
		}
	}
	return fifos, err
}

func (j *fakeJails) Remove(_ jail.Spec, _ *os.File) error {
	_ = j.r.step("remove jail")
	j.r.add("jail", -1)
	return nil
}

type fakeWaiters struct {
	r      *rig
	mu     sync.Mutex
	status map[string]waiter.Status
	exited map[int]chan struct{}
	next   int
	// byUnit is each scope's VMM pid, one past its waiter's
	byUnit map[string]int
}

func (w *fakeWaiters) Spawn(s cgroup.Scope, _ []string, status, errFile *os.File,
	uid int) (int, error) {
	// systemd-run makes the scope whatever the waiter does after
	w.r.add("scope", 1)
	if err := w.r.step("waiter"); err != nil {
		return 0, err
	}
	if status == nil || errFile == nil || uid <= 0 || s.Limits.MemoryMax <= 0 {
		return 0, errors.New("a spawn without its files, a uid or limits")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.next++
	w.exited[w.next+1] = make(chan struct{})
	w.byUnit[s.Unit] = w.next + 1
	return w.next, nil
}

// pidOf is the VMM pid of the slot named name, which its jail's pid file would name
func (w *fakeWaiters) pidOf(name string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.byUnit[cgroup.VMScope(name, cgroup.Limits{}).Unit]
}

func (w *fakeWaiters) Status(path string) (waiter.Status, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st, ok := w.status[filepath.Base(path)]
	return st, ok, nil
}

func (w *fakeWaiters) setStatus(id string, st waiter.Status) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.status[id+".exit"] = st
}

func (w *fakeWaiters) Exited(pid int) (<-chan struct{}, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	ch, ok := w.exited[pid]
	if !ok {
		return nil, fmt.Errorf("no process %d", pid)
	}
	return ch, nil
}

// end closes the pidfd of pid as a VMM's end would
func (w *fakeWaiters) end(pid int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.exited[pid])
}

func (w *fakeWaiters) StartTime(_ int) (uint64, error) { return 1234, nil }

type fakeVMMs struct {
	r  *rig
	mu sync.Mutex
	// hang makes every call wait for its context, as a VMM that never answers
	hang bool
}

func (v *fakeVMMs) Dial(_ *os.File, _ int) VMM { return &fakeVMM{v: v} }

func (v *fakeVMMs) setHang(h bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.hang = h
}

type fakeVMM struct{ v *fakeVMMs }

func (f *fakeVMM) call(ctx context.Context, name string) error {
	f.v.mu.Lock()
	hang := f.v.hang
	f.v.mu.Unlock()
	if hang {
		_ = f.v.r.step("hung " + name)
		<-ctx.Done()
		return ctx.Err()
	}
	return f.v.r.step(name)
}

func (f *fakeVMM) ConfigureLogs(ctx context.Context, _, _ string) error {
	return f.call(ctx, "configure logs")
}

func (f *fakeVMM) LoadSnapshot(ctx context.Context, s vmm.LoadSpec) error {
	if !s.ClockRealtime || s.MemPath == "" || s.StatePath == "" {
		return errors.New("a load without its files or clock_realtime")
	}
	err := f.call(ctx, "load")
	f.v.r.cgroups.mu.Lock()
	f.v.r.cgroups.kvm = append(f.v.r.cgroups.kvm, 9000+len(f.v.r.cgroups.kvm))
	f.v.r.cgroups.mu.Unlock()
	return err
}

func (f *fakeVMM) SetNetLimits(ctx context.Context, _ string, rx, tx vmm.RateLimits) error {
	if rx.BytesPerSec != 12_500_000 || tx.PacketsPerSec != 20_000 {
		return fmt.Errorf("limits %+v %+v", rx, tx)
	}
	return f.call(ctx, "limits")
}

func (f *fakeVMM) Resume(ctx context.Context) error { return f.call(ctx, "resume") }
func (f *fakeVMM) Pause(ctx context.Context) error  { return f.call(ctx, "pause") }
func (f *fakeVMM) SetBalloon(ctx context.Context, mib int) error {
	return f.call(ctx, fmt.Sprintf("balloon %d", mib))
}

type fakeSlots struct {
	r       *rig
	mu      sync.Mutex
	readErr error
	// stuck makes every netns teardown fail, as a netns a process still holds
	stuck    bool
	counters map[int]netslot.Counters
	inbound  map[int]uint64
	allowed  []netip.Addr
}

func (s *fakeSlots) Setup(sl netslot.Slot, _ netslot.Policy) error {
	// the record is written as creating before the slot step (spec 3.3)
	if all, _ := s.r.store.All(); slices.ContainsFunc(all, func(rec records.Record) bool {
		return rec.State == records.StateCreating
	}) {
		_ = s.r.step("record creating")
	}
	if sl.UID <= 0 {
		return errors.New("a slot with no jail uid")
	}
	if err := s.r.step("netns"); err != nil {
		return err
	}
	s.r.add("netns", 1)
	// a new netns loads its slot table, whose counters start at zero
	s.mu.Lock()
	delete(s.counters, sl.N)
	s.mu.Unlock()
	return nil
}

func (s *fakeSlots) Teardown(_ netslot.Slot) error {
	s.mu.Lock()
	stuck := s.stuck
	s.mu.Unlock()
	if stuck {
		_ = s.r.step("netns stuck")
		return errors.New("netns: device or resource busy")
	}
	_ = s.r.step("netns removed")
	s.r.add("netns", -1)
	return nil
}

func (s *fakeSlots) setStuck(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stuck = on
}

func (s *fakeSlots) Read(sl netslot.Slot) (netslot.Counters, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counters[sl.N], s.readErr
}

func (s *fakeSlots) ReadInbound() (map[int]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[int]uint64{}
	for k, v := range s.inbound {
		out[k] = v
	}
	return out, nil
}

func (s *fakeSlots) Cut(sl netslot.Slot) error {
	return s.r.step(fmt.Sprintf("cut %d", sl.N))
}

func (s *fakeSlots) AllowDev(a netip.Addr, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allowed = append(s.allowed, a)
	return nil
}

// script answers one call as a helper would, with envelopes and an end
type script func(ctx context.Context, rec records.Record, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error)

type fakeAgents struct {
	r  *rig
	mu sync.Mutex
	// silent makes pings fail, as a guest whose agent stopped answering
	silent bool
	reqs   []agentwire.Request
	// scripts answer the calls they name, every other call ends with an empty end
	scripts map[string]script
}

// script makes s answer every later call named call
func (a *fakeAgents) script(call string, s script) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.scripts == nil {
		a.scripts = map[string]script{}
	}
	a.scripts[call] = s
}

// last is the newest request named call, false for none
func (a *fakeAgents) last(call string) (agentwire.Request, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := len(a.reqs) - 1; i >= 0; i-- {
		if a.reqs[i].Call == call {
			return a.reqs[i], true
		}
	}
	return agentwire.Request{}, false
}

func (a *fakeAgents) Call(ctx context.Context, rec records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	if rec.PID <= 0 || rec.Jail == "" {
		return envelope.End{}, errors.New("an agent call with no VMM pid or jail")
	}
	a.mu.Lock()
	a.reqs = append(a.reqs, req)
	silent, s := a.silent, a.scripts[req.Call]
	a.mu.Unlock()
	if err := a.r.step(req.Call); err != nil {
		return envelope.End{}, err
	}
	if silent && req.Call == agentwire.CallPing {
		return envelope.End{}, errors.New("the agent is silent")
	}
	if s != nil {
		return s(ctx, rec, req, in, out)
	}
	return envelope.End{}, nil
}

type fakeFacts struct {
	r        *rig
	mu       sync.Mutex
	reboot   bool
	unsynced bool
	smart    []string
	certs    map[string]time.Time
	release  window.Release
	shipped  string
	security string
	// releaseErr and shippedErr fail the reads of fc-release.json and fc-shipped
	releaseErr error
	shippedErr error
	// rebootErr and securityErr fail the reads of the reboot flag and the security mark
	rebootErr   error
	securityErr error
	table       error
	ioError     string
	boot        string
}

func (f *fakeFacts) lock() func() { f.mu.Lock(); return f.mu.Unlock }

func (f *fakeFacts) RebootRequired() (bool, error) {
	defer f.lock()()
	return f.reboot, f.rebootErr
}
func (f *fakeFacts) ClockSynced() (bool, error) { defer f.lock()(); return !f.unsynced, nil }
func (f *fakeFacts) SMARTWarnings() ([]string, error) {
	defer f.lock()()
	return slices.Clone(f.smart), nil
}

func (f *fakeFacts) CertExpiries() (map[string]time.Time, error) {
	defer f.lock()()
	return f.certs, nil
}
func (f *fakeFacts) FCRelease() (window.Release, error) {
	defer f.lock()()
	return f.release, f.releaseErr
}
func (f *fakeFacts) FCShipped() (string, error) {
	defer f.lock()()
	return f.shipped, f.shippedErr
}
func (f *fakeFacts) SecurityFC() (string, error) {
	defer f.lock()()
	return f.security, f.securityErr
}
func (f *fakeFacts) HostTable() error { defer f.lock()(); return f.table }
func (f *fakeFacts) DiskIOError() (string, bool) {
	defer f.lock()()
	return f.ioError, f.ioError != ""
}
func (f *fakeFacts) BootID() (string, error) { defer f.lock()(); return f.boot, nil }

// startLine is the start line of the tests' host, whose templates take nothing on disk
var startLine = admit.StartLine(admit.Budget(15958, 2048, 0), 85)

// hasLine says whether a problem line holds want
func hasLine(lines []string, want string) bool {
	return slices.ContainsFunc(lines, func(l string) bool { return strings.Contains(l, want) })
}

// subsequence says whether want appears in got in order, with anything between
func subsequence(got, want []string) bool {
	i := 0
	for _, g := range got {
		if i < len(want) && g == want[i] {
			i++
		}
	}
	return i == len(want)
}
