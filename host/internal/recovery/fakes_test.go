package recovery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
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

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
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

// The boot ids of this boot and of the one before it
const (
	thisBoot    = "boot-2"
	earlierBoot = "boot-1"
)

// t0 is Monday 7 December 2026 at 16 hours UTC, the earlier core's last heartbeat
var t0 = time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)

// shippedHash is the host table hash the fakes ship and read unless a test changes it
const shippedHash = "496427d9"

// rig is a real core over fakes, recovery's deps over the same fakes, and a real record store
type rig struct {
	t     *testing.T
	cfg   hostcfg.Config
	dir   string
	store *records.Store
	beat  records.Heartbeat
	core  *core.Core

	mu   sync.Mutex
	now  time.Time
	log  []string
	hash string
	// hashErr is bugnet_host missing, mount the jail tmpfs as read, synced chrony's answer
	hashErr error
	mount   Mount
	synced  bool

	pool    *fakePool
	cgroups *fakeCgroups
	waiters *fakeWaiters
	jails   *fakeJails
	slots   *fakeSlots
	agents  *fakeAgents
	tpls    *fakeTemplates
	parts   *fakeParts
}

// prodConfig is host.toml from the checkout or host-test's deploy-host, its folders the test's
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
	cfg.Relay.CertDir = filepath.Join(dir, "relay")
	for _, d := range []string{cfg.Firecracker.Dir, cfg.Firecracker.JailDir,
		cfg.Firecracker.TemplatesDir, cfg.Relay.CertDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func newRig(t *testing.T) *rig {
	t.Helper()
	cfg := prodConfig(t)
	dir := t.TempDir()
	store, err := records.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, cfg: cfg, dir: dir, store: store,
		beat: records.NewHeartbeat(filepath.Join(dir, "heartbeat")),
		now:  t0.Add(5 * time.Minute), hash: shippedHash, synced: true,
		mount: Mount{FSType: "tmpfs", Options: []string{"rw", "nosuid", "relatime",
			"size=12582912k", "mode=711", "inode64"}}}
	if err := r.beat.Beat(t0); err != nil {
		t.Fatal(err)
	}
	// volume 7 is the template's disk every VM's snapshots
	r.pool = &fakePool{r: r, vols: map[uint32]disk.Volume{7: {ID: 7, Sectors: 1 << 21}},
		next: 100, origins: []string{"/var/lib/bugnet-host/images/2026.12.1/base.ext4"}}
	r.cgroups = &fakeCgroups{r: r, populated: map[string]bool{},
		events: map[string]cgroup.MemEvents{}}
	r.waiters = &fakeWaiters{r: r, start: map[int]uint64{}, status: map[string]waiter.Status{},
		exited: map[int]chan struct{}{}, byName: map[string]int{}, next: 5000}
	r.jails = &fakeJails{r: r, dir: t.TempDir()}
	r.slots = &fakeSlots{r: r, stuck: map[int]bool{}}
	r.agents = &fakeAgents{r: r, silent: map[string]bool{}}
	r.tpls = &fakeTemplates{r: r, vols: []uint32{7}}
	r.parts = &fakeParts{r: r, names: map[string][]string{}}
	return r
}

// coreDeps are the deps of the core the rig starts, every part a fake
func (r *rig) coreDeps() core.CoreDeps {
	return core.CoreDeps{
		Cfg: r.cfg, Records: r.store, Gate: admit.NewGate(r.cfg.Admission),
		Disks: r.pool, Memory: fakeMemory{r: r}, Cgroups: r.cgroups, Templates: r.tpls,
		Host: fakeHost{r: r}, Jails: r.jails, Waiters: r.waiters, VMMs: fakeVMMs{r: r},
		Slots: r.slots, Agents: r.agents, Heartbeat: r.beat, Now: r.clock,
		Facts: fakeFacts{r: r}, Policy: netslot.Policy{},
		LogsDir: filepath.Join(r.dir, "logs"), HelpersCgroup: "/helpers", Version: "test",
		FCVersion: "1.18.0", Sleep: func(time.Duration) {},
	}
}

// start makes the core recovery runs before, as a restart of bugnet-host makes it
func (r *rig) start() *core.Core {
	r.t.Helper()
	c := core.NewCore(r.coreDeps())
	r.t.Cleanup(c.Close)
	r.core = c
	return c
}

// deps are recovery's deps over the rig's fakes and its core
func (r *rig) deps() Deps {
	return Deps{
		Cfg: r.cfg, Records: r.store, Heartbeat: r.beat, Pool: r.pool, Cgroups: r.cgroups,
		Waiters: r.waiters, Templates: r.tpls, Agents: r.agents, Slots: r.slots,
		Jails: r.jails, Parts: r.parts, Core: r.core,
		HostHash: func() (string, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.hash, r.hashErr
		},
		HostTableHash: shippedHash,
		Mount: func(target string) (Mount, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			if target != r.cfg.Firecracker.JailDir {
				return Mount{}, fmt.Errorf("no mount at %s", target)
			}
			return r.mount, nil
		},
		ClockSynced: func() (bool, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.synced, nil
		},
		Now: r.clock, Sleep: func(time.Duration) {},
	}
}

// recover starts the core and runs recovery over the rig, failing the test on an error
func (r *rig) recover() Report {
	r.t.Helper()
	r.start()
	rep, err := Run(context.Background(), r.deps())
	if err != nil {
		r.t.Fatalf("recovery: %v", err)
	}
	return rep
}

func (r *rig) clock() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.now
}

func (r *rig) advance(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.now = r.now.Add(d)
}

func (r *rig) step(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, name)
}

func (r *rig) steps() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.log)
}

func (r *rig) clearLog() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = nil
}

// set changes a field of the rig under its lock
func (r *rig) set(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f()
}

// prod is the production caller
func (r *rig) prod() core.Caller {
	id := r.cfg.Identities[0]
	c := core.Caller{Identity: id}
	c.Source, _ = netip.ParseAddr(id.From)
	return c
}

// spec is how an earlier core left one VM
type spec struct {
	key, client, size string
	state             records.State
	boot              string
	slot              int
	life              time.Duration
	// alive keeps its VMM running, waiter keeps its scope held after the VMM ended
	alive, waiter, paused bool
}

// vm writes the record an earlier core left for s and makes the fakes show its parts
func (r *rig) vm(s spec) records.Record {
	r.t.Helper()
	if s.client == "" {
		s.client = core.SelfClient
	}
	if s.size == "" {
		s.size = "canary"
	}
	if s.state == "" {
		s.state = records.StateRunning
	}
	if s.boot == "" {
		s.boot = thisBoot
	}
	if s.life == 0 {
		s.life = 2 * time.Hour
	}
	dep := core.MainDeployment
	for _, id := range r.cfg.Identities {
		if id.Name == s.client {
			dep = id.Deployment
		}
	}
	rec := records.Record{ID: records.VMID(s.client, dep, s.key), Key: s.key, Deployment: dep,
		Client: s.client, Size: s.size, ImageVersion: testVersion, CreatedAt: t0.Add(-time.Hour),
		ExpiresAt: t0.Add(-time.Hour).Add(s.life), State: s.state, HostBootID: s.boot,
		Paused: s.paused}
	if s.state != records.StateCreating {
		name := fmt.Sprintf("bn%d-%08x", s.slot, s.slot+1)
		scope := cgroup.VMScope(name, cgroup.Limits{})
		js := jail.Spec{ID: name, ChrootBase: filepath.Join(r.cfg.Firecracker.JailDir, name),
			ExecFile: filepath.Join(r.cfg.Firecracker.Dir, "firecracker")}
		pid := r.waiters.add(name, s.alive)
		rec.Slot, rec.UID, rec.SlotAt = s.slot, r.cfg.Firecracker.JailUIDBase+s.slot,
			rec.CreatedAt
		rec.Jail, rec.Cgroup = js.Root(), scope.Rel()
		rec.PID, rec.PIDStartTime = pid, uint64(pid)*10
		rec.ThinID = r.pool.add(false)
		// a reboot took every part but the disk
		if s.boot == thisBoot {
			r.cgroups.setPopulated(scope.Unit, s.alive || s.waiter)
			r.parts.add("scope", scope.Unit)
			r.parts.add("netns", fmt.Sprintf("bn%d", s.slot))
			r.parts.add("jail", name)
		}
	}
	if err := r.store.Put(rec); err != nil {
		r.t.Fatal(err)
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

// req is a create request of size for key
func req(key, size string, life time.Duration) *hostv1.CreateVMRequest {
	return &hostv1.CreateVMRequest{Key: key, Deployment: core.MainDeployment, Size: size,
		Lifetime: durationpb.New(life), ImageVersion: testVersion}
}

// hasLine says whether a problem line holds want
func hasLine(lines []string, want string) bool {
	return slices.ContainsFunc(lines, func(l string) bool { return strings.Contains(l, want) })
}

// index is where want first is in got, -1 for nowhere
func index(got []string, want string) int {
	return slices.Index(got, want)
}

type fakePool struct {
	r       *rig
	mu      sync.Mutex
	vols    map[uint32]disk.Volume
	next    uint32
	origins []string
	// attachErr fails AttachOrigin, busy answers ErrBusy that many times
	attachErr error
	busy      int
}

// add makes a volume, pending a delete when deleting
func (p *fakePool) add(deleting bool) uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.next++
	p.vols[p.next] = disk.Volume{ID: p.next, Sectors: 1 << 21, Deleting: deleting}
	return p.next
}

func (p *fakePool) ids() []uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []uint32
	for id := range p.vols {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (p *fakePool) NewFromOrigin(int, string) (uint32, string, error) {
	return 0, "", errors.New("no volume from an origin here")
}

func (p *fakePool) Snapshot(uint32) (uint32, string, error) {
	id := p.add(false)
	p.r.step(fmt.Sprintf("snapshot %d", id))
	return id, fmt.Sprintf("/dev/mapper/thin-%d", id), nil
}

func (p *fakePool) Delete(id uint32) error {
	p.mu.Lock()
	if p.busy > 0 {
		p.busy--
		p.mu.Unlock()
		return disk.ErrBusy
	}
	delete(p.vols, id)
	p.mu.Unlock()
	p.r.step(fmt.Sprintf("delete volume %d", id))
	return nil
}

func (p *fakePool) Discard(uint32) error { return nil }

func (p *fakePool) Health() (disk.Health, error) { return disk.Health{}, nil }

func (p *fakePool) AttachOrigin(base string) (string, error) {
	p.mu.Lock()
	err := p.attachErr
	p.mu.Unlock()
	p.r.step("attach " + base)
	return "/dev/loop9", err
}

func (p *fakePool) Origins() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.origins)
}

func (p *fakePool) Volumes() []disk.Volume {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []disk.Volume
	for _, id := range slices.Sorted(func(yield func(uint32) bool) {
		for id := range p.vols {
			if !yield(id) {
				return
			}
		}
	}) {
		out = append(out, p.vols[id])
	}
	return out
}

type fakeMemory struct{ r *rig }

func (m fakeMemory) Prepare(w memory.Way, _ memory.Template, _ *os.File,
	_ *cgroup.Group) (memory.Prepared, error) {
	m.r.step("memory " + string(w))
	return memory.Prepared{MemPath: "/mem", StatePath: "/vmstate",
		Cleanup: func() error { return nil }}, nil
}

type fakeCgroups struct {
	r         *rig
	mu        sync.Mutex
	populated map[string]bool
	events    map[string]cgroup.MemEvents
}

func (g *fakeCgroups) setPopulated(unit string, on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.populated[unit] = on
}

func (g *fakeCgroups) setEvents(unit string, ev cgroup.MemEvents) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.events[unit] = ev
}

func (g *fakeCgroups) Kill(s cgroup.Scope) error {
	g.r.step("kill " + s.Unit)
	g.r.waiters.killScope(s.Unit)
	g.setPopulated(s.Unit, false)
	return nil
}

func (g *fakeCgroups) Remove(s cgroup.Scope) error {
	g.r.step("remove scope " + s.Unit)
	g.r.waiters.killScope(s.Unit)
	g.setPopulated(s.Unit, false)
	g.r.parts.remove("scope", s.Unit)
	return nil
}

func (g *fakeCgroups) Use(string) (int64, error) { return 0, nil }

func (g *fakeCgroups) Events(s cgroup.Scope) (cgroup.MemEvents, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.events[s.Unit], nil
}

func (g *fakeCgroups) CPU(cgroup.Scope) (time.Duration, error) { return 0, nil }
func (g *fakeCgroups) KVMThreads() ([]int, error)              { return nil, nil }
func (g *fakeCgroups) AddThreads(string, []int) error          { return nil }

func (g *fakeCgroups) Populated(s cgroup.Scope) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.populated[s.Unit], nil
}

func (g *fakeCgroups) RemoveGroup(path string) error {
	g.r.step("remove group " + path)
	g.r.parts.remove("helper", path)
	return nil
}

type fakeWaiters struct {
	r      *rig
	mu     sync.Mutex
	start  map[int]uint64
	status map[string]waiter.Status
	exited map[int]chan struct{}
	byName map[string]int
	next   int
}

// add starts a fake VMM for a slot of name, running when alive, and answers its pid
func (w *fakeWaiters) add(name string, alive bool) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.next++
	pid := w.next
	w.byName[name] = pid
	w.exited[pid] = make(chan struct{})
	if alive {
		w.start[pid] = uint64(pid) * 10
	} else {
		close(w.exited[pid])
	}
	return pid
}

// end ends a VM's VMM as its own end would, its waiter writing st when st is set
func (w *fakeWaiters) end(rec records.Record, st *waiter.Status) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st != nil {
		w.status[rec.ID+".exit"] = *st
	}
	if _, ok := w.start[rec.PID]; ok {
		delete(w.start, rec.PID)
		close(w.exited[rec.PID])
	}
}

// killScope ends every process of the scope's slot, as cgroup.kill does
func (w *fakeWaiters) killScope(unit string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	name := strings.TrimSuffix(strings.TrimPrefix(unit, "bugnet-vm-"), ".scope")
	pid, ok := w.byName[name]
	if _, running := w.start[pid]; ok && running {
		delete(w.start, pid)
		close(w.exited[pid])
	}
}

func (w *fakeWaiters) Spawn(s cgroup.Scope, _ []string, _, _ *os.File, _ int) (int, error) {
	name := strings.TrimSuffix(strings.TrimPrefix(s.Unit, "bugnet-vm-"), ".scope")
	pid := w.add(name, true)
	w.r.cgroups.setPopulated(s.Unit, true)
	w.r.parts.add("scope", s.Unit)
	w.r.step("waiter " + name)
	return pid - 1, nil
}

func (w *fakeWaiters) Status(path string) (waiter.Status, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st, ok := w.status[filepath.Base(path)]
	return st, ok, nil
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

func (w *fakeWaiters) StartTime(pid int) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st, ok := w.start[pid]
	if !ok {
		return 0, fmt.Errorf("no process %d: %w", pid, fs.ErrNotExist)
	}
	return st, nil
}

type fakeJails struct {
	r   *rig
	dir string
}

func (j *fakeJails) Make(s jail.Spec) error {
	j.r.step("jail " + s.ID)
	j.r.parts.add("jail", s.ID)
	return nil
}

func (j *fakeJails) Open(s jail.Spec) (*os.File, int, error) {
	j.r.waiters.mu.Lock()
	pid, ok := j.r.waiters.byName[s.ID]
	_, running := j.r.waiters.start[pid]
	j.r.waiters.mu.Unlock()
	if !ok || !running {
		return nil, 0, fmt.Errorf("no Firecracker in jail %s", s.ID)
	}
	d, err := os.Open(j.dir)
	return d, pid, err
}

func (j *fakeJails) Disk(*os.File, string, int) error { return nil }

func (j *fakeJails) Logs(*os.File, int) ([2]*os.File, error) {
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

func (j *fakeJails) Reopen(d *os.File) ([2]*os.File, error) { return j.Logs(d, 0) }

func (j *fakeJails) Remove(s jail.Spec, _ *os.File) error {
	j.r.step("remove jail " + s.ID)
	j.r.parts.remove("jail", s.ID)
	return nil
}

type fakeVMMs struct{ r *rig }

func (v fakeVMMs) Dial(*os.File, int) core.VMM { return fakeVMM(v) }

type fakeVMM struct{ r *rig }

func (f fakeVMM) ConfigureLogs(context.Context, string, string) error { return nil }
func (f fakeVMM) LoadSnapshot(context.Context, vmm.LoadSpec) error    { return nil }
func (f fakeVMM) SetNetLimits(context.Context, string, vmm.RateLimits, vmm.RateLimits) error {
	return nil
}
func (f fakeVMM) Resume(context.Context) error { f.r.step("resume"); return nil }
func (f fakeVMM) Pause(context.Context) error  { f.r.step("pause"); return nil }
func (f fakeVMM) SetBalloon(context.Context, int) error {
	return nil
}

type fakeSlots struct {
	r     *rig
	mu    sync.Mutex
	stuck map[int]bool
	setup []int
}

func (s *fakeSlots) Setup(sl netslot.Slot, _ netslot.Policy) error {
	s.mu.Lock()
	s.setup = append(s.setup, sl.N)
	s.mu.Unlock()
	s.r.parts.add("netns", sl.NS)
	s.r.step("netns " + sl.NS)
	return nil
}

func (s *fakeSlots) built() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.setup)
}

func (s *fakeSlots) Teardown(sl netslot.Slot) error {
	s.mu.Lock()
	stuck := s.stuck[sl.N]
	s.mu.Unlock()
	if stuck {
		s.r.step("netns stuck " + sl.NS)
		return errors.New("netns: device or resource busy")
	}
	s.r.step("remove netns " + sl.NS)
	s.r.parts.remove("netns", sl.NS)
	return nil
}

func (s *fakeSlots) setStuck(n int, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stuck[n] = on
}

func (s *fakeSlots) Read(netslot.Slot) (netslot.Counters, error) { return netslot.Counters{}, nil }
func (s *fakeSlots) ReadInbound() (map[int]uint64, error)        { return map[int]uint64{}, nil }
func (s *fakeSlots) Cut(netslot.Slot) error                      { return nil }
func (s *fakeSlots) AllowDev(netip.Addr, time.Duration) error    { return nil }

type fakeAgents struct {
	r      *rig
	mu     sync.Mutex
	silent map[string]bool
}

func (a *fakeAgents) setSilent(id string, on bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.silent[id] = on
}

func (a *fakeAgents) Call(_ context.Context, rec records.Record, req agentwire.Request,
	_ io.Reader, _ func(envelope.Envelope) error) (envelope.End, error) {
	a.mu.Lock()
	silent := a.silent[rec.ID]
	a.mu.Unlock()
	a.r.step(req.Call + " " + rec.ID)
	if silent && req.Call == agentwire.CallPing {
		return envelope.End{}, errors.New("the agent is silent")
	}
	return envelope.End{Code: envelope.CodeOK}, nil
}

type fakeTemplates struct {
	r    *rig
	mu   sync.Mutex
	vols []uint32
	// reloadErr fails Reload, onReload runs in it, volsErr fails Volumes
	reloadErr error
	onReload  func()
	volsErr   error
}

func (f *fakeTemplates) Ready(version, _ string) bool { return version == testVersion }
func (f *fakeTemplates) NonZeroMiB(string, string) int64 {
	return 200
}

func (f *fakeTemplates) Get(version, size string) (memory.Template, uint32, bool) {
	if version != testVersion {
		return memory.Template{}, 0, false
	}
	return memory.Template{ID: version + "/" + size, Dir: "/tpl/" + size,
		NonZeroBytes: 200 << 20}, 7, true
}

func (f *fakeTemplates) Reload() error {
	f.mu.Lock()
	err, hook := f.reloadErr, f.onReload
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.r.step("reload templates")
	return err
}

func (f *fakeTemplates) Volumes() ([]uint32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.volsErr != nil {
		return nil, f.volsErr
	}
	return slices.Clone(f.vols), nil
}

// fakeParts keeps the names of what the fakes made, by kind
type fakeParts struct {
	r     *rig
	mu    sync.Mutex
	names map[string][]string
}

func (p *fakeParts) add(kind, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !slices.Contains(p.names[kind], name) {
		p.names[kind] = append(p.names[kind], name)
	}
}

func (p *fakeParts) remove(kind, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.names[kind] = slices.DeleteFunc(p.names[kind], func(n string) bool { return n == name })
}

func (p *fakeParts) list(kind string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := slices.Clone(p.names[kind])
	slices.Sort(out)
	return out
}

func (p *fakeParts) Scopes() ([]string, error)  { return p.list("scope"), nil }
func (p *fakeParts) Netns() ([]string, error)   { return p.list("netns"), nil }
func (p *fakeParts) Jails() ([]string, error)   { return p.list("jail"), nil }
func (p *fakeParts) Helpers() ([]string, error) { return p.list("helper"), nil }

type fakeHost struct{ r *rig }

func (h fakeHost) Read() (admit.Reading, error) {
	return admit.Reading{At: h.r.clock(), TotalMiB: 15958, MemAvailableMiB: 12000}, nil
}

type fakeFacts struct{ r *rig }

func (f fakeFacts) RebootRequired() (bool, error)               { return false, nil }
func (f fakeFacts) ClockSynced() (bool, error)                  { return true, nil }
func (f fakeFacts) SMARTWarnings() ([]string, error)            { return nil, nil }
func (f fakeFacts) CertExpiries() (map[string]time.Time, error) { return nil, nil }
func (f fakeFacts) FCRelease() (window.Release, error) {
	return window.Release{Latest: "v1.18.0", SeenAt: t0}, nil
}
func (f fakeFacts) FCShipped() (string, error)  { return "v1.18.0", nil }
func (f fakeFacts) SecurityFC() (string, error) { return "", nil }
func (f fakeFacts) HostTable() error            { return nil }
func (f fakeFacts) DiskIOError() (string, bool) { return "", false }
func (f fakeFacts) BootID() (string, error)     { return thisBoot, nil }
