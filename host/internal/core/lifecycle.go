package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// The core's own bounds and rates (spec 3.2, 3.3, 3.9, 3.10)
const (
	// MaxLifetime is the longest life of a VM, a day and the patch window's 7 minutes (12.5 c)
	MaxLifetime = 24*time.Hour + 7*time.Minute
	// SweepEvery is the core's sweep, heartbeat, exits, lifetimes, detector, pings
	SweepEvery = 10 * time.Second
	// ReclaimEvery is the gap between two VMs memory reclaim ends
	ReclaimEvery = 2 * time.Second
	// ReclaimPoll is how often reclaim reads MemAvailable, so a fast toucher is seen within it
	ReclaimPoll = 250 * time.Millisecond
	// createWait is ready_timeout, the longest a create may take
	createWait = 60 * time.Second
	// pingWait bounds one agent ping, silentAfter turns a VM degraded
	pingWait    = 5 * time.Second
	silentAfter = 30 * time.Second
	// identityWait bounds the identity call of a create
	identityWait = 10 * time.Second
	// wakeWait bounds a wake a relay request or a packet asks for
	wakeWait = 5 * time.Second
	// idleShare is the guest CPU under which a VM counts as idle, 2% of one vCPU
	idleShare = 0.02
	// capShare of a cap held over a tick counts as at that cap for the flood rule
	capShare = 0.9
	// recentEnds is how long an end by reclaim or the host's OOM killer stays a problem line
	recentEnds = time.Hour
	// heldLine is how long a CPU hold lasts before it is a problem line
	heldLine = 10 * time.Minute
	// certLine is how long before its end a certificate is a problem line
	certLine = 30 * 24 * time.Hour
	// releaseStale is how old the weekly release check's last run may be before it is a line
	releaseStale = 15 * 24 * time.Hour
	// pingsAtOnce caps the helpers the pings start together
	pingsAtOnce = 16
	// deleteTries and deleteGap retry a busy volume's delete once its VMM is gone
	deleteTries = 50
	deleteGap   = 100 * time.Millisecond
)

// The VMM's log pipes at the jail's root, which the drain reads (S5)
const (
	LogFIFO     = "/fc.log"
	MetricsFIFO = "/fc.metrics"
)

// Cordon holders, a cordon stands while any holder holds it
const (
	cordonOperator  = "operator"
	cordonDisk      = "disk"
	cordonHostTable = "host table"
	cordonEscape    = "escape"
	// cordonWindow is the patch window's, whose reason alone the router's self_window job reads
	cordonWindow = "window"
	// cordonFirecracker holds while the core read no Firecracker version at start (R39)
	cordonFirecracker = "firecracker"
)

// slot is one jailed Firecracker at its API socket in its netns and scope, pooled or a VM's
type slot struct {
	n     int
	name  string
	size  hostcfg.Size
	net   netslot.Slot
	spec  jail.Spec
	scope cgroup.Scope
	dir   *os.File
	pid   int
	start uint64
	vmm   VMM
	fifos [2]*os.File
	// exited is closed once Firecracker ends, through its pidfd
	exited <-chan struct{}
	// bound is true once a VM took the slot and its files carry the VM's id
	bound bool
	// made is what a build made so far, which a teardown removes
	made struct{ netns, jail, files, scope bool }
	// shared is an earlier VM's slot whose number a later VM holds, its netns that VM's
	shared bool
	// kept is a recorded VM's scope alone, its jail and netns held as no slot of this config
	kept bool
}

// vmmLeaf is the group Firecracker runs in, which way C's copy and kvm-pit join (R27)
func (s *slot) vmmLeaf() *cgroup.Group {
	return &cgroup.Group{Path: s.scope.Group().Path + "/" + waiter.VMMLeaf}
}

// vm is one VM the core holds, from its admission until its end
type vm struct {
	// id is the record's id, which never changes, so it is read with no lock
	id   string
	rec  records.Record
	size hostcfg.Size
	slot *slot
	thin uint32
	way  memory.Way
	mem  memory.Prepared
	// ctx ends with the VM, so its agent calls and VMM acts never outlive it
	ctx    context.Context
	cancel context.CancelFunc
	// ready closes once its create ended, done once its end did
	ready     chan struct{}
	readyOnce sync.Once
	done      chan struct{}
	timer     *time.Timer
	// ops lets one pause, tick, wake or end act on the VMM at a time
	ops sync.Mutex
	// putMu makes one writer of the record at a time, each writing the record as it is then
	putMu sync.Mutex
	// wake cuts a balloon wait or an idle tick short
	wake chan struct{}

	// the rest is guarded by Core.mu
	active   time.Time
	paused   bool
	pausedAt time.Time
	inbound  uint64
	lastPing time.Time
	// heard is when the core last knew the agent well, a ping or a resume, silence counts from it
	heard    time.Time
	cpu      time.Duration
	cpuAt    time.Time
	counters netslot.Counters
	countAt  time.Time
	ending   bool
	measured bool
	// escapedBy is the end reason an escape asked for while the VM was in its create
	escapedBy string
	// flips counts the pauses and resumes the core made, a ping across one proves no silence
	flips uint64
	// unsaved is true while the disk lacks the record as the core holds it, a sweep writes it
	unsaved bool
	// owed is a deflate that failed, which each wake and sweep make again until it is made
	owed bool
	// calls counts the agent calls open on the VM, any of which keeps it from an idle pause
	calls int
	// torn is true once an ended VM's slot is torn down, its number freed when the disk says so
	torn bool
	// charge is the MiB admission counted the VM at, held less its use until it settles
	charge int64
}

// Core implements Lifecycle, it keeps the VMs, their slots, admission and the sweeps
type Core struct {
	d   CoreDeps
	cfg hostcfg.Config
	// statusWait is how long a VMM's end waits for its waiter's status (spec 3.11)
	statusWait time.Duration
	// readyWait bounds how long a new slot's Firecracker takes to open its API socket
	readyWait time.Duration
	// testSleep stands in for the balloon and tick waits, which a wake cuts short otherwise
	testSleep func(time.Duration)
	// saved, set by tests, runs once a record's write let go of its lock
	saved func(id string, err error)
	// notes are the core's own failures by what failed, each a problem line until it clears
	notes map[string]string

	mu           sync.Mutex
	vms          map[string]*vm
	inflight     map[string]int64
	held         map[int]bool
	pool         map[string][]*slot
	building     map[string]int
	leftovers    []*slot
	pendingDisks []uint32
	// helperGroups are helpers' groups a Close left, each sweep removes them again
	helperGroups map[string]bool
	// setups are the live VMs whose helpers last failed their setup, a line while any does
	setups map[string]bool
	// tombs are ended VMs whose tombstone the disk has not taken yet, each sweep writes them
	tombs map[string]*vm
	// recordHolds names the record each number is held for until recovery adopts or ends it
	recordHolds map[int]string
	// holds are the checks that keep admission closed until they pass (spec 3.11)
	holds map[string]func() error
	// sweeps counts the sweeps begun, read with no lock
	sweeps       atomic.Uint64
	usedMiB      int64
	useErr       error
	templatesMiB int64
	templatesErr error
	reading      admit.Reading
	cordons      map[string]string
	opDrain      time.Time
	winDrain     time.Time
	// windowRuns is true from a window's cordon until its reboot or an uncordon, never a sweep
	windowRuns bool
	// winGen numbers each run of the window, an uncordon moving it on calls a waiting run off
	winGen int
	// winStarted is the drain_by a run last started for, so the sweep starts a missed one once
	winStarted time.Time
	// winSaved is the drain_by the window store last took, written again only once it changes
	winSaved time.Time
	// fcVersion is the Firecracker the core read at start, which every create records
	fcVersion   string
	devSources  map[netip.Addr]time.Time
	problems    []string
	heldSince   time.Time
	escapes     []string
	cuts        map[string]string
	cutAt       map[string]time.Time
	lastVersion string
	reclaiming  bool
	lastReclaim time.Time
	bootID      string

	// winSaveMu orders the window store's writes, so the last one holds the newest value
	winSaveMu sync.Mutex
	// cordonSaveMu orders the cordon store's writes, so the last one holds the newest cordons
	cordonSaveMu sync.Mutex
	// kvmMu makes one load at a time, so a diff of KVM's threads names one VM's own
	kvmMu sync.Mutex
	// logMu guards the drain and every slot's pipes, which a teardown closes
	logMu sync.Mutex
	drain *net.UnixConn
	// passWait bounds one pass to the drain, a drain that stops reading is dropped
	passWait time.Duration
	// stalledAt is when the core last dropped a drain at its deadline
	stalledAt time.Time
	// stallWait is how long after a stall the core takes no new drain, so stalls stay rare
	stallWait time.Duration

	bg      sync.WaitGroup
	closing chan struct{}
	closed  sync.Once
}

// NewCore makes the core over d, cordoned and holding every recorded slot until recovery ran
func NewCore(d CoreDeps) *Core {
	testSleep := d.Sleep
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Sleep == nil {
		d.Sleep = time.Sleep
	}
	if d.Random == nil {
		d.Random = rand.Reader
	}
	if d.Gate == nil {
		d.Gate = admit.NewGate(d.Cfg.Admission)
	}
	c := &Core{d: d, cfg: d.Cfg, statusWait: 5 * time.Second, readyWait: 10 * time.Second,
		passWait: time.Second, stallWait: 10 * time.Second, testSleep: testSleep,
		notes: map[string]string{},
		vms:   map[string]*vm{}, inflight: map[string]int64{}, held: map[int]bool{},
		pool: map[string][]*slot{}, building: map[string]int{}, cordons: map[string]string{},
		devSources: map[netip.Addr]time.Time{}, cuts: map[string]string{},
		cutAt: map[string]time.Time{}, tombs: map[string]*vm{}, closing: make(chan struct{}),
		helperGroups: map[string]bool{}, setups: map[string]bool{}, recordHolds: map[int]string{},
		holds: map[string]func() error{},
		// admission refuses until the first sweep read real use and the templates (R26)
		useErr: errNotRead, templatesErr: errNotRead}
	if d.Facts != nil {
		c.bootID, _ = d.Facts.BootID()
	}
	// a window announced earlier in this boot holds across the restart, its cordon due at once
	c.restoreWindow()
	// an escape's and the operator's cordon hold across a restart and a reboot alike (R69)
	c.restoreCordons()
	// no create and no pooled slot until recovery adopted or ended every record (R38)
	c.cordons[cordonRecovery] = "recovery has not finished"
	// a VM with no Firecracker version would keep a shipped fix pending for good (R39)
	if c.fcVersion = window.CleanVersion(d.FCVersion); !window.IsVersion(c.fcVersion) {
		c.cordons[cordonFirecracker] = fmt.Sprintf("the Firecracker version is unread, "+
			"firecracker --version gave %q", d.FCVersion)
	}
	c.holdRecorded()
	return c
}

// errNotRead is a part of the host reading no sweep read yet
var errNotRead = errors.New("not read since the core started")

// Adopt takes on an earlier core's VM by pid and start time and arms it as a create does (3.11)
func (c *Core) Adopt(r records.Record) error {
	size, ok := c.cfg.SizeNamed(r.Size)
	switch {
	case !ok:
		return fmt.Errorf("VM %s has no size %q", r.ID, r.Size)
	case c.bootID == "" || r.HostBootID != c.bootID:
		return fmt.Errorf("VM %s is of boot %q, not this one", r.ID, r.HostBootID)
	case r.PID <= 0 || r.Jail == "" || r.Cgroup == "" || r.ThinID == 0 || r.SlotAt.IsZero() ||
		!r.SlotFreedAt.IsZero():
		return fmt.Errorf("VM %s lacks its process, jail, scope, disk or slot", r.ID)
	}
	sl, err := c.recordedSlot(r, size)
	if err != nil {
		return err
	}
	dir, pid, err := c.d.Jails.Open(sl.spec)
	if err != nil {
		return err
	}
	sl.dir, sl.pid = dir, pid
	start, err := c.d.Waiters.StartTime(pid)
	if err == nil && (pid != r.PID || start != r.PIDStartTime) {
		err = fmt.Errorf("VM %s's jail holds pid %d of start %d, the record names %d of %d",
			r.ID, pid, start, r.PID, r.PIDStartTime)
	}
	if err == nil {
		sl.exited, err = c.d.Waiters.Exited(pid)
	}
	if err != nil {
		_ = dir.Close()
		return err
	}
	sl.vmm = c.d.VMMs.Dial(dir, pid)
	if fifos, err := c.d.Jails.Reopen(dir); err == nil {
		sl.fifos = fifos
	}
	now := c.now()
	vctx, cancel := context.WithCancel(context.Background())
	v := &vm{id: r.ID, rec: r, size: size, slot: sl, thin: r.ThinID, ctx: vctx, cancel: cancel,
		ready: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1),
		active: now, paused: r.Paused, pausedAt: now, lastPing: r.LastPing, heard: now}
	if v.paused {
		// a packet wakes a paused VM over the count it had when the core took it on
		v.inbound = c.inboundOf(v)
	}
	v.readyOnce.Do(func() { close(v.ready) })
	c.mu.Lock()
	// the number is free, or held for this record alone since the core started (R38)
	if c.vms[r.ID] != nil || c.tombs[r.ID] != nil ||
		(c.held[r.Slot] && c.recordHolds[r.Slot] != r.ID) {
		c.mu.Unlock()
		cancel()
		_ = dir.Close()
		for _, f := range sl.fifos {
			if f != nil {
				_ = f.Close()
			}
		}
		return fmt.Errorf("VM %s or slot %d is held already", r.ID, r.Slot)
	}
	c.vms[r.ID], c.held[r.Slot] = v, true
	delete(c.recordHolds, r.Slot)
	c.mu.Unlock()
	c.arm(v)
	c.watch(v)
	return nil
}

// Close stops the core's watchers and timers, the VMs keep running as a core restart leaves them
func (c *Core) Close() {
	c.closed.Do(func() {
		close(c.closing)
		c.mu.Lock()
		for _, v := range c.vms {
			if v.timer != nil {
				v.timer.Stop()
			}
		}
		c.mu.Unlock()
		c.logMu.Lock()
		if c.drain != nil {
			_ = c.drain.Close()
			c.drain = nil
		}
		c.logMu.Unlock()
	})
	c.bg.Wait()
}

// Run drives the sweeps until ctx ends, then closes the core
func (c *Core) Run(ctx context.Context) error {
	defer c.Close()
	c.Sweep()
	c.FillPool()
	loop := func(every time.Duration, step func()) {
		c.bg.Go(func() {
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-c.closing:
					return
				case <-t.C:
					step()
				}
			}
		})
	}
	loop(SweepEvery, func() { c.Sweep(); c.FillPool() })
	loop(time.Second, c.Second)
	loop(ReclaimPoll, c.ReclaimStep)
	<-ctx.Done()
	return nil
}

func (c *Core) now() time.Time { return c.d.Now() }

// live answers the VM of id the core holds, nil once it ended
func (c *Core) live(id string) *vm {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.vms[id]
}

// heldLocked answers the record of a VM the core holds or an ended one the disk has not settled
func (c *Core) heldLocked(id string) (records.Record, bool) {
	v := c.tombs[id]
	if v == nil {
		v = c.vms[id]
	}
	if v == nil {
		return records.Record{}, false
	}
	rec := v.rec
	if !v.ending && rec.State != records.StateGone {
		rec.LastPing, rec.Paused = v.lastPing, v.paused
	}
	return rec, true
}

// stored reads a record, the core's own copy first, since the disk may lag a write it refused
func (c *Core) stored(id string) (records.Record, bool, error) {
	c.mu.Lock()
	rec, ok := c.heldLocked(id)
	c.mu.Unlock()
	if ok {
		return rec, true, nil
	}
	return c.d.Records.Get(id)
}

// allRecords reads every record, the core's own copy over the disk's for each VM it holds
func (c *Core) allRecords() ([]records.Record, error) {
	all, err := c.d.Records.All()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, r := range all {
		if rec, ok := c.heldLocked(r.ID); ok {
			all[i] = rec
		}
	}
	return all, nil
}

// Get reads a VM's record, as the core holds it, with the last ping and pause of a live one
func (c *Core) Get(_ Caller, id string) (records.Record, error) {
	rec, ok, err := c.stored(id)
	if err != nil {
		return records.Record{}, err
	}
	if !ok {
		return records.Record{}, notFound()
	}
	return rec, nil
}

// Wait waits until the VM's create ended, then reads it
func (c *Core) Wait(ctx context.Context, cl Caller, id string) (records.Record, error) {
	if v := c.live(id); v != nil {
		select {
		case <-v.ready:
		case <-ctx.Done():
			return records.Record{}, ctx.Err()
		}
	}
	return c.Get(cl, id)
}

// List answers the caller's VMs that are not gone, in id order, a page after the token's id
func (c *Core) List(cl Caller, sel map[string]string, page string, size int) ([]records.Record,
	string, error) {
	all, err := c.allRecords()
	if err != nil {
		return nil, "", err
	}
	if size < 1 {
		size = 1
	}
	var out []records.Record
	for _, r := range all {
		if !owns(cl, r) || r.State == records.StateGone || !carries(r.Labels, sel) ||
			(page != "" && r.ID <= page) {
			continue
		}
		if len(out) == size {
			return out, out[len(out)-1].ID, nil
		}
		out = append(out, r)
	}
	return out, "", nil
}

// Destroy ends a VM as reason, a gone one already being no error
func (c *Core) Destroy(ctx context.Context, _ Caller, id, reason string) error {
	v := c.live(id)
	if v == nil {
		rec, ok, err := c.stored(id)
		switch {
		case err != nil:
			return err
		case !ok:
			return notFound()
		case rec.State == records.StateGone:
			return nil
		}
		return fmt.Errorf("VM %s is %s and the core holds no process for it", id, rec.State)
	}
	select {
	case <-v.ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	return c.end(v, reason, nil, time.Time{})
}

// SetLifetime moves when the core ends a VM as lifetime, never calling its VMM
func (c *Core) SetLifetime(_ Caller, id string, until time.Time) error {
	now := c.now()
	if until.After(now.Add(MaxLifetime)) {
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID,
			"until is more than %v away", MaxLifetime)
	}
	c.mu.Lock()
	v := c.vms[id]
	if v == nil || v.ending || v.rec.State == records.StateCreating {
		c.mu.Unlock()
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "VM %s is not live", id)
	}
	was, until := v.rec.ExpiresAt, until.UTC()
	v.rec.ExpiresAt = until
	c.mu.Unlock()
	if err := c.save(v); err != nil {
		// a change the disk did not take is no change, the router was told it failed
		c.mu.Lock()
		if !v.ending && v.rec.ExpiresAt.Equal(until) {
			// a write that raced the refusal may hold the change, so the sweep writes it back
			v.rec.ExpiresAt, v.unsaved = was, true
		}
		c.mu.Unlock()
		return err
	}
	c.arm(v)
	return nil
}

// save writes the VM's record as it is now, one writer at a time, so no older copy lands last
func (c *Core) save(v *vm) error {
	err := c.put(v)
	if c.saved != nil {
		c.saved(v.id, err)
	}
	return err
}

// put writes the record under the VM's write lock, an error leaving it owed
func (c *Core) put(v *vm) error {
	v.putMu.Lock()
	defer v.putMu.Unlock()
	c.mu.Lock()
	rec := v.rec
	c.mu.Unlock()
	err := c.d.Records.Put(rec)
	what := "record "
	if rec.State == records.StateGone {
		what = "tombstone "
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// a write the disk refused stays owed, the sweep writes the record until the disk takes it
	v.unsaved = err != nil
	c.noteLocked(what+v.id, err)
	return err
}

// Touch counts a call or a relay request as the VM's activity, which holds off its pause
func (c *Core) Touch(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := c.vms[id]; v != nil {
		v.active = c.now()
	}
}

// Wake resumes a paused VM and deflates its balloon, every call to a VM asks it first
func (c *Core) Wake(ctx context.Context, id string) error {
	c.mu.Lock()
	v := c.vms[id]
	if v == nil || v.ending || v.rec.State == records.StateCreating {
		c.mu.Unlock()
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "VM %s is not live", id)
	}
	v.active = c.now()
	c.mu.Unlock()
	select {
	case v.wake <- struct{}{}:
	default:
	}
	return c.resume(ctx, v, true)
}

// resume runs a paused VM again and deflates it, or makes a deflate a running VM owes
func (c *Core) resume(ctx context.Context, v *vm, deflate bool) error {
	v.ops.Lock()
	defer v.ops.Unlock()
	c.mu.Lock()
	paused, ending, owed := v.paused, v.ending, v.owed
	c.mu.Unlock()
	if ending || !paused && !(deflate && owed) {
		return nil
	}
	ctx, cancel := joinCtx(ctx, v.ctx)
	defer cancel()
	if paused {
		if err := v.slot.vmm.Resume(ctx); err != nil {
			return fmt.Errorf("resume %s: %w", v.id, err)
		}
		c.mu.Lock()
		v.paused, v.rec.Paused = false, false
		v.active, v.heard = c.now(), c.now()
		v.flips++
		c.mu.Unlock()
	}
	var derr error
	if deflate {
		derr = c.deflate(ctx, v)
	}
	if !paused {
		return derr
	}
	return errors.Join(derr, c.save(v))
}

// deflate empties a running VM's balloon under its ops lock, a failure owed for later
func (c *Core) deflate(ctx context.Context, v *vm) error {
	err := v.slot.vmm.SetBalloon(ctx, 0)
	c.mu.Lock()
	v.owed = err != nil
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("deflate %s: %w", v.id, err)
	}
	return nil
}

// retryDeflates makes each deflate a running VM owes, its wake line kept until it is made
func (c *Core) retryDeflates() {
	for _, v := range c.running() {
		c.mu.Lock()
		owed := v.owed && !v.paused
		c.mu.Unlock()
		if !owed {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), wakeWait)
		c.note("wake "+v.id, c.resume(ctx, v, true))
		cancel()
	}
}

// joinCtx ends with either context
func joinCtx(a, b context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(a)
	stop := context.AfterFunc(b, cancel)
	return ctx, func() { stop(); cancel() }
}

// OpenGate wakes the VM, then answers a new 32-byte route token whose SHA-256 the record keeps
func (c *Core) OpenGate(ctx context.Context, _ Caller, id string, port int) (string, error) {
	if err := c.Wake(ctx, id); err != nil {
		return "", err
	}
	raw := make([]byte, 32)
	if _, err := io.ReadFull(c.d.Random, raw); err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])
	c.mu.Lock()
	v := c.vms[id]
	if v == nil || v.ending {
		c.mu.Unlock()
		return "", notFound()
	}
	wasHash, wasPort := v.rec.RouteTokenHash, v.rec.GatePort
	v.rec.RouteTokenHash, v.rec.GatePort = hash, port
	c.mu.Unlock()
	if err := c.save(v); err != nil {
		// the relay never wants a token the router did not get
		c.mu.Lock()
		if !v.ending && v.rec.RouteTokenHash == hash {
			// a write that raced the refusal may hold the token, so the sweep writes it back
			v.rec.RouteTokenHash, v.rec.GatePort, v.unsaved = wasHash, wasPort, true
		}
		c.mu.Unlock()
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// Route answers the relay's route to a VM with a token, waking nothing and counting as no use
func (c *Core) Route(id string) (routes.Route, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.vms[id]
	if v == nil || v.ending || v.rec.State == records.StateCreating ||
		v.rec.RouteTokenHash == "" || v.slot == nil {
		return routes.Route{}, false
	}
	return routes.Route{ID: id, Slot: v.slot.n, Addr: v.slot.net.G, Port: v.rec.GatePort,
		TokenHash: v.rec.RouteTokenHash, Paused: v.paused}, true
}

// RelayWake wakes a VM for a relay request whose token matched, within wakeWait
func (c *Core) RelayWake(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, wakeWait)
	defer cancel()
	return c.Wake(ctx, id)
}

// Cordon refuses new creates for the operator's reason until Uncordon
func (c *Core) Cordon(reason string) {
	defer c.saveCordons()
	c.mu.Lock()
	defer c.mu.Unlock()
	if reason == "" {
		reason = "operator"
	}
	c.cordons[cordonOperator] = reason
}

// Uncordon clears the operator's, the escape and the window's cordons, a failed disk's once healthy
func (c *Core) Uncordon() {
	failed, _, _, _ := c.diskState()
	defer c.saveWindow()
	defer c.saveCordons()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range []string{cordonOperator, cordonDisk, cordonEscape, cordonWindow} {
		if k == cordonDisk && failed {
			continue
		}
		delete(c.cordons, k)
	}
	c.escapes = nil
	// a running window sees its generation move on and stops, and the backstop may run it again
	c.windowRuns, c.winStarted = false, time.Time{}
	c.winGen++
	now := c.now()
	if !c.opDrain.After(now) {
		c.opDrain = time.Time{}
	}
	// a passed window is cleared, so the next sweep sets the window after it (spec 8.5 step 4)
	if !c.winDrain.After(now) {
		c.winDrain = time.Time{}
	}
}

// savedEscapes is how many of the newest escape lines the cordon store keeps
const savedEscapes = 32

// saveCordons writes the cordons only an uncordon clears, so a restart or a reboot keeps them
func (c *Core) saveCordons() {
	if c.d.Cordons == nil {
		return
	}
	c.cordonSaveMu.Lock()
	defer c.cordonSaveMu.Unlock()
	c.mu.Lock()
	v := window.Cordons{Operator: c.cordons[cordonOperator]}
	if _, on := c.cordons[cordonEscape]; on {
		v.Escape = true
		v.Escapes = slices.Clone(c.escapes[max(0, len(c.escapes)-savedEscapes):])
	}
	c.mu.Unlock()
	c.note("cordon state", c.d.Cordons.SaveCordons(v))
}

// restoreCordons takes back the saved cordons, a store that does not read cordoning on its own
func (c *Core) restoreCordons() {
	if c.d.Cordons == nil {
		return
	}
	v, err := c.d.Cordons.LoadCordons()
	if err != nil {
		// the unread cordons may be an escape's, so the core cordons until an operator looks
		c.cordons[cordonOperator] = fmt.Sprintf("the saved cordons do not read: %v", err)
		c.noteLocked("cordon state", err)
		return
	}
	if v.Operator != "" {
		c.cordons[cordonOperator] = v.Operator
	}
	if v.Escape {
		c.cordons[cordonEscape] = "escape suspected"
		c.escapes = v.Escapes
	}
}

// cordonedLocked answers whether any holder cordons and why
func (c *Core) cordonedLocked() (bool, string) {
	if len(c.cordons) == 0 {
		return false, ""
	}
	keys := make([]string, 0, len(c.cordons))
	for k := range c.cordons {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var why []string
	for _, k := range keys {
		// holds that wait alike read as one reason, so the line keeps its words while they drain
		if !slices.Contains(why, c.cordons[k]) {
			why = append(why, c.cordons[k])
		}
	}
	return true, strings.Join(why, "; ")
}

// Allow adds a dev_sources entry until then, which the dev identity may call from (spec 3.7)
func (c *Core) Allow(a netip.Addr, until time.Time) error {
	ttl := until.Sub(c.now())
	if !a.Is4() || ttl < time.Second || ttl > 24*time.Hour {
		return fmt.Errorf("an allow of %s for %v, want IPv4 for 1s to 24h", a, ttl)
	}
	if err := c.d.Slots.AllowDev(a, ttl); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.devSources[a] = until
	return nil
}

// Live says whether a holds a dev_sources entry at now, the core being the server's DevSources
func (c *Core) Live(a netip.Addr, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	until, ok := c.devSources[a.Unmap()]
	return ok && until.After(now)
}

// EscapeSuspected ends a VM whose socket peer is not its VMM, cordons and raises the line (3.1)
func (c *Core) EscapeSuspected(id string, cause error) {
	c.mu.Lock()
	c.cordons[cordonEscape] = "escape suspected"
	c.escapes = append(c.escapes, fmt.Sprintf("escape suspected: VM %s: %v", id, cause))
	v := c.vms[id]
	creating := v != nil && !v.ending && v.rec.State == records.StateCreating
	if creating {
		// a VM in its create is ended by the create itself, which owns what it made so far
		v.escapedBy = records.EndVMMCrash
	}
	c.mu.Unlock()
	c.saveCordons()
	switch {
	case creating:
		v.cancel()
	case v != nil:
		_ = c.end(v, records.EndVMMCrash, nil, time.Time{})
	}
}

// scopeOf names a live VM's scope, the zero scope for none
func (c *Core) scopeOf(id string) cgroup.Scope {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := c.vms[id]; v != nil && v.slot != nil {
		return v.slot.scope
	}
	return cgroup.Scope{}
}

// paused says whether the core holds the VM paused
func (c *Core) paused(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.vms[id]
	return v != nil && v.paused
}

// slotsHeld counts the slot numbers in use
func (c *Core) slotsHeld() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.held)
}
