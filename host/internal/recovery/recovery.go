// Package recovery brings the host back at core start, before the slot pool and admission (3.11)
package recovery

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// Core is what recovery asks of the core it runs before, *core.Core in production (S26)
type Core interface {
	// BootID is the boot id the core read, which tells this boot's records from a reboot's
	BootID() string
	// HoldRecorded holds every number the records' unfreed slots name, the core's read missing
	HoldRecorded(all []records.Record)
	// Adopt takes on a VM whose process runs, arming its lifetime, its exit watch and its pings
	Adopt(r records.Record) error
	// EndRecord ends a record the core does not hold through the core's destroy path
	EndRecord(r records.Record, reason string, at time.Time) error
	// HoldWhile keeps admission closed while check fails, each sweep checking again
	HoldWhile(what string, check func() error) error
	// Sweeps counts the core's sweeps, so the checks of one sweep share one status wait
	Sweeps() uint64
	// ReclaimNetns tears down an orphan netns, its number held until a sweep removed it
	ReclaimNetns(n int) error
	// DeleteVolume deletes an orphan volume, a sweep retrying it while it fails
	DeleteVolume(id uint32) error
	// Note keeps a failure as a problem line
	Note(what string, err error)
	// EndRecovery lets admission and the slot pool start
	EndRecovery()
}

// Pool is the thin pool, *disk.Pool in production, opened before the core that deletes its disks
type Pool interface {
	core.Disks
	AttachOrigin(baseFile string) (string, error)
	Origins() []string
	Volumes() []disk.Volume
}

// Cgroups is the core's cgroup face with the reads and removals recovery adds
type Cgroups interface {
	core.Cgroups
	// Populated says whether any process lives in the scope, its waiter alone included
	Populated(s cgroup.Scope) (bool, error)
	// RemoveGroup kills what runs in a plain group and removes it, as a helper's
	RemoveGroup(path string) error
}

// Templates is the store of built templates, read back into the cache cgroup at start (R5)
type Templates interface {
	// Reload pre-reads every ready template's files from the cache cgroup
	Reload() error
	// Volumes names every template's thin volume, an error when any template did not read
	Volumes() ([]uint32, error)
}

// Parts lists what the host holds of VMs by name, each kind where the core makes it
type Parts interface {
	// Scopes names the units in bugnet-vms.slice
	Scopes() ([]string, error)
	// Netns names the network namespaces, the slots' bn<N> among them
	Netns() ([]string, error)
	// Jails names the folders in the jail tmpfs
	Jails() ([]string, error)
	// Helpers lists the paths of the helper groups under the helpers' parent group
	Helpers() ([]string, error)
}

// Mount is a mount's filesystem type and its options, the mount's and the filesystem's alike
type Mount struct {
	FSType  string
	Options []string
}

// Deps is what recovery works with, each part behind an interface so tests use fakes
type Deps struct {
	Cfg       hostcfg.Config
	Records   *records.Store
	Heartbeat records.Heartbeat
	Pool      Pool
	Cgroups   Cgroups
	Waiters   core.Waiters
	Templates Templates
	// Agents pings each VM recovery adopts, its answer telling running from degraded
	Agents core.AgentCaller
	Slots  core.SlotMaker
	Jails  core.JailMaker
	Parts  Parts
	Core   Core
	// HostHash reads bugnet_host's hash, netslot.HostHash in production
	HostHash func() (string, error)
	// HostTableHash is the shipped rules' hash, which HostHash must read (S18)
	HostTableHash string
	// Mount reads the mount at a folder, ReadMount in production
	Mount func(target string) (Mount, error)
	// ClockSynced reads whether chrony synced the clock, ClockSynced in production
	ClockSynced func() (bool, error)
	// StatusWait is how long a VM whose waiter may still write its status waits for it
	StatusWait time.Duration
	Now        func() time.Time
	Sleep      func(time.Duration)
}

// Report is what recovery did, the end reason of each record it ended by id
type Report struct {
	Ended                      map[string]string
	Adopted, Degraded, Orphans int
	Cordoned                   bool
	Reason                     string
}

// The jail tmpfs of spec 3.1 as check-host.sh checks it, the slot netns names and the jail names
var (
	jailWant = []string{"nosuid", "mode=711", "size=12582912k"}
	jailDeny = []string{"nodev", "noexec"}
	netnsRE  = regexp.MustCompile(`^bn(0|[1-9][0-9]{0,4})$`)
	jailRE   = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
)

// gateTemp starts the name of a temp file the relay's certificate leaves in a crash (R38)
const gateTemp = ".gate-"

// Pings while adopting, as many at once as helpers the host starts lightly, each bounded
const (
	pingsAtOnce = 32
	pingWait    = 5 * time.Second
)

// A failed read or adoption is tried again, and a status waited for as the core's watch waits
const (
	readTries  = 3
	readGap    = 100 * time.Millisecond
	adoptTries = 3
	statusGap  = 20 * time.Millisecond
	statusWait = 5 * time.Second
)

// errBudget is a status wait the sweep's shared wait cut short, so the next sweep waits again
var errBudget = errors.New("the sweep's status wait ran out, the next sweep waits again")

// recov is one recovery's state, the report it fills and the heartbeat it read
type recov struct {
	d       Deps
	rep     Report
	reasons []string
	boot    string
	// sweepWait is the status wait the checks of one sweep share, renewed each sweep
	sweepWait *budget
	// budget is what this check's status waits spend, nil at start where each VM waits its own
	budget *budget
	// beat is the earlier core's last heartbeat, when VMs that died unseen ended
	beat    time.Time
	beatErr error
}

// budget is status polls one sweep's checks share, so held VMs stall a sweep for one wait
type budget struct {
	mu    sync.Mutex
	set   bool
	sweep uint64
	left  int
}

// renew gives the budget a whole wait once a new sweep reads it
func (b *budget) renew(sweep uint64, polls int) *budget {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.set || b.sweep != sweep {
		b.set, b.sweep, b.left = true, sweep, polls
	}
	return b
}

// spend takes one poll's wait, false once the sweep's wait is spent, a nil budget never spent
func (b *budget) spend() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.left <= 0 {
		return false
	}
	b.left--
	return true
}

// Run decides each record's end or adoption by spec 3.11, the core's paths act, an error cordons
func Run(ctx context.Context, d Deps) (Report, error) {
	if err := d.check(); err != nil {
		return Report{}, err
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Sleep == nil {
		d.Sleep = time.Sleep
	}
	if d.StatusWait <= 0 {
		d.StatusWait = statusWait
	}
	r := &recov{d: d, rep: Report{Ended: map[string]string{}}, boot: d.Core.BootID(),
		sweepWait: &budget{}}
	// 1, the host table and the jail tmpfs, each a hold until it reads right
	r.hold("host table", r.checkHostTable)
	r.hold("jail tmpfs", r.checkJailMount)
	// the earlier core's last heartbeat, read before this core's first sweep writes its own
	r.beat, r.beatErr = d.Heartbeat.Last()
	// 2 to 7, a sweep running them when the records do not read now
	stepped := r.steps(ctx)
	// 7's record-free half, which needs no record to run
	r.orphanLeftovers()
	// 8, the bases and templates read back, then the clock, before admission opens
	r.hold("origins", r.attachOrigins)
	r.hold(core.HoldTemplates, r.reload)
	r.hold("chrony", r.checkClock)
	r.rep.Reason = strings.Join(r.reasons, "; ")
	if stepped {
		d.Core.EndRecovery()
	}
	return r.rep, nil
}

// steps runs steps 2 to 7 once the records read, so one failed read leaves no VM unmanaged
func (r *recov) steps(ctx context.Context) bool {
	ran, first := false, true
	r.hold("records", func() error {
		l, atStart := r, first
		first = false
		if !atStart {
			l = r.fresh()
		}
		all, err := l.d.Records.All()
		if err != nil {
			// no VM is adopted or ended on a guess, a sweep reads again and ends the overdue then
			return fmt.Errorf("records unread, no VM of the earlier core is managed yet: %w", err)
		}
		// the core's own read at its start may have failed, so no recorded number goes unheld
		l.d.Core.HoldRecorded(all)
		// 2 to 6, each record ended or adopted by the core's own paths
		l.records(ctx, all)
		// 7, what no record names, a sweep running it when the records do not read now
		stepped := l.orphans()
		if !atStart && stepped {
			// recovery ends with the steps it could not run as the core started, the pool after
			l.d.Core.EndRecovery()
		}
		ran = atStart && stepped
		return nil
	})
	return ran
}

// fresh is the state of a sweep's check, which reports to no one and spends the sweep's wait
func (r *recov) fresh() *recov {
	return &recov{d: r.d, rep: Report{Ended: map[string]string{}}, boot: r.boot,
		sweepWait: r.sweepWait, budget: r.sweepWait.renew(r.d.Core.Sweeps(), r.polls()),
		beat: r.beat, beatErr: r.beatErr}
}

// polls is how many status reads one VM's whole wait takes
func (r *recov) polls() int {
	return max(readTries, int(r.d.StatusWait/statusGap))
}

// check refuses deps recovery cannot run with
func (d Deps) check() error {
	switch {
	case d.Records == nil || d.Pool == nil || d.Cgroups == nil || d.Waiters == nil ||
		d.Templates == nil || d.Agents == nil || d.Slots == nil || d.Jails == nil ||
		d.Parts == nil || d.Core == nil:
		return errors.New("recovery: a part of its deps is missing")
	case d.HostHash == nil || d.Mount == nil || d.ClockSynced == nil:
		return errors.New("recovery: a reader of the host is missing")
	case d.Core.BootID() == "":
		return errors.New("recovery: the core read no boot id, so no record tells a reboot's")
	}
	return nil
}

// hold keeps admission closed while check fails, its error a reason in the report
func (r *recov) hold(what string, check func() error) {
	if err := r.d.Core.HoldWhile(what, check); err != nil {
		r.rep.Cordoned = true
		r.reasons = append(r.reasons, err.Error())
	}
}

// note keeps what recovery could not do as a problem line until the core restarts
func (r *recov) note(what string, err error) {
	r.d.Core.Note("recovery "+what, err)
}

// checkHostTable wants bugnet_host to read with the shipped rules' hash (S18)
func (r *recov) checkHostTable() error {
	if r.d.HostTableHash == "" {
		return errors.New("host table unchecked: no shipped hash to check it against")
	}
	got, err := r.d.HostHash()
	if err != nil {
		return fmt.Errorf("host table missing: %v", err)
	}
	if got != r.d.HostTableHash {
		return fmt.Errorf("host table changed: it reads %s, the shipped rules %s", got,
			r.d.HostTableHash)
	}
	return nil
}

// checkJailMount wants the jail folder on its own tmpfs with the options of spec 3.1
func (r *recov) checkJailMount() error {
	dir := r.d.Cfg.Firecracker.JailDir
	m, err := r.d.Mount(dir)
	if err != nil {
		return fmt.Errorf("jail tmpfs unread: %v", err)
	}
	if m.FSType != "tmpfs" {
		return fmt.Errorf("jail tmpfs: %s is %s, not tmpfs", dir, m.FSType)
	}
	for _, o := range jailWant {
		if !slices.Contains(m.Options, o) {
			return fmt.Errorf("jail tmpfs: %s lacks %s", dir, o)
		}
	}
	for _, o := range jailDeny {
		if slices.Contains(m.Options, o) {
			return fmt.Errorf("jail tmpfs: %s has %s", dir, o)
		}
	}
	return nil
}

// checkClock wants chrony synced before admission opens (spec 3.12)
func (r *recov) checkClock() error {
	ok, err := r.d.ClockSynced()
	if err != nil {
		return fmt.Errorf("chrony unsynced: %v", err)
	}
	if !ok {
		return errors.New("chrony unsynced")
	}
	return nil
}

// attachOrigins attaches each base the pool's volumes read through, after a reboot (R31)
func (r *recov) attachOrigins() error {
	var errs []error
	for _, base := range r.d.Pool.Origins() {
		if _, err := r.d.Pool.AttachOrigin(base); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", base, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("origins not attached: %v", err)
	}
	return nil
}

// reload reads every template back into the cache cgroup (R5)
func (r *recov) reload() error {
	if err := r.d.Templates.Reload(); err != nil {
		return fmt.Errorf("templates not read back: %v", err)
	}
	return nil
}

// beatFor is when a VM that died unseen ended, the last heartbeat, never before it began
func (r *recov) beatFor(rec records.Record) time.Time {
	if r.beatErr != nil {
		// a later end refunds less, so with no heartbeat an unseen end is now (fail closed)
		r.note("heartbeat", fmt.Errorf("unread, VMs that died unseen end now: %w", r.beatErr))
		return r.d.Now()
	}
	if r.beat.Before(rec.CreatedAt) {
		return rec.CreatedAt
	}
	return r.beat
}

// fate is what recovery found of a VM of this boot, a VMM that runs or why it ended and when
type fate struct {
	alive  bool
	reason string
	at     time.Time
	// unread is a read that kept failing, so whether the VMM runs is not known
	unread error
}

// scopeOf is the scope a record names, false when its cgroup is no VM scope's
func scopeOf(rec records.Record) (cgroup.Scope, bool) {
	s := cgroup.Scope{Unit: path.Base(rec.Cgroup), Slice: cgroup.VMSlice}
	return s, rec.Cgroup != "" && s.Rel() == rec.Cgroup
}

// retried reads again after a failure, a few times, answering the last error
func retried[T any](r *recov, read func() (T, error)) (T, error) {
	var v T
	var err error
	for i := range readTries {
		if v, err = read(); err == nil {
			return v, nil
		}
		if i < readTries-1 {
			r.d.Sleep(readGap)
		}
	}
	return v, err
}

// vmmRuns says whether pid still is the VMM started at start, an error when that stays unread
func (r *recov) vmmRuns(pid int, start uint64) (bool, error) {
	if pid <= 0 {
		return false, nil
	}
	return retried(r, func() (bool, error) {
		st, err := r.d.Waiters.StartTime(pid)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return false, nil
		}
		return err == nil && st == start, err
	})
}

// status reads a VM's waiter status, each VM waiting its own while its waiter may write it (3.11)
func (r *recov) status(id string, wait bool) (waiter.Status, bool, error) {
	tries, gap := readTries, readGap
	if wait {
		tries, gap = r.polls(), statusGap
	}
	var err error
	for i := range tries {
		var st waiter.Status
		var ok bool
		if st, ok, err = r.d.Waiters.Status(r.d.Records.ExitPath(id)); err == nil &&
			(ok || !wait) {
			return st, ok, nil
		}
		if i == tries-1 {
			break
		}
		// a sweep's checks share one wait, a VM it cut short waited for again at the next
		if wait && !r.budget.spend() {
			return waiter.Status{}, false, errBudget
		}
		r.d.Sleep(gap)
	}
	return waiter.Status{}, false, err
}

// fateOf reads a VM's process, its waiter's status and its memory.events (spec 3.11 steps 4, 5)
func (r *recov) fateOf(rec records.Record, now time.Time) fate {
	scope, scoped := scopeOf(rec)
	up, upErr := false, error(nil)
	if scoped {
		up, upErr = retried(r, func() (bool, error) { return r.d.Cgroups.Populated(scope) })
	}
	runs, err := r.vmmRuns(rec.PID, rec.PIDStartTime)
	switch {
	case err != nil:
		// a VM whose process did not read is never ended for it
		return fate{unread: fmt.Errorf("VMM %d of %s unread: %w", rec.PID, rec.ID, err)}
	case runs && (up || upErr != nil):
		// pid and start time match, so a scope that did not read keeps the VM
		return fate{alive: true}
	case runs:
		// a VMM no scope holds is one no cgroup.kill ends, so admission waits for its end
		r.stray(rec)
		return fate{reason: records.EndVMMCrash, at: now}
	}
	var ev cgroup.MemEvents
	evOK := false
	if scoped {
		if e, err := r.d.Cgroups.Events(scope); err == nil {
			ev, evOK = e, true
		}
	}
	// a VM's scope starts with no events, so every one it counts is this VM's (R7)
	why := func(st *waiter.Status) string {
		if evOK {
			if reason := cgroup.ExitReason(cgroup.MemEvents{}, ev); reason != "" {
				return reason
			}
		}
		if st != nil && !st.Signaled && st.Code == 0 {
			// Firecracker exits 0 on the guest's reset, which power-off and halt take too (R8)
			return records.EndGuestExit
		}
		return records.EndVMMCrash
	}
	// a waiter that may hold its scope writes the status just after its VMM ended
	holding := up || upErr != nil
	st, ok, err := r.status(rec.ID, holding)
	switch {
	case errors.Is(err, errBudget):
		return fate{unread: fmt.Errorf("status of %s: %w", rec.ID, err)}
	case err != nil:
		// a status that does not read is no status, as the core's own watch reads it
		r.note("status "+rec.ID, err)
		return fate{reason: why(nil), at: now}
	case ok:
		return fate{reason: why(&st), at: st.At}
	case upErr != nil:
		// the waiter may hold its scope, so its end is no daemon's loss
		r.note("scope "+rec.ID, upErr)
		return fate{reason: why(nil), at: now}
	case up:
		// the waiter holds its scope and wrote no status, its VMM gone (R31)
		return fate{reason: why(nil), at: now}
	}
	// process and waiter gone with no status, which no guest can cause
	return fate{reason: records.EndDaemonLost, at: r.beatFor(rec)}
}

// stray holds admission while a VMM that no scope holds runs, its pid and start time its own
func (r *recov) stray(rec records.Record) {
	id, pid, start := rec.ID, rec.PID, rec.PIDStartTime
	r.hold("stray "+id, func() error {
		switch runs, err := r.vmmRuns(pid, start); {
		case err != nil:
			return fmt.Errorf("VMM %d of %s unread: %w", pid, id, err)
		case runs:
			return fmt.Errorf("VMM %d of %s runs outside its scope", pid, id)
		}
		return nil
	})
}

// strayAfterEnd holds again for a tombstone of this boot whose VMM an end's kill missed (R68)
func (r *recov) strayAfterEnd(rec records.Record) {
	if rec.State != records.StateGone || rec.HostBootID != r.boot || rec.PID <= 0 {
		return
	}
	// a read that fails holds too, so a stray VMM is never let go on a guess
	if runs, err := r.vmmRuns(rec.PID, rec.PIDStartTime); err != nil || runs {
		r.stray(rec)
	}
}

// end ends a record through the core, counting it once its tombstone is on disk
func (r *recov) end(rec records.Record, reason string, at time.Time) error {
	err := r.finish(rec, reason, at)
	if got, ok, gerr := r.d.Records.Get(rec.ID); gerr == nil && ok &&
		got.State == records.StateGone {
		r.rep.Ended[rec.ID] = got.EndReason
	}
	return err
}

// finish hands a record to the core's destroy path, a slot it did not take a line
func (r *recov) finish(rec records.Record, reason string, at time.Time) error {
	err := r.d.Core.EndRecord(rec, reason, at)
	if !errors.Is(err, core.ErrNotTaken) {
		// a failure after the core took the slot is the core's to retry, with its own line
		r.note("end "+rec.ID, nil)
		return nil
	}
	r.note("end "+rec.ID, err)
	if errors.Is(err, core.ErrRecordUnread) {
		// the core ended nothing, so the caller holds admission and a sweep ends it again
		return err
	}
	return nil
}

// again holds admission for an end whose record did not read, each sweep ending it again
func (r *recov) again(rec records.Record, reason string, at time.Time) {
	first := true
	r.hold("end "+rec.ID, func() error {
		l := r
		if first {
			first = false
		} else {
			l = r.fresh()
		}
		return l.finish(rec, reason, at)
	})
}

// overdue ends a VM at or past its expiry by its lifetime, unless it ended on its own before
func (r *recov) overdue(rec records.Record, f fate, now time.Time) (bool, error) {
	if now.Before(rec.ExpiresAt) {
		return false, nil
	}
	at := f.at
	switch {
	case f.alive || f.unread != nil:
		// no lifetime timer ran while the core was down, its end is now
		at = now
	case f.at.Before(rec.ExpiresAt):
		return false, nil
	}
	return true, r.end(rec, records.EndLifetime, at)
}

// records ends or adopts every record in the order of spec 3.11
func (r *recov) records(ctx context.Context, all []records.Record) {
	now := r.d.Now()
	type found struct {
		rec  records.Record
		fate fate
	}
	var live []found
	var creating, unfreed []records.Record
	for _, rec := range all {
		switch {
		case rec.State == records.StateGone:
			if !rec.SlotAt.IsZero() && rec.SlotFreedAt.IsZero() {
				unfreed = append(unfreed, rec)
			}
		case rec.State == records.StateCreating:
			creating = append(creating, rec)
		case rec.HostBootID != r.boot:
			// 2, a VM of an earlier boot died with the host
			if at := r.beatFor(rec); r.end(rec, records.EndHostReboot, at) != nil {
				r.again(rec, records.EndHostReboot, at)
			}
		default:
			f := r.fateOf(rec, now)
			// 3, no lifetime timer ran while the core was down, so overdue VMs end first
			switch ended, err := r.overdue(rec, f, now); {
			case err != nil || !ended && f.unread != nil:
				// a VM whose end or process did not read is held, a sweep deciding it again
				r.later(rec)
			case !ended:
				live = append(live, found{rec, f})
			}
		}
	}
	// 4, the VMs that run, pinged together, then adopted
	var alive []records.Record
	for _, l := range live {
		if l.fate.alive {
			alive = append(alive, l.rec)
		}
	}
	answered := r.ping(ctx, alive)
	for _, rec := range alive {
		r.adopt(rec, answered[rec.ID], now)
	}
	// 5, the VMs whose process is gone, by why it ended
	for _, l := range live {
		if !l.fate.alive && r.end(l.rec, l.fate.reason, l.fate.at) != nil {
			r.later(l.rec)
		}
	}
	// 6, creates the core never finished
	for _, rec := range creating {
		if r.end(rec, records.EndCreateFailed, time.Time{}) != nil {
			r.again(rec, records.EndCreateFailed, time.Time{})
		}
	}
	// tombstones whose slot an earlier core never freed, finished keeping their end
	for _, rec := range unfreed {
		if r.finish(rec, rec.EndReason, rec.EndedAt) != nil {
			r.again(rec, rec.EndReason, rec.EndedAt)
		}
	}
	// an earlier core's end killed the scope alone, so a VMM outside it may still run
	for _, rec := range all {
		r.strayAfterEnd(rec)
	}
}

// ping asks each VM's agent once, a paused guest never, and answers who answered
func (r *recov) ping(ctx context.Context, recs []records.Record) map[string]bool {
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, pingsAtOnce)
	answered := map[string]bool{}
	for _, rec := range recs {
		if rec.Paused {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			cctx, cancel := context.WithTimeout(ctx, pingWait)
			defer cancel()
			end, err := r.d.Agents.Call(cctx, rec, agentwire.Request{Call: agentwire.CallPing},
				nil, func(envelope.Envelope) error { return nil })
			if err == nil && end.Code == envelope.CodeOK {
				mu.Lock()
				answered[rec.ID] = true
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return answered
}

// adopt writes a running VM's state, running when its agent answered or it is paused, then takes it
func (r *recov) adopt(rec records.Record, answered bool, now time.Time) {
	next := rec
	switch {
	case rec.Paused:
		// a VM the core paused while idle stays paused until its next wake and reads running
		next.State = records.StateRunning
	case answered:
		next.State, next.LastPing = records.StateRunning, now.UTC()
	default:
		// a silent agent is never killed at start, the core pings it every sweep (2.8)
		next.State = records.StateDegraded
	}
	if next.State != rec.State || !next.LastPing.Equal(rec.LastPing) {
		if err := r.d.Records.Put(next); err != nil {
			r.note("state "+rec.ID, err)
			next = rec
		}
	}
	if err := r.take(next, now); err != nil {
		r.later(next)
	}
}

// take hands a running VM to the core, trying again, and ends one the core cannot take back
func (r *recov) take(rec records.Record, now time.Time) error {
	var err error
	for i := range adoptTries {
		if err = r.d.Core.Adopt(rec); err == nil {
			r.rep.Adopted++
			if rec.State == records.StateDegraded {
				r.rep.Degraded++
			}
			r.note("adopt "+rec.ID, nil)
			return nil
		}
		if i < adoptTries-1 {
			r.d.Sleep(readGap)
		}
	}
	r.note("adopt "+rec.ID, err)
	// a VM the core cannot take back ends now, by why its VMM ended if it did
	switch f := r.fateOf(rec, now); {
	case f.unread != nil:
		return f.unread
	case f.alive:
		return r.end(rec, records.EndVMMCrash, now)
	default:
		return r.end(rec, f.reason, f.at)
	}
}

// later holds admission for a VM whose process did not read, each sweep reading it again
func (r *recov) later(rec records.Record) {
	id, first := rec.ID, true
	r.hold("vm "+id, func() error {
		// a wait the sweep cut short names no VM, so VMs held alike share one cordon reason
		if err := r.decide(id, &first); !errors.Is(err, errBudget) {
			return err
		}
		return errBudget
	})
}

// decide reads a held VM again, ending, adopting or holding it, its first call the start's own
func (r *recov) decide(id string, first *bool) error {
	// a sweep's check reports to no one, so the report Run answered stays as it was
	l := r
	if *first {
		*first = false
	} else {
		l = r.fresh()
	}
	got, ok, err := l.d.Records.Get(id)
	switch {
	case err != nil:
		return fmt.Errorf("VM %s unread: %w", id, err)
	case !ok || got.State != records.StateRunning && got.State != records.StateDegraded:
		return nil
	}
	now := l.d.Now()
	f := l.fateOf(got, now)
	if errors.Is(f.unread, errBudget) {
		// a status the shared wait cut short may still name an end before the expiry
		return f.unread
	}
	switch ended, err := l.overdue(got, f, now); {
	case ended:
		return err
	case f.unread != nil:
		return f.unread
	case f.alive:
		return l.take(got, now)
	}
	return l.end(got, f.reason, f.at)
}

// held is what the records that still hold parts name, every part of the host besides orphaned
type held struct {
	units, jails map[string]bool
	slots        map[int]bool
	thins        map[uint32]bool
}

// holders reads which parts records hold, a live VM all of its own, a tombstone its slot alone
func holders(all []records.Record) held {
	h := held{units: map[string]bool{}, jails: map[string]bool{}, slots: map[int]bool{},
		thins: map[uint32]bool{}}
	for _, rec := range all {
		live := rec.State == records.StateRunning || rec.State == records.StateDegraded
		unfreed := !rec.SlotAt.IsZero() && rec.SlotFreedAt.IsZero()
		switch {
		case live, rec.State == records.StateGone && unfreed:
		default:
			continue
		}
		if live && rec.ThinID != 0 {
			h.thins[rec.ThinID] = true
		}
		if rec.Cgroup != "" {
			h.units[path.Base(rec.Cgroup)] = true
		}
		if rec.Jail != "" {
			h.jails[filepath.Base(filepath.Dir(rec.Jail))] = true
		}
		if unfreed {
			h.slots[rec.Slot] = true
		}
	}
	return h
}

// orphans runs step 7 once the records read, answering false when a sweep's check runs it
func (r *recov) orphans() bool {
	ran, first := false, true
	r.hold("orphans", func() error {
		l, atStart := r, first
		first = false
		if !atStart {
			l = r.fresh()
		}
		all, err := l.d.Records.All()
		if err != nil {
			// a part no record is known to hold is never guessed at, so the step waits for a read
			return fmt.Errorf("orphans unread: %w", err)
		}
		l.orphanParts(all)
		if !atStart {
			// recovery ends with the step it could not run as the core started, the pool after it
			l.d.Core.EndRecovery()
		}
		ran = atStart
		return nil
	})
	return ran
}

// orphanParts kills and removes every part no record holds, as E2B does at every start (step 7)
func (r *recov) orphanParts(all []records.Record) {
	h := holders(all)
	found := func(kind string, names []string, err error) []string {
		r.note("orphan "+kind, err)
		return names
	}
	// scopes first, whose cgroup.kill ends each VMM and waiter left in them
	units, err := r.d.Parts.Scopes()
	for _, u := range found("scopes", units, err) {
		if h.units[u] {
			continue
		}
		r.removed("scope "+u, r.d.Cgroups.Remove(cgroup.Scope{Unit: u, Slice: cgroup.VMSlice}))
	}
	jails, err := r.d.Parts.Jails()
	fc := r.d.Cfg.Firecracker
	for _, name := range found("jails", jails, err) {
		if h.jails[name] {
			continue
		}
		if !jailRE.MatchString(name) {
			r.note("orphan jail "+name, errors.New("no jail is named so, it stays"))
			continue
		}
		spec := jail.Spec{ID: name, ChrootBase: filepath.Join(fc.JailDir, name),
			ExecFile: filepath.Join(fc.Dir, "firecracker")}
		r.removed("jail "+name, r.d.Jails.Remove(spec, nil))
	}
	nss, err := r.d.Parts.Netns()
	for _, ns := range found("netns", nss, err) {
		m := netnsRE.FindStringSubmatch(ns)
		if m == nil {
			continue
		}
		n, _ := strconv.Atoi(m[1])
		if h.slots[n] {
			continue
		}
		// the core keeps the number from every slot until a sweep removed the netns
		if r.d.Core.ReclaimNetns(n) == nil {
			r.rep.Orphans++
		}
	}
	r.orphanVolumes(h)
	strays, err := r.d.Records.RemoveStrayFiles()
	r.note("orphan waiter files", err)
	r.rep.Orphans += len(strays)
}

// orphanLeftovers removes what an earlier core left that no record names, its helpers and files
func (r *recov) orphanLeftovers() {
	found := func(kind string, names []string, err error) []string {
		r.note("orphan "+kind, err)
		return names
	}
	groups, err := r.d.Parts.Helpers()
	for _, g := range found("helpers", groups, err) {
		r.removed("helper "+filepath.Base(g), r.d.Cgroups.RemoveGroup(g))
	}
	slotsLeft, err := r.d.Records.RemoveSlotFiles()
	r.note("orphan slot files", err)
	r.rep.Orphans += len(slotsLeft)
	r.removeFiles("gate", r.d.Cfg.Relay.CertDir, gateTemp)
	r.removeCopies()
}

// removed counts a part removed, or keeps why it stays as a problem line
func (r *recov) removed(what string, err error) {
	if err != nil {
		r.note("orphan "+what, err)
		return
	}
	r.rep.Orphans++
}

// orphanVolumes deletes each volume no live record or template names, a pending delete too (R31)
func (r *recov) orphanVolumes(h held) {
	tpls, err := r.d.Templates.Volumes()
	if err != nil {
		// a template's disk no list names is never taken for an orphan
		r.note("orphan volumes", err)
		return
	}
	r.note("orphan volumes", nil)
	for _, v := range r.d.Pool.Volumes() {
		if h.thins[v.ID] || slices.Contains(tpls, v.ID) {
			continue
		}
		// the core retries a delete a killed VMM's device still holds, with its own line
		if r.d.Core.DeleteVolume(v.ID) == nil {
			r.rep.Orphans++
		}
	}
}

// removeFiles removes the regular files of dir whose names start with prefix
func (r *recov) removeFiles(kind, dir, prefix string) {
	es, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		r.note("orphan "+kind, err)
		return
	}
	for _, e := range es {
		if !e.Type().IsRegular() || !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		err := os.Remove(filepath.Join(dir, e.Name()))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		r.removed(kind+" "+e.Name(), err)
	}
}

// removeCopies removes way C's copies a crash left named in each template folder (Task 12)
func (r *recov) removeCopies() {
	root := r.d.Cfg.Firecracker.TemplatesDir
	versions, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		r.note("orphan copies", err)
		return
	}
	for _, v := range versions {
		if !v.IsDir() {
			continue
		}
		sizes, err := os.ReadDir(filepath.Join(root, v.Name()))
		if err != nil {
			r.note("orphan copies "+v.Name(), err)
			continue
		}
		for _, s := range sizes {
			if !s.IsDir() {
				continue
			}
			dir := filepath.Join(root, v.Name(), s.Name())
			before := copies(dir)
			r.note("orphan copies "+v.Name()+"/"+s.Name(), memory.Sweep(dir))
			r.rep.Orphans += max(before-copies(dir), 0)
		}
	}
}

// copies counts way C's copies in a template folder
func copies(dir string) int {
	es, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range es {
		if e.Type().IsRegular() && strings.HasPrefix(e.Name(), memory.CopyPrefix) {
			n++
		}
	}
	return n
}
