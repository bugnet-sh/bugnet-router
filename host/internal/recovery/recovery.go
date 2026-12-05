// Package recovery brings the host back at core start, before the slot pool and admission (3.11)
// It decides each record's end or adoption, the core's own paths act on it (S26, R38)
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
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// Core is what recovery asks of the core it runs before, *core.Core in production (S26)
type Core interface {
	// Adopt takes on a VM whose process runs, arming its lifetime, its exit watch and its pings
	Adopt(r records.Record) error
	// EndRecord ends a record the core does not hold through the core's destroy path
	EndRecord(r records.Record, reason string, at time.Time) error
	// HoldWhile keeps admission closed while check fails, each sweep checking again
	HoldWhile(what string, check func() error) error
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
	// Volumes names the thin volumes the templates' disks are, which never are orphans
	Volumes() []uint32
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
	// BootID is this boot's id, as the core reads it
	BootID string
	Now    func() time.Time
}

// Report is what recovery did, the end reason of each record it ended by id
type Report struct {
	Ended                      map[string]string
	Adopted, Degraded, Orphans int
	Cordoned                   bool
	Reason                     string
}

// The jail tmpfs of spec 3.1, as check-host.sh checks it, and the slot netns names (Task 13)
var (
	jailWant = []string{"nosuid", "mode=711", "size=12582912k"}
	jailDeny = []string{"nodev", "noexec"}
	netnsRE  = regexp.MustCompile(`^bn(0|[1-9][0-9]{0,4})$`)
	jailRE   = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
)

// The prefixes of the files a crash leaves, the relay's certificate and way C's copies
const gateTemp = ".gate-"

// Pings while adopting, as many at once as helpers the host starts lightly, each bounded
const (
	pingsAtOnce = 32
	pingWait    = 5 * time.Second
)

// deleteTries and deleteGap retry a volume whose device a killed VMM still held
const (
	deleteTries = 50
	deleteGap   = 100 * time.Millisecond
)

// recov is one recovery's state, the report it fills and the heartbeat it read
type recov struct {
	d       Deps
	rep     Report
	reasons []string
	// beat is the earlier core's last heartbeat, when VMs that died unseen ended
	beat    time.Time
	beatErr error
}

// Run recovers the host as spec 3.11 says, an error leaving the core cordoned
func Run(ctx context.Context, d Deps) (Report, error) {
	if err := d.check(); err != nil {
		return Report{}, err
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	r := &recov{d: d, rep: Report{Ended: map[string]string{}}}
	// 1, the host table and the jail tmpfs, each a hold until it reads right
	r.hold("host table", r.checkHostTable)
	r.hold("jail tmpfs", r.checkJailMount)
	all, err := d.Records.All()
	if err != nil {
		return r.rep, fmt.Errorf("recovery: records: %w", err)
	}
	r.beat, r.beatErr = d.Heartbeat.Last()
	// 2 to 6, each record ended or adopted by the core's own paths
	r.records(ctx, all)
	// 7, what no record names
	r.orphans()
	// 8, the bases and templates read back, then the clock, before admission opens
	r.hold("origins", r.attachOrigins)
	r.hold("templates", r.reload)
	r.hold("chrony", r.checkClock)
	r.rep.Reason = strings.Join(r.reasons, "; ")
	d.Core.EndRecovery()
	return r.rep, nil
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
	case d.BootID == "":
		return errors.New("recovery: no boot id, so no record can be told from a reboot's")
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
}

// scopeOf is the scope a record names, false when its cgroup is no VM scope's
func scopeOf(rec records.Record) (cgroup.Scope, bool) {
	s := cgroup.Scope{Unit: path.Base(rec.Cgroup), Slice: cgroup.VMSlice}
	return s, rec.Cgroup != "" && s.Rel() == rec.Cgroup
}

// fateOf reads a VM's process, its waiter's status and its memory.events (spec 3.11 steps 4, 5)
func (r *recov) fateOf(rec records.Record, now time.Time) fate {
	scope, scoped := scopeOf(rec)
	up := false
	if scoped {
		up, _ = r.d.Cgroups.Populated(scope)
	}
	if rec.PID > 0 {
		if st, err := r.d.Waiters.StartTime(rec.PID); err == nil && st == rec.PIDStartTime {
			if up {
				return fate{alive: true}
			}
			// a VMM no scope holds is one no cgroup.kill ends, so admission waits for its end
			pid, start := rec.PID, rec.PIDStartTime
			r.hold("stray "+rec.ID, func() error {
				if st, err := r.d.Waiters.StartTime(pid); err == nil && st == start {
					return fmt.Errorf("VMM %d of %s runs outside its scope", pid, rec.ID)
				}
				return nil
			})
			return fate{reason: records.EndVMMCrash, at: now}
		}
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
	st, ok, err := r.d.Waiters.Status(r.d.Records.ExitPath(rec.ID))
	if err == nil && ok {
		return fate{reason: why(&st), at: st.At}
	}
	if up {
		// the waiter holds its scope and wrote no status, its VMM gone (R31)
		return fate{reason: why(nil), at: now}
	}
	// process and waiter gone with no status, which no guest can cause
	return fate{reason: records.EndDaemonLost, at: r.beatFor(rec)}
}

// end ends a record through the core, counting it once its tombstone is on disk
func (r *recov) end(rec records.Record, reason string, at time.Time) {
	r.finish(rec, reason, at)
	if got, ok, err := r.d.Records.Get(rec.ID); err == nil && ok &&
		got.State == records.StateGone {
		r.rep.Ended[rec.ID] = got.EndReason
	}
}

// finish hands a record to the core's destroy path, a refusal a line since nothing retries it
func (r *recov) finish(rec records.Record, reason string, at time.Time) {
	// a failure after the core took the VM is the core's to retry, with its own line
	if err := r.d.Core.EndRecord(rec, reason, at); errors.Is(err, core.ErrNotTaken) {
		r.note(rec.ID+" end", err)
	}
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
		case rec.HostBootID != r.d.BootID:
			// 2, a VM of an earlier boot died with the host
			r.end(rec, records.EndHostReboot, r.beatFor(rec))
		default:
			f := r.fateOf(rec, now)
			// 3, no lifetime timer ran while the core was down, so overdue VMs end first
			if !now.Before(rec.ExpiresAt) && (f.alive || !f.at.Before(rec.ExpiresAt)) {
				at := f.at
				if f.alive {
					at = now
				}
				r.end(rec, records.EndLifetime, at)
				continue
			}
			live = append(live, found{rec, f})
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
		if !l.fate.alive {
			r.end(l.rec, l.fate.reason, l.fate.at)
		}
	}
	// 6, creates the core never finished
	for _, rec := range creating {
		r.end(rec, records.EndCreateFailed, time.Time{})
	}
	// tombstones whose slot an earlier core never freed, finished keeping their end
	for _, rec := range unfreed {
		r.finish(rec, rec.EndReason, rec.EndedAt)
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

// adopt hands a running VM to the core, running when its agent answered or it is paused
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
			r.note(rec.ID+" state", err)
			next = rec
		}
	}
	if err := r.d.Core.Adopt(next); err != nil {
		r.note(rec.ID+" adopt", err)
		// a VM the core cannot take back ends now, by why its VMM ended if it did
		if f := r.fateOf(next, now); f.alive {
			r.end(next, records.EndVMMCrash, now)
		} else {
			r.end(next, f.reason, f.at)
		}
		return
	}
	r.rep.Adopted++
	if next.State == records.StateDegraded {
		r.rep.Degraded++
	}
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

// orphans kills and removes every part no record holds, as E2B does at every start (step 7)
func (r *recov) orphans() {
	all, err := r.d.Records.All()
	if err != nil {
		// a part no record is known to hold is never guessed at
		r.note("orphans", err)
		return
	}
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
		r.removed("netns "+ns, r.d.Slots.Teardown(netslot.New(n, r.d.Cfg.Admission.MaxVMs)))
	}
	tpls := r.d.Templates.Volumes()
	for _, v := range r.d.Pool.Volumes() {
		// a pending delete goes again too (R31)
		if h.thins[v.ID] || slices.Contains(tpls, v.ID) {
			continue
		}
		r.removed(fmt.Sprintf("volume %d", v.ID), r.deleteVolume(v.ID))
	}
	groups, err := r.d.Parts.Helpers()
	for _, g := range found("helpers", groups, err) {
		r.removed("helper "+filepath.Base(g), r.d.Cgroups.RemoveGroup(g))
	}
	slotsLeft, err := r.d.Records.RemoveSlotFiles()
	r.note("orphan slot files", err)
	r.rep.Orphans += len(slotsLeft)
	strays, err := r.d.Records.RemoveStrayFiles()
	r.note("orphan waiter files", err)
	r.rep.Orphans += len(strays)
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

// deleteVolume deletes a volume, retrying while a VMM just killed still holds its device (R28)
func (r *recov) deleteVolume(id uint32) error {
	var err error
	for range deleteTries {
		if err = r.d.Pool.Delete(id); !errors.Is(err, disk.ErrBusy) {
			return err
		}
		time.Sleep(deleteGap)
	}
	return err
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
			n := 0
			if es, err := os.ReadDir(dir); err == nil {
				for _, e := range es {
					if e.Type().IsRegular() && strings.HasPrefix(e.Name(), memory.CopyPrefix) {
						n++
					}
				}
			}
			if err := memory.Sweep(dir); err != nil {
				r.note("orphan copies "+v.Name()+"/"+s.Name(), err)
				continue
			}
			r.rep.Orphans += n
		}
	}
}
