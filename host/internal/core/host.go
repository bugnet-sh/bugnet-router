package core

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// Host answers the clock, capacity, drain_by, problems and sizes for imageVersion (R16)
func (c *Core) Host(cl Caller, imageVersion string) *hostv1.HostResponse {
	now := c.now()
	// the window's cordon follows the pending read window run would take now
	pending := c.pending()
	c.mu.Lock()
	defer c.mu.Unlock()
	if cl.Production() && imageVersion != "" {
		c.lastVersion = imageVersion
	}
	r, err := c.readLocked(now)
	// a window that came reads cordoned at once, before the sweep or the timer cordons (R39)
	c.windowDueLocked(now, pending)
	cordoned, why := c.cordonedLocked()
	// the router compares now with its own clock, so a skewed server reads unavailable
	out := &hostv1.HostResponse{
		Now: timestamppb.New(now), MaxVms: uint32(c.cfg.Admission.MaxVMs),
		Cordoned: cordoned, CordonReason: why,
		BudgetMib: admit.Budget(r.TotalMiB, c.cfg.Admission.HostFloorMiB, r.TemplatesMiB),
		UsedMib:   r.UsedMiB + r.InFlightMiB, MemAvailableMib: r.MemAvailableMiB,
		CpuSomeAvg10: r.CPUSomeAvg10, Problems: slices.Clone(c.problems),
		BootId: c.bootID, Version: c.d.Version,
	}
	for _, v := range c.vms {
		if !v.ending {
			out.Active++
		}
	}
	if drain := c.drainByLocked(now); !drain.IsZero() {
		out.DrainBy = timestamppb.New(drain)
	}
	for _, s := range c.cfg.Sizes {
		ready := imageVersion != "" && c.d.Templates.Ready(imageVersion, s.Name)
		charge := admit.Charge(c.cfg.Admission, c.d.Templates.NonZeroMiB(imageVersion, s.Name))
		admits := ready && !cordoned && err == nil && c.d.Gate.Admit(r, charge)
		out.Sizes = append(out.Sizes, &hostv1.SizeState{Name: s.Name, TemplateReady: ready,
			Admits: admits})
	}
	if err != nil {
		out.Problems = append(out.Problems, fmt.Sprintf("no reading of the host: %v", err))
	}
	return out
}

// Problems are the problem lines of spec 8.3 as of the last sweep
func (c *Core) Problems() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.problems)
}

// note keeps a failure of the core's own work as a problem line, nil clearing it
func (c *Core) note(what string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noteLocked(what, err)
}

// noteLocked is note under c.mu
func (c *Core) noteLocked(what string, err error) {
	if err == nil {
		delete(c.notes, what)
		return
	}
	c.notes[what] = err.Error()
}

// dropNotesLocked clears each note that names a VM last once nothing about it stands
func (c *Core) dropNotesLocked(recs map[string]records.Record, now time.Time) {
	for what := range c.notes {
		i := strings.LastIndexByte(what, ' ')
		if i < 0 || !records.ValidID(what[i+1:]) {
			continue
		}
		id, keep := what[i+1:], false
		r, known := recs[id]
		live := r.State == records.StateRunning || r.State == records.StateDegraded
		switch {
		case strings.HasPrefix(what, "adopt "):
			// a record left to recovery stays a line until recovery ended it
			keep = recs == nil || live
		case strings.HasPrefix(what, "recovery state ") && recs != nil && known && c.vms[id] != nil:
			// a state recovery could not write stands until the disk holds the core's state
			keep = r.State != c.vms[id].rec.State
		case strings.HasPrefix(what, "recovery "):
			// recovery's line stays while its record holds a part, then an hour past its end
			keep = recs == nil || c.vms[id] != nil || c.tombs[id] != nil || known &&
				(r.State != records.StateGone || !r.SlotAt.IsZero() && r.SlotFreedAt.IsZero() ||
					now.Sub(r.EndedAt) <= recentEnds)
		case strings.HasPrefix(what, "tombstone "):
			keep = c.tombs[id] != nil || c.vms[id] != nil
		default:
			keep = c.vms[id] != nil
		}
		if !keep {
			delete(c.notes, what)
		}
	}
}

// checkDisk ends every VM disk_failed on a failed pool or a kernel I/O line, never ioerr_cnt (R25)
func (c *Core) checkDisk() {
	failed, why, h, err := c.diskState()
	c.note("disk health", err)
	c.mu.Lock()
	if err == nil && (h.OutOfData || h.OutOfMeta) {
		c.cordons[cordonDisk+" space"] = "the thin pool is full"
	} else {
		delete(c.cordons, cordonDisk+" space")
	}
	if !failed {
		c.mu.Unlock()
		return
	}
	c.cordons[cordonDisk] = "disk failed: " + why
	c.mu.Unlock()
	for _, v := range c.running() {
		_ = c.end(v, records.EndDiskFailed, nil, time.Time{})
	}
}

// diskState reads whether the disk failed and why, by the pool's status and the kernel's log
func (c *Core) diskState() (bool, string, disk.Health, error) {
	h, err := c.d.Disks.Health()
	failed, why := false, ""
	switch {
	case err == nil && h.Failed:
		failed, why = true, "the thin pool failed"
	case err == nil && h.ReadOnly:
		failed, why = true, "the thin pool is read-only"
	}
	if c.d.Facts != nil {
		if line, ok := c.d.Facts.DiskIOError(); ok {
			failed, why = true, line
		}
	}
	return failed, why, h, err
}

// checkHostTable cordons while bugnet_host is missing or changed, and clears once it reads right
func (c *Core) checkHostTable() {
	if c.d.Facts == nil {
		return
	}
	err := c.d.Facts.HostTable()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.cordons[cordonHostTable] = fmt.Sprintf("host table missing or changed: %v", err)
		return
	}
	delete(c.cordons, cordonHostTable)
}

// watchNetwork feeds the detector a reading per slot, a fire cuts, records, then ends (R28)
func (c *Core) watchNetwork(now time.Time) {
	limit := c.cfg.Network
	for _, v := range c.running() {
		counters, err := c.d.Slots.Read(v.slot.net)
		c.note("counters "+v.id, err)
		if err != nil {
			continue
		}
		cpu, err := c.d.Cgroups.CPU(v.slot.scope)
		c.note("cpu "+v.id, err)
		c.mu.Lock()
		prev, prevAt, created := v.counters, v.countAt, v.rec.CreatedAt
		v.counters, v.countAt = counters, now
		if counters.PktsIn != prev.PktsIn || counters.PktsOut != prev.PktsOut {
			v.active = now
		}
		c.mu.Unlock()
		s := abuse.Sample{At: now, C: counters, CPU: cpu}
		if dt := now.Sub(prevAt).Seconds(); !prevAt.IsZero() && dt > 0 &&
			counters.PktsOut >= prev.PktsOut && counters.BytesOut >= prev.BytesOut {
			// the caps the flood rule reads are outbound alone, a download at its cap is no flood
			s.AtPacketCap = float64(counters.PktsOut-prev.PktsOut)/dt >=
				capShare*float64(limit.VMPPS)
			s.AtByteCap = float64(counters.BytesOut-prev.BytesOut)*8/dt >=
				capShare*float64(limit.VMMbit)*1e6
		}
		if c.d.Detector == nil {
			continue
		}
		if prevAt.IsZero() && created.Before(now) {
			// a slot's table counts from zero, so a burst before the VM's first reading is seen
			c.d.Detector.Observe(v.slot.n, abuse.Sample{At: created})
		}
		reason, evidence, fired := c.d.Detector.Observe(v.slot.n, s)
		if !fired {
			continue
		}
		cutErr := c.d.Slots.Cut(v.slot.net)
		c.mu.Lock()
		c.cuts[v.id], c.cutAt[v.id] = reason, now
		v.rec.Evidence = evidence
		c.mu.Unlock()
		c.note("cut", cutErr)
		_ = c.save(v)
		_ = c.end(v, reason, evidence, time.Time{})
	}
}

// computeProblems writes the problem lines of spec 8.3, each condition one line
func (c *Core) computeProblems(now time.Time) {
	var lines []string
	add := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	h, herr := c.d.Disks.Health()
	if herr == nil && (h.DataPct > 80 || h.MetaPct > 80) {
		add("thin pool over 80%%: data %.0f%%, metadata %.0f%%", h.DataPct, h.MetaPct)
	}
	if herr == nil && (h.Failed || h.ReadOnly) {
		add("disk error: the thin pool reads failed or read-only")
	}
	f := c.d.Facts
	if f != nil {
		if line, ok := f.DiskIOError(); ok {
			add("disk error: %s", line)
		}
		if reboot, err := f.RebootRequired(); err != nil || reboot {
			add("reboot required")
		}
		if synced, err := f.ClockSynced(); err != nil || !synced {
			add("clock unsynced")
		}
		if warns, err := f.SMARTWarnings(); err != nil {
			add("SMART warning: %v", err)
		} else {
			for _, w := range warns {
				add("SMART warning: %s", w)
			}
		}
		if certs, err := f.CertExpiries(); err != nil {
			add("certificate unreadable: %v", err)
		} else {
			for _, name := range slices.Sorted(maps.Keys(certs)) {
				if end := certs[name]; end.Sub(now) < certLine {
					add("certificate %s expires %s", name, end.UTC().Format(time.RFC3339))
				}
			}
		}
		c.releaseLines(now, add)
	}
	// the template lines, the reclaim and host OOM ends of the last hour, from the records
	var ended []string
	recs := map[string]records.Record{}
	all, aerr := c.allRecords()
	for _, r := range all {
		if r.State == records.StateGone && now.Sub(r.EndedAt) <= recentEnds &&
			(r.EndReason == records.EndMemoryReclaim || r.EndReason == records.EndHostOOM) {
			ended = append(ended, fmt.Sprintf("VM %s ended %s in the last hour", r.ID,
				r.EndReason))
		}
		recs[r.ID] = r
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if aerr != nil {
		recs = nil
	}
	c.dropNotesLocked(recs, now)
	if r, err := c.readLocked(now); err == nil {
		if free := admit.Free(r, c.cfg.Admission); free < c.cfg.Admission.HostFloorMiB {
			add("memory under the floor: %d MiB free, floor %d MiB", free,
				c.cfg.Admission.HostFloorMiB)
		}
	} else {
		add("no reading of the host: %v", err)
	}
	if c.lastVersion != "" {
		for _, s := range c.cfg.Sizes {
			if !c.d.Templates.Ready(c.lastVersion, s.Name) {
				add("template missing: %s %s", c.lastVersion, s.Name)
			}
		}
	}
	// the host table's cordon names it, so it has no line of its own
	if on, why := c.cordonedLocked(); on {
		add("cordoned: %s", why)
	}
	lines = append(lines, c.escapes...)
	for _, id := range slices.Sorted(maps.Keys(c.cutAt)) {
		if now.Sub(c.cutAt[id]) > recentEnds {
			delete(c.cutAt, id)
			delete(c.cuts, id)
			continue
		}
		add("VM %s cut by the detector: %s", id, c.cuts[id])
	}
	lines = append(lines, ended...)
	if !c.heldSince.IsZero() && now.Sub(c.heldSince) > heldLine {
		add("starts held for CPU pressure since %s", c.heldSince.UTC().Format(time.RFC3339))
	}
	sources := 0
	for a, until := range c.devSources {
		if until.After(now) {
			sources++
		} else {
			delete(c.devSources, a)
		}
	}
	if sources > 0 {
		add("dev_sources entries live: %d", sources)
	}
	for _, what := range slices.Sorted(maps.Keys(c.notes)) {
		add("core %s: %s", what, c.notes[what])
	}
	c.problems = lines
}

// releaseLines raises a line for a newer Firecracker and for a release check that stopped (7.8)
func (c *Core) releaseLines(now time.Time, add func(format string, args ...any)) {
	rel, rerr := c.d.Facts.FCRelease()
	shipped, serr := c.d.Facts.FCShipped()
	// both versions are cleaned, so a padded fc-shipped equal to the release raises no line (R39)
	latest, shipped := window.CleanVersion(rel.Latest), window.CleanVersion(shipped)
	switch {
	case rerr != nil:
		add("Firecracker release check unreadable: %v", rerr)
	case now.Sub(rel.SeenAt) > releaseStale:
		add("Firecracker release check last ran %s", rel.SeenAt.UTC().Format(time.RFC3339))
	}
	if serr != nil {
		add("fc-shipped unreadable: %v", serr)
	}
	if rerr == nil && serr == nil && window.CompareVersions(latest, shipped) > 0 {
		add("Firecracker v%s is out, v%s is shipped", latest, shipped)
	}
	// a core on an older binary than the shipped one makes every VM pend each week, so it pages
	if serr == nil && window.IsVersion(c.fcVersion) &&
		window.CompareVersions(c.fcVersion, shipped) < 0 {
		add("Firecracker v%s runs, v%s is shipped", c.fcVersion, shipped)
	}
	mark, err := c.d.Facts.SecurityFC()
	if err != nil {
		add("fc-security unreadable: %v", err)
		return
	}
	if mark = window.CleanVersion(mark); mark == "" {
		return
	}
	// the security fix that holds drain_by is named, so a missed window never goes unseen
	older := 0
	for _, v := range c.liveFC() {
		if window.Pending(false, mark, []string{v}) {
			older++
		}
	}
	if older > 0 {
		add("Firecracker v%s is a security fix, VMs live on an older one: %d", mark, older)
	}
}

// Assignments turns records into slot holds for abuse.Whois, a live VM's hold left open (R28)
func Assignments(rs []records.Record) []abuse.Assignment {
	var out []abuse.Assignment
	for _, r := range rs {
		if r.SlotAt.IsZero() {
			continue
		}
		out = append(out, abuse.Assignment{Slot: r.Slot, VMID: r.ID, From: r.SlotAt,
			To: r.SlotFreedAt})
	}
	return out
}

// Whois names the VM whose slot held a source port on eno1 at a time, while its record stays
func (c *Core) Whois(port int, at time.Time) (string, bool, error) {
	all, err := c.allRecords()
	if err != nil {
		return "", false, err
	}
	id, ok := abuse.Whois(port, at, c.cfg.Admission.MaxVMs, Assignments(all))
	return id, ok, nil
}
