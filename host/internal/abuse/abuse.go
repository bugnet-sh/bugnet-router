// Package abuse watches each slot's counters for scans, floods, mining and forged sources
// and names the VM that held a source port at a time (spec 3.13, 3.7)
package abuse

import (
	"encoding/json"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Sample is one reading of a slot, its counters running totals since the slot's table was built
type Sample struct {
	At time.Time
	C  netslot.Counters
	// AtPacketCap and AtByteCap say outbound traffic sat at that cap since the last sample
	AtPacketCap, AtByteCap bool
	// Top is the slot's busiest 5-minute destinations, C.Top when left empty (S19)
	Top []netip.Addr
	// CPU is the VM cgroup's CPU time so far, kept in the evidence and never a reason to fire
	CPU time.Duration
}

// Detector keeps each slot's counter deltas over the longest window, safe for concurrent use
type Detector struct {
	t hostcfg.Detector
	// slack is how far before a window's start a step may begin and still count, half a tick
	slack time.Duration
	// keep is the age past which a step can count in no window and is dropped
	keep  time.Duration
	mu    sync.Mutex
	slots map[int]*watch
}

// watch is what the detector holds for one slot since its first sample, Forget or rebuild
type watch struct {
	since time.Time
	prev  Sample
	steps []step
	// run is how long outbound traffic has sat at a cap toward few addresses, unbroken
	run   time.Duration
	fired *fire
}

// step is the counter deltas over one interval between two samples
type step struct {
	from                              time.Time
	unanswered, drops, mining, forged int64
}

// fire is a slot's first fired reading, answered again until Forget
type fire struct {
	reason   string
	evidence json.RawMessage
}

// New returns a detector on thresholds t, each rule firing once its count passes the value
func New(t hostcfg.Detector) *Detector {
	slack := t.Tick / 2
	longest := max(t.ScanUnansweredWindow, t.ScanDropsWindow, t.MiningWindow, t.SpoofWindow)
	return &Detector{t: t, slack: slack, keep: longest + slack, slots: map[int]*watch{}}
}

// Observe adds slot's sample and reports the first rule it passes, with the evidence to record
func (d *Detector) Observe(
	slot int, s Sample,
) (reason string, evidence json.RawMessage, fired bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	w := d.slots[slot]
	switch {
	case w == nil:
		// the first sample after New or Forget is the baseline the next one's deltas start from
		w = &watch{since: s.At}
		d.slots[slot] = w
	case wentBack(w.prev.C, s.C):
		// counters only go back when the slot was built again for a new VM, so nothing carries over
		w = &watch{since: s.At}
		d.slots[slot] = w
	case w.fired != nil:
		// a fired slot answers its first fire until Forget, so a retried destroy writes the same
		return w.fired.reason, slices.Clone(w.fired.evidence), true
	case !s.At.After(w.prev.At):
		// a clock that went back leaves no interval to place the deltas in
		w.steps, w.run = nil, 0
	default:
		d.add(w, s)
	}
	w.prev = s
	cut := s.At.Add(-d.keep)
	i := 0
	for i < len(w.steps) && w.steps[i].from.Before(cut) {
		i++
	}
	w.steps = slices.Delete(w.steps, 0, i)
	rules := d.rules(w, s)
	for _, r := range rules {
		if r.Fired {
			ev, err := json.Marshal(d.evidence(w, s, r.Reason, rules))
			if err != nil {
				// only a time past year 9999 fails, and the fire stands without its evidence
				ev = nil
			}
			w.fired = &fire{reason: r.Reason, evidence: ev}
			return r.Reason, slices.Clone(ev), true
		}
	}
	return "", nil, false
}

// Forget drops a slot's windows and any fire, so its next sample is a new baseline
func (d *Detector) Forget(slot int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.slots, slot)
}

// add records the deltas since the previous sample and extends or breaks the cap run
func (d *Detector) add(w *watch, s Sample) {
	p, c := w.prev.C, s.C
	w.steps = append(w.steps, step{
		from:       w.prev.At,
		unanswered: int64(c.SynOut-p.SynOut) - int64(c.SynAckIn-p.SynAckIn),
		drops:      int64(c.Deny - p.Deny + c.Mail - p.Mail),
		mining:     int64(c.Mining - p.Mining),
		forged:     int64(c.Forged - p.Forged),
	})
	dt := s.At.Sub(w.prev.At)
	// a reading more than one tick late is a gap, since the cap is unknown in between
	if (s.AtPacketCap || s.AtByteCap) && c.Distinct5m < d.t.FloodAddresses && dt <= 2*d.t.Tick {
		w.run += dt
	} else {
		w.run = 0
	}
}

// wentBack is true when any counter of c is below the same counter of p
func wentBack(p, c netslot.Counters) bool {
	return c.Forged < p.Forged || c.Mail < p.Mail || c.Deny < p.Deny || c.Mining < p.Mining ||
		c.SynOut < p.SynOut || c.SynAckIn < p.SynAckIn || c.PktsOut < p.PktsOut ||
		c.BytesOut < p.BytesOut || c.PktsIn < p.PktsIn || c.BytesIn < p.BytesIn ||
		c.NewConns < p.NewConns || c.NonIP < p.NonIP || c.Limited < p.Limited ||
		c.Invalid < p.Invalid || c.Refused < p.Refused
}

// rule is one detector's reading at a sample, the evidence lists all six in spec 3.13's order
type rule struct {
	Rule   string `json:"rule"`
	Reason string `json:"reason"`
	// Count passes Limit to fire, except the cap rule's seconds, which fire on reaching it
	Count int64     `json:"count"`
	Limit int64     `json:"limit"`
	Since time.Time `json:"since"`
	Fired bool      `json:"fired"`
}

// rules reads every detector at sample s
func (d *Detector) rules(w *watch, s Sample) []rule {
	t := d.t
	// a window counts steps starting up to half a tick before it, so a late tick keeps its oldest
	sum := func(window time.Duration, of func(step) int64) rule {
		r := rule{Since: s.At.Add(-window)}
		edge := r.Since.Add(-d.slack)
		for _, st := range w.steps {
			if st.from.Before(edge) {
				continue
			}
			r.Count += of(st)
			// a step counted from before the window moves Since back, at most slack early
			if st.from.Before(r.Since) {
				r.Since = st.from
			}
		}
		if r.Since.Before(w.since) {
			r.Since = w.since
		}
		return r
	}
	over := func(r rule, name, reason string, limit int) rule {
		r.Rule, r.Reason, r.Limit, r.Fired = name, reason, int64(limit), r.Count > int64(limit)
		return r
	}
	// Distinct5m counts the slot's seen set, whose 5-minute timeout scan_distinct_window names
	distinct := rule{Count: int64(s.C.Distinct5m), Since: s.At.Add(-t.ScanDistinctWindow)}
	floodFor := int64(t.FloodFor / time.Second)
	return []rule{
		over(distinct, "distinct", records.EndAbuseScan, t.ScanDistinct),
		over(sum(t.ScanUnansweredWindow, func(st step) int64 { return st.unanswered }),
			"unanswered", records.EndAbuseScan, t.ScanUnanswered),
		over(sum(t.ScanDropsWindow, func(st step) int64 { return st.drops }),
			"drops", records.EndAbuseScan, t.ScanDrops),
		{Rule: "cap", Reason: records.EndAbuseFlood, Count: int64(w.run / time.Second),
			Limit: floodFor, Since: s.At.Add(-w.run), Fired: w.run >= t.FloodFor},
		over(sum(t.MiningWindow, func(st step) int64 { return st.mining }),
			"mining", records.EndAbuseMining, t.MiningDrops),
		over(sum(t.SpoofWindow, func(st step) int64 { return st.forged }),
			"forged", records.EndAbuseSpoof, t.SpoofDrops),
	}
}

// counters is a reading's counter values as the evidence names them
type counters struct {
	Forged     uint64 `json:"forged"`
	Mail       uint64 `json:"mail"`
	Deny       uint64 `json:"deny"`
	Mining     uint64 `json:"mining"`
	SynOut     uint64 `json:"syn_out"`
	SynAckIn   uint64 `json:"syn_ack_in"`
	PktsOut    uint64 `json:"pkts_out"`
	BytesOut   uint64 `json:"bytes_out"`
	PktsIn     uint64 `json:"pkts_in"`
	BytesIn    uint64 `json:"bytes_in"`
	NewConns   int    `json:"new_conns"`
	Distinct5m int    `json:"distinct_5m"`
	NonIP      uint64 `json:"non_ip"`
	Limited    uint64 `json:"limited"`
	Invalid    uint64 `json:"invalid"`
	Refused    uint64 `json:"refused"`
}

// evidenceBody is what a fired slot's record keeps for an operator answering a complaint
type evidenceBody struct {
	Reason       string       `json:"reason"`
	At           time.Time    `json:"at"`
	WatchedSince time.Time    `json:"watched_since"`
	Rules        []rule       `json:"rules"`
	Counters     counters     `json:"counters"`
	Top          []netip.Addr `json:"top"`
	AtPacketCap  bool         `json:"at_packet_cap"`
	AtByteCap    bool         `json:"at_byte_cap"`
	CPUMs        int64        `json:"cpu_ms"`
}

// evidence builds the record's evidence for a fire at sample s, its times in UTC
func (d *Detector) evidence(w *watch, s Sample, reason string, rules []rule) evidenceBody {
	top := s.Top
	if len(top) == 0 {
		top = s.C.Top
	}
	top = slices.Clone(top[:min(len(top), netslot.MaxTop)])
	if top == nil {
		top = []netip.Addr{}
	}
	out := slices.Clone(rules)
	for i := range out {
		out[i].Since = out[i].Since.UTC()
	}
	c := s.C
	return evidenceBody{
		Reason: reason, At: s.At.UTC(), WatchedSince: w.since.UTC(), Rules: out,
		Counters: counters{c.Forged, c.Mail, c.Deny, c.Mining, c.SynOut, c.SynAckIn, c.PktsOut,
			c.BytesOut, c.PktsIn, c.BytesIn, c.NewConns, c.Distinct5m, c.NonIP, c.Limited,
			c.Invalid, c.Refused},
		Top: top, AtPacketCap: s.AtPacketCap, AtByteCap: s.AtByteCap, CPUMs: s.CPU.Milliseconds(),
	}
}

// Assignment is one VM's hold on a slot, from when it got the slot until it gave it back
type Assignment struct {
	Slot int
	VMID string
	// To is zero while the VM still holds the slot
	From, To time.Time
}

// Whois names the one VM whose slot held port at that time, under the max_vms then in force
func Whois(port int, at time.Time, maxVMs int, history []Assignment) (string, bool) {
	n, ok := netslot.SlotOfPort(port, maxVMs)
	if !ok {
		return "", false
	}
	vm := ""
	for _, a := range history {
		if a.Slot != n || at.Before(a.From) || (!a.To.IsZero() && !at.Before(a.To)) {
			continue
		}
		if vm != "" && vm != a.VMID {
			// two VMs holding one slot at once is a history that contradicts itself
			return "", false
		}
		vm = a.VMID
	}
	return vm, vm != ""
}
