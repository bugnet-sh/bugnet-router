package abuse

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
)

// production is the settings file ship-host.sh installs as /etc/bugnet-host/host.toml
const production = "../../../deploy/host/host.toml"

// t0 is Monday 7 December 2026 at 16 hours UTC
var t0 = time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)

func settings(t *testing.T) hostcfg.Config {
	t.Helper()
	c, err := hostcfg.Load(production)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// result is one answer of Observe
type result struct {
	reason   string
	evidence json.RawMessage
	fired    bool
}

// feed drives one slot a tick at a time, its sample holding running totals
type feed struct {
	t    *testing.T
	d    *Detector
	slot int
	tick time.Duration
	s    Sample
}

// newFeed sends slot 7's baseline at t0 to a detector on the production thresholds
func newFeed(t *testing.T) *feed {
	t.Helper()
	cfg := settings(t).Detector
	f := &feed{t: t, d: New(cfg), slot: 7, tick: cfg.Tick, s: Sample{At: t0}}
	if r := f.send(); r.fired {
		t.Fatalf("the baseline fired %s", r.reason)
	}
	return f
}

// send observes the current sample
func (f *feed) send() result {
	reason, ev, fired := f.d.Observe(f.slot, f.s)
	return result{reason, ev, fired}
}

// step moves the clock one tick, lets change add to the sample and observes it
func (f *feed) step(change func(s *Sample)) result {
	f.s.At = f.s.At.Add(f.tick)
	if change != nil {
		change(&f.s)
	}
	return f.send()
}

// steps runs n ticks and returns the first tick that fired with its result, or 0
func (f *feed) steps(n int, change func(i int, s *Sample)) (int, result) {
	for i := 1; i <= n; i++ {
		if r := f.step(func(s *Sample) { change(i, s) }); r.fired {
			return i, r
		}
	}
	return 0, result{}
}

// spread is tick i's share of total over n ticks, the shares summing to total
func spread(total uint64, i, n int) uint64 {
	return total*uint64(i)/uint64(n) - total*uint64(i-1)/uint64(n)
}

// ruleShape is one detector's reading in the evidence
type ruleShape struct {
	Rule   string    `json:"rule"`
	Reason string    `json:"reason"`
	Count  int64     `json:"count"`
	Limit  int64     `json:"limit"`
	Since  time.Time `json:"since"`
	Fired  bool      `json:"fired"`
}

// counterShape is the evidence's counter values
type counterShape struct {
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

// shape is the evidence's JSON, decoded strictly so a renamed or added key fails
type shape struct {
	Reason       string       `json:"reason"`
	At           time.Time    `json:"at"`
	WatchedSince time.Time    `json:"watched_since"`
	Rules        []ruleShape  `json:"rules"`
	Counters     counterShape `json:"counters"`
	Top          []netip.Addr `json:"top"`
	AtPacketCap  bool         `json:"at_packet_cap"`
	AtByteCap    bool         `json:"at_byte_cap"`
	CPUMs        int64        `json:"cpu_ms"`
}

func decode(t *testing.T, ev json.RawMessage) shape {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(ev))
	dec.DisallowUnknownFields()
	var s shape
	if err := dec.Decode(&s); err != nil {
		t.Fatalf("evidence %s: %v", ev, err)
	}
	return s
}

// firedRules names the rules the evidence marks fired, in its order
func firedRules(t *testing.T, r result) []string {
	t.Helper()
	var out []string
	for _, x := range decode(t, r.evidence).Rules {
		if x.Fired {
			out = append(out, x.Rule)
		}
	}
	return out
}

// wantFire checks a fire at tick want with reason and the one fired rule
func wantFire(t *testing.T, at int, r result, want int, reason, name string) {
	t.Helper()
	if at != want || r.reason != reason {
		t.Fatalf("fired %q at tick %d, want %s at tick %d", r.reason, at, reason, want)
	}
	if got := firedRules(t, r); !slices.Equal(got, []string{name}) {
		t.Fatalf("fired rules %v, want [%s]", got, name)
	}
}

func TestScanDistinct(t *testing.T) {
	for _, tc := range []struct {
		distinct int
		fire     bool
	}{{2000, false}, {2001, true}} {
		t.Run(fmt.Sprint(tc.distinct), func(t *testing.T) {
			f := newFeed(t)
			// the destination set fills over 5 minutes of readings
			at, r := f.steps(30, func(i int, s *Sample) { s.C.Distinct5m = tc.distinct * i / 30 })
			if !tc.fire {
				if at != 0 {
					t.Fatalf("%d destinations fired %s at tick %d", tc.distinct, r.reason, at)
				}
				return
			}
			wantFire(t, at, r, 30, "abuse_scan", "distinct")
		})
	}
}

func TestDistinctWindowIsTheSetTimeout(t *testing.T) {
	// Distinct5m counts the slot's seen set, so the setting is the timeout SlotRules writes
	w := settings(t).Detector.ScanDistinctWindow
	src := netslot.SlotRules(netslot.New(0, 512), netslot.Policy{})
	found := regexp.MustCompile(`(?m)^\s*timeout (\S+)$`).FindAllStringSubmatch(src, -1)
	if len(found) != 1 {
		t.Fatalf("the slot table has %d set timeouts, want the seen set's one", len(found))
	}
	if got, err := time.ParseDuration(found[0][1]); err != nil || got != w {
		t.Fatalf("the seen set times out after %s, scan_distinct_window is %s", found[0][1], w)
	}
}

func TestScanUnanswered(t *testing.T) {
	for _, tc := range []struct {
		acked uint64
		fire  bool
	}{{99, true}, {100, false}} {
		t.Run(fmt.Sprint(300-tc.acked), func(t *testing.T) {
			f := newFeed(t)
			// 300 SYNs out in a minute, acked of them answered
			at, r := f.steps(6, func(i int, s *Sample) {
				s.C.SynOut += 50
				s.C.SynAckIn += spread(tc.acked, i, 6)
			})
			if !tc.fire {
				if at != 0 {
					t.Fatalf("growth %d fired %s at tick %d", 300-tc.acked, r.reason, at)
				}
				return
			}
			wantFire(t, at, r, 6, "abuse_scan", "unanswered")
		})
	}
	t.Run("300 over two minutes", func(t *testing.T) {
		f := newFeed(t)
		if at, r := f.steps(12, func(_ int, s *Sample) { s.C.SynOut += 25 }); at != 0 {
			t.Fatalf("150 a minute fired %s at tick %d", r.reason, at)
		}
	})
}

func TestScanDenyDrops(t *testing.T) {
	for _, tc := range []struct {
		deny, mail uint64
		fire       bool
	}{{26, 25, true}, {25, 25, false}} {
		t.Run(fmt.Sprint(tc.deny+tc.mail), func(t *testing.T) {
			f := newFeed(t)
			at, r := f.steps(60, func(i int, s *Sample) {
				s.C.Deny += spread(tc.deny, i, 60)
				s.C.Mail += spread(tc.mail, i, 60)
			})
			if !tc.fire {
				if at != 0 {
					t.Fatalf("%d drops fired %s at tick %d", tc.deny+tc.mail, r.reason, at)
				}
				return
			}
			wantFire(t, at, r, 60, "abuse_scan", "drops")
		})
	}
	t.Run("51 over 10 minutes and 10 s", func(t *testing.T) {
		f := newFeed(t)
		at, r := f.steps(61, func(i int, s *Sample) {
			switch i {
			case 1:
				s.C.Deny += 30
			case 61:
				s.C.Mail += 21
			}
		})
		if at != 0 {
			t.Fatalf("drops 10 minutes and 10 s apart fired %s at tick %d", r.reason, at)
		}
	})
}

func TestFlood(t *testing.T) {
	cfg := settings(t).Detector
	ticks := int(cfg.FloodFor / cfg.Tick)
	for _, tc := range []struct {
		name          string
		addresses     int
		packets, byts bool
		want          int
	}{
		{"3 addresses at the packet cap", 3, true, false, ticks},
		{"1 address at the byte cap", 1, false, true, ticks},
		{"4 addresses at the packet cap", 4, true, false, 0},
		{"3 addresses under the caps", 3, false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFeed(t)
			at, r := f.steps(2*ticks, func(_ int, s *Sample) {
				s.C.Distinct5m = tc.addresses
				s.AtPacketCap, s.AtByteCap = tc.packets, tc.byts
				s.C.PktsOut += 200000
			})
			if tc.want == 0 {
				if at != 0 {
					t.Fatalf("fired %s at tick %d", r.reason, at)
				}
				return
			}
			wantFire(t, at, r, tc.want, "abuse_flood", "cap")
		})
	}
	t.Run("a gap of one sample resets the run", func(t *testing.T) {
		f := newFeed(t)
		at, r := f.steps(3*ticks, func(i int, s *Sample) {
			s.C.Distinct5m = 1
			s.AtPacketCap = i != ticks
		})
		wantFire(t, at, r, 2*ticks, "abuse_flood", "cap")
	})
	t.Run("a reading 30 s late resets the run", func(t *testing.T) {
		f := newFeed(t)
		capped := func(_ int, s *Sample) { s.C.Distinct5m, s.AtPacketCap = 1, true }
		if at, r := f.steps(ticks-1, capped); at != 0 {
			t.Fatalf("fired %s at tick %d", r.reason, at)
		}
		f.s.At = f.s.At.Add(2 * f.tick)
		if r := f.step(func(s *Sample) { capped(0, s) }); r.fired {
			t.Fatalf("a late reading fired %s", r.reason)
		}
		at, r := f.steps(ticks, capped)
		wantFire(t, at, r, ticks, "abuse_flood", "cap")
	})
}

func TestMining(t *testing.T) {
	for _, tc := range []struct {
		drops uint64
		fire  bool
	}{{21, true}, {20, false}} {
		t.Run(fmt.Sprint(tc.drops), func(t *testing.T) {
			f := newFeed(t)
			at, r := f.steps(60, func(i int, s *Sample) { s.C.Mining += spread(tc.drops, i, 60) })
			if !tc.fire {
				if at != 0 {
					t.Fatalf("%d pool drops fired %s at tick %d", tc.drops, r.reason, at)
				}
				return
			}
			wantFire(t, at, r, 60, "abuse_mining", "mining")
		})
	}
}

func TestSpoof(t *testing.T) {
	for _, tc := range []struct {
		forged uint64
		fire   bool
	}{{11, true}, {10, false}} {
		t.Run(fmt.Sprint(tc.forged), func(t *testing.T) {
			f := newFeed(t)
			at, r := f.steps(6, func(i int, s *Sample) { s.C.Forged += spread(tc.forged, i, 6) })
			if !tc.fire {
				if at != 0 {
					t.Fatalf("%d forged drops fired %s at tick %d", tc.forged, r.reason, at)
				}
				return
			}
			wantFire(t, at, r, 6, "abuse_spoof", "forged")
		})
	}
	t.Run("11 over 70 s", func(t *testing.T) {
		f := newFeed(t)
		at, r := f.steps(7, func(i int, s *Sample) {
			switch i {
			case 1:
				s.C.Forged += 6
			case 7:
				s.C.Forged += 5
			}
		})
		if at != 0 {
			t.Fatalf("forged drops 70 s apart fired %s at tick %d", r.reason, at)
		}
	})
}

func TestCPUNeverFires(t *testing.T) {
	f := newFeed(t)
	const vcpus = 4
	hour := int(time.Hour / f.tick)
	// every vCPU busy for an hour, with the traffic of a build pulling packages
	at, r := f.steps(hour, func(_ int, s *Sample) {
		s.CPU += vcpus * f.tick
		s.C.PktsOut += 300
		s.C.BytesOut += 40000
		s.C.PktsIn += 900
		s.C.BytesIn += 1200000
		s.C.NewConns++
		s.C.SynOut++
		s.C.SynAckIn++
		s.C.Distinct5m = 6
	})
	if at != 0 {
		t.Fatalf("an hour of CPU fired %s at tick %d", r.reason, at)
	}
	r = f.step(func(s *Sample) {
		s.CPU += vcpus * f.tick
		s.C.Forged += 11
	})
	if !r.fired || r.reason != "abuse_spoof" {
		t.Fatalf("fired %v %q, want abuse_spoof", r.fired, r.reason)
	}
	want := (vcpus*time.Hour + vcpus*f.tick).Milliseconds()
	if got := decode(t, r.evidence).CPUMs; got != want {
		t.Fatalf("evidence cpu_ms %d, want %d", got, want)
	}
}

func TestEvidenceShape(t *testing.T) {
	cTop := []netip.Addr{netip.MustParseAddr("192.0.2.7"), netip.MustParseAddr("192.0.2.9")}
	read := netslot.Counters{
		Forged: 11, Mail: 1, Deny: 2, Mining: 3, SynOut: 40, SynAckIn: 30, PktsOut: 500,
		BytesOut: 60000, PktsIn: 400, BytesIn: 50000, NewConns: 320, Distinct5m: 2001, NonIP: 4,
		Limited: 5, Invalid: 6, Refused: 7, Top: cTop,
	}
	fireOnce := func(t *testing.T, top []netip.Addr) shape {
		t.Helper()
		f := newFeed(t)
		if r := f.step(nil); r.fired {
			t.Fatalf("an empty reading fired %s", r.reason)
		}
		r := f.step(func(s *Sample) {
			s.C, s.Top, s.AtPacketCap, s.CPU = read, top, true, 1500*time.Millisecond
		})
		if !r.fired || r.reason != "abuse_scan" {
			t.Fatalf("fired %v %q, want abuse_scan", r.fired, r.reason)
		}
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(r.evidence, &keys); err != nil {
			t.Fatal(err)
		}
		want := []string{"at", "at_byte_cap", "at_packet_cap", "counters", "cpu_ms", "reason",
			"rules", "top", "watched_since"}
		if got := slices.Sorted(maps.Keys(keys)); !slices.Equal(got, want) {
			t.Fatalf("evidence keys %v, want %v", got, want)
		}
		return decode(t, r.evidence)
	}

	t.Run("values", func(t *testing.T) {
		ev := fireOnce(t, nil)
		at := t0.Add(20 * time.Second)
		if ev.Reason != "abuse_scan" || !ev.At.Equal(at) || !ev.WatchedSince.Equal(t0) {
			t.Fatalf("reason %s at %s watched since %s", ev.Reason, ev.At, ev.WatchedSince)
		}
		if ev.At.Location() != time.UTC {
			t.Fatalf("at %s is not in UTC", ev.At)
		}
		want := []ruleShape{
			{"distinct", "abuse_scan", 2001, 2000, at.Add(-5 * time.Minute), true},
			{"unanswered", "abuse_scan", 10, 200, t0, false},
			{"drops", "abuse_scan", 3, 50, t0, false},
			{"cap", "abuse_flood", 0, 1800, at, false},
			{"mining", "abuse_mining", 3, 20, t0, false},
			{"forged", "abuse_spoof", 11, 10, t0, true},
		}
		if len(ev.Rules) != len(want) {
			t.Fatalf("rules %+v\nwant %+v", ev.Rules, want)
		}
		for i, w := range want {
			g := ev.Rules[i]
			if g.Rule != w.Rule || g.Reason != w.Reason || g.Count != w.Count ||
				g.Limit != w.Limit || !g.Since.Equal(w.Since) || g.Fired != w.Fired {
				t.Errorf("rule %d\n got %+v\nwant %+v", i, g, w)
			}
		}
		c := read
		wantC := counterShape{c.Forged, c.Mail, c.Deny, c.Mining, c.SynOut, c.SynAckIn,
			c.PktsOut, c.BytesOut, c.PktsIn, c.BytesIn, c.NewConns, c.Distinct5m, c.NonIP,
			c.Limited, c.Invalid, c.Refused}
		if ev.Counters != wantC {
			t.Errorf("counters\n got %+v\nwant %+v", ev.Counters, wantC)
		}
		if !slices.Equal(ev.Top, cTop) {
			t.Errorf("top %v, want the reading's %v", ev.Top, cTop)
		}
		if !ev.AtPacketCap || ev.AtByteCap || ev.CPUMs != 1500 {
			t.Errorf("caps %v %v cpu_ms %d", ev.AtPacketCap, ev.AtByteCap, ev.CPUMs)
		}
	})
	t.Run("the sample's own top wins, at most 16", func(t *testing.T) {
		var top []netip.Addr
		for i := range 20 {
			top = append(top, netip.AddrFrom4([4]byte{198, 51, 100, byte(i)}))
		}
		if ev := fireOnce(t, top); !slices.Equal(ev.Top, top[:16]) {
			t.Fatalf("top %v, want the sample's first 16", ev.Top)
		}
	})
}

func TestFiredStaysUntilForget(t *testing.T) {
	f := newFeed(t)
	first := f.step(func(s *Sample) { s.C.Forged += 11 })
	if !first.fired {
		t.Fatal("11 forged drops did not fire")
	}
	// a later reading, quiet or loud, answers the first fire unchanged
	for _, add := range []uint64{0, 500} {
		r := f.step(func(s *Sample) { s.C.Mining += add })
		if !r.fired || r.reason != first.reason || !bytes.Equal(r.evidence, first.evidence) {
			t.Fatalf("after the fire got %v %q %s", r.fired, r.reason, r.evidence)
		}
	}
	f.d.Forget(f.slot)
	if r := f.step(nil); r.fired {
		t.Fatalf("the first reading after Forget fired %s", r.reason)
	}
}

func TestForgetStartsOver(t *testing.T) {
	f := newFeed(t)
	f.step(func(s *Sample) { s.C.Forged += 10 })
	f.d.Forget(f.slot)
	// the next VM's slot reads afresh, its first reading the baseline
	f.s = Sample{At: f.s.At.Add(f.tick), C: netslot.Counters{Forged: 3}}
	if r := f.send(); r.fired {
		t.Fatalf("a new baseline fired %s", r.reason)
	}
	if r := f.step(func(s *Sample) { s.C.Forged += 10 }); r.fired {
		t.Fatalf("10 forged drops after Forget fired %s", r.reason)
	}
	ev := f.step(func(s *Sample) { s.C.Forged++ })
	if !ev.fired {
		t.Fatal("11 forged drops after Forget did not fire")
	}
	if w := decode(t, ev.evidence).WatchedSince; !w.Equal(t0.Add(2 * f.tick)) {
		t.Fatalf("watched since %s, want the reading after Forget", w)
	}
}

func TestBaselineAfterAReset(t *testing.T) {
	t.Run("a counter going back", func(t *testing.T) {
		f := newFeed(t)
		// the last VM's drops, each short of its limit
		f.step(func(s *Sample) {
			s.C.SynOut, s.C.SynAckIn, s.C.Forged, s.C.Deny = 5000, 4990, 9, 45
		})
		// the slot was built again for the next VM without a Forget, so its counters start over
		r := f.step(func(s *Sample) { s.C = netslot.Counters{SynOut: 300} })
		if r.fired {
			t.Fatalf("a rebuilt table fired %s", r.reason)
		}
		rebuilt := f.s.At
		if r := f.step(func(s *Sample) { s.C.Forged, s.C.Deny = 10, 6 }); r.fired {
			t.Fatalf("the next VM's 10 forged and 6 deny drops fired %s", r.reason)
		}
		r = f.step(func(s *Sample) { s.C.Forged++ })
		if !r.fired || r.reason != "abuse_spoof" {
			t.Fatalf("11 forged drops after a rebuild did not fire, got %q", r.reason)
		}
		if w := decode(t, r.evidence).WatchedSince; !w.Equal(rebuilt) {
			t.Fatalf("watched since %s, want the rebuilt slot's first reading %s", w, rebuilt)
		}
	})
	t.Run("a fired slot built again", func(t *testing.T) {
		f := newFeed(t)
		if r := f.step(func(s *Sample) { s.C.Forged = 11 }); r.reason != "abuse_spoof" {
			t.Fatalf("11 forged drops fired %q, want abuse_spoof", r.reason)
		}
		// the slot was built again for the next VM without a Forget
		if r := f.step(func(s *Sample) { s.C = netslot.Counters{} }); r.fired {
			t.Fatalf("the next VM's first reading answered the last VM's %s", r.reason)
		}
		if r := f.step(func(s *Sample) { s.C.Forged = 10 }); r.fired {
			t.Fatalf("10 forged drops on the rebuilt slot fired %s", r.reason)
		}
	})
	t.Run("the clock going back", func(t *testing.T) {
		f := newFeed(t)
		f.step(func(s *Sample) { s.C.Forged += 10 })
		f.s.At = f.s.At.Add(-time.Minute)
		if r := f.step(func(s *Sample) { s.C.Forged += 5 }); r.fired {
			t.Fatalf("a reading before the last one fired %s", r.reason)
		}
		if r := f.step(func(s *Sample) { s.C.Forged += 10 }); r.fired {
			t.Fatalf("10 forged drops after the clock went back fired %s", r.reason)
		}
	})
}

func TestJitteredTicks(t *testing.T) {
	cfg := settings(t).Detector
	for _, rl := range []struct {
		name, reason string
		window       time.Duration
		limit        int
		add          func(s *Sample, n uint64)
	}{
		{"unanswered", "abuse_scan", cfg.ScanUnansweredWindow, cfg.ScanUnanswered,
			func(s *Sample, n uint64) { s.C.SynOut += n }},
		{"drops", "abuse_scan", cfg.ScanDropsWindow, cfg.ScanDrops,
			func(s *Sample, n uint64) { s.C.Deny += n }},
		{"mining", "abuse_mining", cfg.MiningWindow, cfg.MiningDrops,
			func(s *Sample, n uint64) { s.C.Mining += n }},
		{"forged", "abuse_spoof", cfg.SpoofWindow, cfg.SpoofDrops,
			func(s *Sample, n uint64) { s.C.Forged += n }},
	} {
		ticks, limit := int(rl.window/cfg.Tick), uint64(rl.limit)
		jitter := 10 * time.Millisecond
		for _, tick := range []time.Duration{cfg.Tick - jitter, cfg.Tick, cfg.Tick + jitter} {
			// after quiet ticks, first lands on the next tick and one more last ticks after
			const quiet = 3
			for _, tc := range []struct {
				name       string
				first      uint64
				last, want int
			}{
				{"one over the limit inside the window", limit, ticks, ticks},
				{"the limit inside the window", limit - 1, ticks, 0},
				{"one over the limit a tick wider", limit, ticks + 1, 0},
			} {
				t.Run(fmt.Sprintf("%s/%s/%s", rl.name, tick, tc.name), func(t *testing.T) {
					f := newFeed(t)
					f.tick = tick
					at, r := f.steps(quiet+tc.last, func(i int, s *Sample) {
						switch i {
						case quiet + 1:
							rl.add(s, tc.first)
						case quiet + tc.last:
							rl.add(s, 1)
						}
					})
					if tc.want == 0 {
						if at != 0 {
							t.Fatalf("fired %s at tick %d", r.reason, at)
						}
						return
					}
					wantFire(t, at, r, quiet+tc.want, rl.reason, rl.name)
					// since is the window's start, or the first drop's earlier interval start
					since := t0.Add(quiet * tick)
					start := t0.Add(time.Duration(at)*tick - rl.window)
					if start.Before(since) {
						since = start
					}
					for _, x := range decode(t, r.evidence).Rules {
						if x.Rule == rl.name && !x.Since.Equal(since) {
							t.Fatalf("since %s, want %s", x.Since, since)
						}
					}
				})
			}
		}
	}
}

func TestSlotsApart(t *testing.T) {
	cfg := settings(t).Detector
	d := New(cfg)
	at := t0
	for n := range 2 {
		if _, _, fired := d.Observe(n, Sample{At: at}); fired {
			t.Fatal("a baseline fired")
		}
	}
	at = at.Add(cfg.Tick)
	if _, _, fired := d.Observe(0, Sample{At: at, C: netslot.Counters{Forged: 10}}); fired {
		t.Fatal("10 forged drops fired")
	}
	if _, _, fired := d.Observe(1, Sample{At: at, C: netslot.Counters{Forged: 10}}); fired {
		t.Fatal("slot 1 counted slot 0's drops")
	}
}

func TestConcurrentSlots(t *testing.T) {
	cfg := settings(t).Detector
	d := New(cfg)
	var wg sync.WaitGroup
	for n := range 8 {
		wg.Go(func() {
			s := Sample{At: t0}
			for i := range 200 {
				s.At = s.At.Add(cfg.Tick)
				s.C.Forged = uint64(i / 20)
				if _, _, fired := d.Observe(n, s); fired {
					t.Errorf("slot %d fired", n)
					return
				}
				if i%50 == 49 {
					d.Forget(n)
				}
			}
		})
	}
	wg.Wait()
}

func TestWhois(t *testing.T) {
	maxVMs := settings(t).Admission.MaxVMs
	if maxVMs != 512 {
		t.Fatalf("max_vms %d, the ports below assume 512", maxVMs)
	}
	hour := t0.Add(time.Hour)
	history := []Assignment{
		{Slot: 0, VMID: "vm-c", From: t0},
		{Slot: 1, VMID: "vm-a", From: t0, To: hour},
		{Slot: 1, VMID: "vm-b", From: hour},
		{Slot: 2, VMID: "vm-d", From: t0.Add(-time.Hour)},
	}
	for _, tc := range []struct {
		name string
		port int
		at   time.Time
		want string
	}{
		{"inside b's tenure", 10108, t0.Add(90 * time.Minute), "vm-b"},
		{"inside a's tenure", 10108, t0.Add(30 * time.Minute), "vm-a"},
		{"the hand-over instant", 10150, hour, "vm-b"},
		{"the block's last port", 10215, t0.Add(90 * time.Minute), "vm-b"},
		{"the next block", 10216, t0.Add(90 * time.Minute), "vm-d"},
		{"slot 0", 10000, t0, "vm-c"},
		{"before any tenure", 10108, t0.Add(-time.Second), ""},
		{"under the first block", 9999, t0.Add(90 * time.Minute), ""},
		{"past the last block", 10000 + 108*512, t0.Add(90 * time.Minute), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := Whois(tc.port, tc.at, maxVMs, history)
			if got != tc.want || ok != (tc.want != "") {
				t.Fatalf("Whois(%d, %s) = %q %v, want %q", tc.port, tc.at, got, ok, tc.want)
			}
		})
	}
	t.Run("two holds of one slot at once name neither", func(t *testing.T) {
		both := append(slices.Clone(history), Assignment{Slot: 1, VMID: "vm-e",
			From: t0.Add(80 * time.Minute), To: t0.Add(100 * time.Minute)})
		if got, ok := Whois(10108, t0.Add(90*time.Minute), maxVMs, both); ok {
			t.Fatalf("overlapping holds named %s", got)
		}
	})
	t.Run("one VM listed twice", func(t *testing.T) {
		twice := append(slices.Clone(history), Assignment{Slot: 1, VMID: "vm-b", From: hour})
		if got, ok := Whois(10108, t0.Add(90*time.Minute), maxVMs, twice); got != "vm-b" || !ok {
			t.Fatalf("got %q %v, want vm-b", got, ok)
		}
	})
}
