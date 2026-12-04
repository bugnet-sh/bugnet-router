package netslot

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// MaxTop is how many destinations a reading keeps for the abuse evidence (S19)
const MaxTop = 16

// Counters is one reading of a slot's table, every count since the slot was set up
// Unanswered attempts are SynOut less SynAckIn over a window, since nft cannot see ct timeouts
type Counters struct {
	Forged, Mail, Deny, Mining, SynOut, SynAckIn, PktsOut, BytesOut, PktsIn, BytesIn uint64
	NewConns, Distinct5m                                                             int
	// NonIP counts frames from tap0 neither IPv4 nor ARP, the guest kernel's own IPv6 among them
	NonIP uint64
	// Limited counts new connections over the rate or the connection cap, Invalid ct invalid drops
	Limited, Invalid uint64
	// Refused counts what a restricted or cut slot drops at the end of its chains
	Refused uint64
	// Top is up to 16 of the 5-minute destinations, the most new connections first
	Top []netip.Addr
}

// declared is one set or map of a listed table
type declared struct {
	kind, name string
}

// tableSets returns the sets and maps a terse listing declares but the timed one, by name
// check-host.sh sorts them the same way, so the two listings agree
func tableSets(terse, timed string) []declared {
	var out []declared
	for _, l := range strings.Split(terse, "\n") {
		f := strings.Fields(l)
		if len(f) >= 2 && (f[0] == "set" || f[0] == "map") && f[1] != timed {
			out = append(out, declared{f[0], f[1]})
		}
	}
	slices.SortStableFunc(out, func(a, b declared) int { return strings.Compare(a.name, b.name) })
	return out
}

// assemble is the listing a hash covers, the terse table and then each static set's own listing
func assemble(terse string, sets []string) string {
	return terse + strings.Join(sets, "")
}

// nftOut is the part of nft -j output a reading needs
type nftOut struct {
	Nftables []struct {
		Counter *struct {
			Name    string `json:"name"`
			Packets uint64 `json:"packets"`
			Bytes   uint64 `json:"bytes"`
		} `json:"counter"`
		Set *struct {
			Name string            `json:"name"`
			Elem []json.RawMessage `json:"elem"`
		} `json:"set"`
	} `json:"nftables"`
}

// seenElem is one element of the destination set, a bare address or one with its counter
type seenElem struct {
	addr             netip.Addr
	packets, expires uint64
}

func parseElem(raw json.RawMessage) (seenElem, error) {
	var bare string
	if err := json.Unmarshal(raw, &bare); err == nil {
		a, err := netip.ParseAddr(bare)
		return seenElem{addr: a}, err
	}
	var e struct {
		Elem struct {
			Val     string `json:"val"`
			Expires uint64 `json:"expires"`
			Counter struct {
				Packets uint64 `json:"packets"`
			} `json:"counter"`
		} `json:"elem"`
	}
	if err := json.Unmarshal(raw, &e); err != nil {
		return seenElem{}, err
	}
	a, err := netip.ParseAddr(e.Elem.Val)
	return seenElem{addr: a, packets: e.Elem.Counter.Packets, expires: e.Elem.Expires}, err
}

// parseCounters reads nft -j list counters of a slot table and nft -j list set of its seen set
func parseCounters(counters, seen []byte) (Counters, error) {
	var co, so nftOut
	if err := json.Unmarshal(counters, &co); err != nil {
		return Counters{}, fmt.Errorf("netslot: the slot counters: %w", err)
	}
	if err := json.Unmarshal(seen, &so); err != nil {
		return Counters{}, fmt.Errorf("netslot: the destination set: %w", err)
	}
	type pb struct{ packets, bytes uint64 }
	got := map[string]pb{}
	for _, o := range co.Nftables {
		if o.Counter != nil {
			got[o.Counter.Name] = pb{o.Counter.Packets, o.Counter.Bytes}
		}
	}
	for _, name := range slotCounters {
		if _, ok := got[name]; !ok {
			return Counters{}, fmt.Errorf("netslot: the slot table has no counter %s", name)
		}
	}
	c := Counters{
		Forged: got[cMAC].packets + got[cSrc].packets, Mail: got[cMail].packets,
		Deny: got[cDeny].packets, Mining: got[cMining].packets, SynOut: got[cSynOut].packets,
		SynAckIn: got[cSynAckIn].packets, PktsOut: got[cOut].packets, BytesOut: got[cOut].bytes,
		PktsIn: got[cIn].packets, BytesIn: got[cIn].bytes, NewConns: int(got[cNew].packets),
		NonIP: got[cNonIP].packets, Limited: got[cLimit].packets,
		Invalid: got[cInvalid].packets, Refused: got[cRest].packets,
	}
	var elems []seenElem
	found := false
	for _, o := range so.Nftables {
		if o.Set == nil || o.Set.Name != seenSet {
			continue
		}
		found = true
		for _, raw := range o.Set.Elem {
			e, err := parseElem(raw)
			if err != nil {
				return Counters{}, fmt.Errorf("netslot: a destination %s: %w", raw, err)
			}
			elems = append(elems, e)
		}
	}
	if !found {
		return Counters{}, fmt.Errorf("netslot: the slot table has no set %s", seenSet)
	}
	c.Distinct5m = len(elems)
	slices.SortFunc(elems, func(a, b seenElem) int {
		if d := cmp.Compare(b.packets, a.packets); d != 0 {
			return d
		}
		if d := cmp.Compare(b.expires, a.expires); d != 0 {
			return d
		}
		return a.addr.Compare(b.addr)
	})
	for _, e := range elems[:min(len(elems), MaxTop)] {
		c.Top = append(c.Top, e.addr)
	}
	return c, nil
}

// parseInbound reads the in_<N> counters of nft -j list counters on the host table
func parseInbound(counters []byte) (map[int]uint64, error) {
	var co nftOut
	if err := json.Unmarshal(counters, &co); err != nil {
		return nil, fmt.Errorf("netslot: the host counters: %w", err)
	}
	out := map[int]uint64{}
	for _, o := range co.Nftables {
		if o.Counter == nil {
			continue
		}
		num, ok := strings.CutPrefix(o.Counter.Name, "in_")
		if !ok {
			continue
		}
		n, err := strconv.Atoi(num)
		if err != nil || n < 0 || strconv.Itoa(n) != num {
			return nil, fmt.Errorf("netslot: the host counter %s names no slot", o.Counter.Name)
		}
		out[n] = o.Counter.Packets
	}
	return out, nil
}
