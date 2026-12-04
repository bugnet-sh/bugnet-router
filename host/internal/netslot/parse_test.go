package netslot

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
)

// terse is a host table listed by nft -s -t, its set and map elements left out
const terse = `table inet bugnet_host {
	set dev_sources {
		type ipv4_addr
		flags timeout
		timeout 1d
	}

	set deny {
		type ipv4_addr
		flags interval
	}

	map vh_src {
		type ifname . ipv4_addr : verdict
	}

	counter in_0 {
	}

	map vh_in {
		type ifname : counter
	}

	map src_ports {
		type ipv4_addr : interval ipv4_addr . inet_service
		flags interval
	}

	chain input {
		type filter hook input priority filter; policy drop;
		ip daddr 62.210.129.131 tcp dport { 443, 7443 } ip saddr @dev_sources accept
	}
}
`

func TestTableSets(t *testing.T) {
	got := tableSets(terse, "dev_sources")
	want := []declared{{"set", "deny"}, {"map", "src_ports"}, {"map", "vh_in"},
		{"map", "vh_src"}}
	if !slices.Equal(got, want) {
		t.Errorf("tableSets is %v, want %v", got, want)
	}
}

func TestAssembleListing(t *testing.T) {
	got := assemble("table inet t {\n}\n", []string{"table inet t {\n\tset a {\n\t}\n}\n",
		"table inet t {\n\tset b {\n\t}\n}\n"})
	want := "table inet t {\n}\n" + "table inet t {\n\tset a {\n\t}\n}\n" +
		"table inet t {\n\tset b {\n\t}\n}\n"
	if got != want {
		t.Errorf("assemble is %q, want %q", got, want)
	}
}

// countersJSON lists every slot counter as nft -j list counters prints them
func countersJSON(over map[string][2]uint64) string {
	var parts []string
	for _, name := range slotCounters {
		v := over[name]
		parts = append(parts, fmt.Sprintf(`{"counter": {"family": "inet", "name": %q, `+
			`"table": "bugnet_slot", "handle": 3, "packets": %d, "bytes": %d}}`, name, v[0], v[1]))
	}
	return `{"nftables": [{"metainfo": {"version": "1.0.2", "release_name": "Lester Gooch", ` +
		`"json_schema_version": 1}}, ` + strings.Join(parts, ", ") + "]}"
}

func seenJSON(elems ...string) string {
	e := ""
	if len(elems) > 0 {
		e = `, "elem": [` + strings.Join(elems, ", ") + "]"
	}
	return `{"nftables": [{"metainfo": {"version": "1.0.2", "release_name": "Lester Gooch", ` +
		`"json_schema_version": 1}}, {"set": {"family": "inet", "name": "seen", ` +
		`"table": "bugnet_slot", "type": "ipv4_addr", "handle": 12, "size": 4096, ` +
		`"flags": ["timeout"], "timeout": 300` + e + "}}]}"
}

func elem(addr string, expires, packets int) string {
	return fmt.Sprintf(`{"elem": {"val": %q, "timeout": 300, "expires": %d, `+
		`"counter": {"packets": %d, "bytes": %d}}}`, addr, expires, packets, packets*60)
}

func TestParseCounters(t *testing.T) {
	cj := countersJSON(map[string][2]uint64{
		"drop_nonip": {4, 400}, "drop_mac": {2, 120}, "drop_src": {9, 540},
		"drop_mail": {3, 180}, "drop_deny": {5, 300}, "drop_mining": {6, 360},
		"syn_out": {30, 1800}, "synack_in": {12, 720}, "pkts_out": {1000, 90000},
		"pkts_in": {800, 1200000}, "conns_new": {44, 2640}, "drop_limit": {7, 420},
		"drop_invalid": {1, 40}, "drop_rest": {8, 480},
	})
	var elems []string
	for i := range 20 {
		elems = append(elems, elem(fmt.Sprintf("192.0.2.%d", i+1), 100+i, i%5))
	}
	elems = append(elems, `"198.51.100.7"`)
	c, err := parseCounters([]byte(cj), []byte(seenJSON(elems...)))
	if err != nil {
		t.Fatal(err)
	}
	want := Counters{Forged: 11, Mail: 3, Deny: 5, Mining: 6, SynOut: 30, SynAckIn: 12,
		PktsOut: 1000, BytesOut: 90000, PktsIn: 800, BytesIn: 1200000, NewConns: 44,
		Distinct5m: 21, NonIP: 4, Limited: 7, Invalid: 1, Refused: 8}
	top := c.Top
	c.Top = nil
	if fmt.Sprint(c) != fmt.Sprint(want) {
		t.Errorf("parseCounters is %+v, want %+v", c, want)
	}
	// the most new connections first, the latest seen among equals
	wantTop := addrs("192.0.2.20", "192.0.2.15", "192.0.2.10", "192.0.2.5", "192.0.2.19",
		"192.0.2.14", "192.0.2.9", "192.0.2.4", "192.0.2.18", "192.0.2.13", "192.0.2.8",
		"192.0.2.3", "192.0.2.17", "192.0.2.12", "192.0.2.7", "192.0.2.2")
	if !slices.Equal(top, wantTop) {
		t.Errorf("Top is %v, want %v", top, wantTop)
	}

	c, err = parseCounters([]byte(cj), []byte(seenJSON()))
	if err != nil || c.Distinct5m != 0 || len(c.Top) != 0 {
		t.Errorf("an empty destination set reads %+v %v", c, err)
	}
	short := strings.Replace(cj, `"drop_mac"`, `"drop_other"`, 1)
	if _, err := parseCounters([]byte(short), []byte(seenJSON())); err == nil {
		t.Error("a table without drop_mac reads as counters")
	}
	if _, err := parseCounters([]byte("{"), []byte(seenJSON())); err == nil {
		t.Error("cut JSON reads as counters")
	}
	bad := seenJSON(`{"elem": {"val": "nope"}}`)
	if _, err := parseCounters([]byte(cj), []byte(bad)); err == nil {
		t.Error("an element that is not an address reads")
	}
}

func TestParseInbound(t *testing.T) {
	j := `{"nftables": [{"metainfo": {"version": "1.0.2", "release_name": "Lester Gooch", ` +
		`"json_schema_version": 1}}, ` +
		`{"counter": {"family": "inet", "name": "in_0", "table": "bugnet_host", "handle": 3, ` +
		`"packets": 4, "bytes": 336}}, ` +
		`{"counter": {"family": "inet", "name": "in_511", "table": "bugnet_host", "handle": 4, ` +
		`"packets": 0, "bytes": 0}}, ` +
		`{"counter": {"family": "inet", "name": "other", "table": "bugnet_host", "handle": 5, ` +
		`"packets": 9, "bytes": 9}}]}`
	got, err := parseInbound([]byte(j))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != 4 || got[511] != 0 {
		t.Errorf("parseInbound is %v", got)
	}
	for _, bad := range []string{"in_x", "in_-1", "in_01"} {
		b := strings.Replace(j, `"other"`, fmt.Sprintf("%q", bad), 1)
		if _, err := parseInbound([]byte(b)); err == nil {
			t.Errorf("a counter named %s reads as a slot", bad)
		}
	}
}

func TestTopIsAtMost16(t *testing.T) {
	var elems []string
	for i := range 300 {
		elems = append(elems, elem(netip.AddrFrom4([4]byte{198, 51, byte(i / 256), byte(i)}).
			String(), 299, 1))
	}
	c, err := parseCounters([]byte(countersJSON(nil)), []byte(seenJSON(elems...)))
	if err != nil {
		t.Fatal(err)
	}
	if c.Distinct5m != 300 || len(c.Top) != 16 {
		t.Errorf("300 destinations read %d distinct and %d top", c.Distinct5m, len(c.Top))
	}
}
