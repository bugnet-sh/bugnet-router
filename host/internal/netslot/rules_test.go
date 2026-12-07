package netslot

import (
	"flag"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

var update = flag.Bool("update", false, "rewrite deploy/host/bugnet_host.nft from HostRules")

// hostFile is the shipped host table, which HostRules writes, beside the package under host-test.sh
func hostFile() string {
	if os.Getenv("BUGNET_HOST_LIVE") == "1" {
		return "../deploy-host/bugnet_host.nft"
	}
	return "../../../deploy/host/bugnet_host.nft"
}

var vps = netip.MustParseAddr("62.72.21.74")

func addrs(ss ...string) []netip.Addr {
	var out []netip.Addr
	for _, s := range ss {
		out = append(out, netip.MustParseAddr(s))
	}
	return out
}

func prefixes(ss ...string) []netip.Prefix {
	var out []netip.Prefix
	for _, s := range ss {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}

// testPolicy is the production policy of host.toml, with a short mining set
func testPolicy() Policy {
	return Policy{
		EgressIPs: addrs("62.72.21.74"),
		Resolvers: addrs("51.159.69.156", "51.159.69.162"),
		DenyRanges: prefixes("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10",
			"169.254.0.0/16", "62.210.129.131/32"),
		MailPorts:   []int{25, 465, 587},
		MiningSet:   prefixes("15.235.206.27/32", "45.76.65.0/24"),
		NewConnRate: 50, NewConnBurst: 100, MaxConns: 1000,
	}
}

// block returns the trimmed lines inside `<head> {` up to its closing brace, comments left out
func block(t *testing.T, src, head string) []string {
	t.Helper()
	lines := strings.Split(src, "\n")
	for i, l := range lines {
		if strings.TrimSpace(l) != head+" {" {
			continue
		}
		indent := l[:len(l)-len(strings.TrimLeft(l, "\t "))]
		var out []string
		for _, b := range lines[i+1:] {
			if b == indent+"}" {
				return out
			}
			if b = strings.TrimSpace(b); b != "" && !strings.HasPrefix(b, "#") {
				out = append(out, b)
			}
		}
		t.Fatalf("%q has no closing brace", head)
	}
	t.Fatalf("no %q block in\n%s", head, src)
	return nil
}

// at returns the index of a rule that must be in the chain
func at(t *testing.T, chain []string, rule string) int {
	t.Helper()
	i := slices.Index(chain, rule)
	if i < 0 {
		t.Fatalf("no %q in\n%s", rule, strings.Join(chain, "\n"))
	}
	return i
}

// elements returns the members of a set block, one per line between elements = { and }
func elements(t *testing.T, set []string) []string {
	t.Helper()
	i := slices.Index(set, "elements = {")
	if i < 0 || set[len(set)-1] != "}" {
		t.Fatalf("the set holds no elements block: %q", set)
	}
	var out []string
	for _, e := range set[i+1 : len(set)-1] {
		out = append(out, strings.TrimSuffix(e, ","))
	}
	return out
}

func TestSlotRulesOrder(t *testing.T) {
	s := New(5, 512)
	src := SlotRules(s, testPolicy())
	for _, c := range []string{"drop_nonip", "drop_mac", "drop_src", "drop_deny", "drop_mail",
		"drop_mining", "drop_limit", "drop_invalid", "drop_rest", "syn_out", "synack_in",
		"conns_new", "pkts_out", "pkts_in"} {
		if !strings.Contains(src, "\n\tcounter "+c+" { }\n") {
			t.Errorf("the table does not declare the counter %s", c)
		}
	}

	guard := block(t, src, "chain guard")
	if want := []string{
		`type filter hook ingress device "tap0" priority filter; policy accept;`,
		`iifname "tap0" meta protocol != { ip, arp } counter name "drop_nonip" drop`,
		`iifname "tap0" ether saddr != 06:00:ac:10:00:02 counter name "drop_mac" drop`,
		`iifname "tap0" ip saddr != 169.254.0.21 counter name "drop_src" drop`,
	}; !slices.Equal(guard, want) {
		t.Errorf("guard is\n%s\nwant\n%s", strings.Join(guard, "\n"), strings.Join(want, "\n"))
	}

	forward := block(t, src, "chain forward")
	if want := []string{
		"type filter hook forward priority filter; policy drop;",
		`iifname "tap0" oifname "vn5" jump vm_out`,
		`iifname "vn5" oifname "tap0" jump vm_in`,
	}; !slices.Equal(forward, want) {
		t.Errorf("forward is %q", forward)
	}
	if input := block(t, src, "chain input"); !slices.Equal(input,
		[]string{"type filter hook input priority filter; policy drop;"}) {
		t.Errorf("the netns answers something itself: %q", input)
	}

	out := block(t, src, "chain vm_out")
	order := []int{
		at(t, out, `counter name "pkts_out"`),
		at(t, out, "ct state established,related accept"),
		at(t, out, `ct state invalid counter name "drop_invalid" drop`),
		at(t, out, "ct status & confirmed == 0 limit rate over 50/second burst 100 packets "+
			`counter name "drop_limit" drop`),
		at(t, out, `ct status & confirmed == 0 ct count over 1000 counter name "drop_limit" drop`),
		at(t, out, "ct status & confirmed == 0 tcp flags & (syn | ack) == syn "+
			`counter name "syn_out"`),
		at(t, out, `ct status & confirmed == 0 counter name "conns_new"`),
		at(t, out, "ip daddr { 51.159.69.156, 51.159.69.162 } udp dport 53 accept"),
		at(t, out, "ip daddr { 51.159.69.156, 51.159.69.162 } tcp dport 53 accept"),
		at(t, out, "ip daddr { 62.72.21.74 } tcp dport 443 accept"),
		at(t, out, `ip daddr @deny counter name "drop_deny" drop`),
		at(t, out, `tcp dport { 25, 465, 587 } counter name "drop_mail" reject with tcp reset`),
		at(t, out, `ip daddr @mining counter name "drop_mining" drop`),
		at(t, out, "ct status & confirmed == 0 update @seen { ip daddr counter }"),
		len(out) - 1,
	}
	if !slices.IsSorted(order) || len(order) != len(out) {
		t.Errorf("vm_out rules out of order %v:\n%s", order, strings.Join(out, "\n"))
	}
	if out[len(out)-1] != "accept" {
		t.Errorf("vm_out ends with %q, want accept", out[len(out)-1])
	}
	for _, r := range out {
		if strings.Contains(r, "dport 53") && !strings.HasPrefix(r,
			"ip daddr { 51.159.69.156, 51.159.69.162 }") {
			t.Errorf("DNS reaches another resolver: %q", r)
		}
		if (strings.HasSuffix(r, " drop") || strings.Contains(r, " reject")) &&
			!strings.Contains(r, `counter name "`) {
			t.Errorf("a drop without a named counter: %q", r)
		}
	}

	deny := elements(t, block(t, src, "set deny"))
	for _, d := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10",
		"169.254.0.0/16", "62.210.129.131"} {
		if !slices.Contains(deny, d) {
			t.Errorf("the deny set lacks %s: %q", d, deny)
		}
	}
	if m := elements(t, block(t, src, "set mining")); !slices.Equal(m,
		[]string{"15.235.206.27", "45.76.65.0/24"}) {
		t.Errorf("the mining set is %q", m)
	}
	if seen := block(t, src, "set seen"); !slices.Contains(seen, "flags dynamic,timeout") ||
		!slices.Contains(seen, "timeout 5m") || slices.Contains(seen, "elements = {") {
		t.Errorf("the destination set is %q, want a 5-minute timeout and no elements", seen)
	}

	in := block(t, src, "chain vm_in")
	at(t, in, "ct state established,related accept")
	gate := at(t, in, "ip saddr 10.12.0.10 tcp dport 29417 accept")
	synack := at(t, in, `tcp flags & (syn | ack) == syn | ack counter name "synack_in"`)
	if synack > at(t, in, "ct state established,related accept") {
		t.Error("SYN-ACKs are counted after the established accept, so none is counted")
	}
	for i, r := range in {
		est := r == "ct state established,related accept"
		if strings.Contains(r, "accept") && i != gate && !est {
			t.Errorf("vm_in accepts more than the gate from H(N): %q", r)
		}
	}

	if pre := block(t, src, "chain prerouting"); !slices.Equal(pre, []string{
		"type nat hook prerouting priority dstnat; policy accept;",
		`iifname "vn5" ip saddr 10.12.0.10 ip daddr 10.12.0.11 tcp dport 29417 ` +
			"dnat ip to 169.254.0.21",
	}) {
		t.Errorf("prerouting is %q", pre)
	}
	if post := block(t, src, "chain postrouting"); !slices.Equal(post, []string{
		"type nat hook postrouting priority srcnat; policy accept;",
		`oifname "vn5" snat ip to 10.12.0.11`,
	}) {
		t.Errorf("postrouting is %q, want SNAT by the output interface alone", post)
	}
}

func TestRestrictedDropsRest(t *testing.T) {
	p := testPolicy()
	p.Restricted = true
	p.Proxy = addrs("203.0.113.7")
	out := block(t, SlotRules(New(5, 512), p), "chain vm_out")
	if last := out[len(out)-1]; last != `counter name "drop_rest" drop` {
		t.Errorf("a restricted vm_out ends with %q, want a counted drop", last)
	}
	proxy := at(t, out, "ip daddr { 203.0.113.7 } tcp dport 443 accept")
	for i, r := range out {
		if !strings.HasSuffix(r, "accept") {
			continue
		}
		dns := strings.HasPrefix(r, "ip daddr { 51.159.69.156, 51.159.69.162 } ") &&
			strings.HasSuffix(r, " dport 53 accept")
		if i != proxy && !dns && r != "ct state established,related accept" {
			t.Errorf("a restricted vm_out accepts %q", r)
		}
	}
	if slices.Contains(out, "ip daddr { 62.72.21.74 } tcp dport 443 accept") {
		t.Error("a restricted slot reaches the egress IPs beside the proxy")
	}
}

func TestCutRules(t *testing.T) {
	var got []string
	for _, l := range strings.Split(CutRules(New(5, 512)), "\n") {
		if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
			got = append(got, l)
		}
	}
	want := []string{
		"flush chain inet bugnet_slot vm_out",
		"flush chain inet bugnet_slot vm_in",
		"add rule inet bugnet_slot vm_out ip daddr 10.12.0.10 tcp sport 29417 " +
			"ct state established accept",
		`add rule inet bugnet_slot vm_out counter name "drop_rest" drop`,
		"add rule inet bugnet_slot vm_in ip saddr 10.12.0.10 tcp dport 29417 accept",
		`add rule inet bugnet_slot vm_in counter name "drop_rest" drop`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("CutRules is\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestHostRulesMatchFile(t *testing.T) {
	got := HostRules(512, vps)
	if *update {
		if err := os.WriteFile(hostFile(), []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(hostFile())
	if err != nil {
		t.Fatal(err)
	}
	if want := string(b); got != want {
		g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
		for i := range min(len(g), len(w)) {
			if g[i] != w[i] {
				t.Fatalf("%s line %d is %q, HostRules writes %q (go test -update rewrites it)",
					filepath.Base(hostFile()), i+1, w[i], g[i])
			}
		}
		t.Fatalf("%s has %d lines, HostRules writes %d", filepath.Base(hostFile()), len(w), len(g))
	}
}

func TestHostRulesShape(t *testing.T) {
	src := HostRules(4, vps)
	if src != HostRules(4, vps) {
		t.Fatal("HostRules is not stable")
	}
	src203 := HostRules(4, netip.MustParseAddr("203.0.113.9"))
	if !strings.Contains(src203, "tcp dport { 443, 7443 } ip saddr 203.0.113.9 accept") {
		t.Error("the input chain does not take the VPS address it is given")
	}
	var vhSrc, vhIn, ports []string
	for n := range 4 {
		_, g := Addr(n)
		lo, hi := PortBlock(n, 4)
		vhSrc = append(vhSrc, fmt.Sprintf(`"vh%d" . %s : jump vm_out`, n, g))
		vhIn = append(vhIn, fmt.Sprintf(`"vh%d" : "in_%d"`, n, n))
		ports = append(ports, fmt.Sprintf("%s : 62.210.129.131 . %d-%d", g, lo, hi))
		if !strings.Contains(src, fmt.Sprintf("\n\tcounter in_%d { }\n", n)) {
			t.Errorf("no counter in_%d", n)
		}
	}
	if strings.Contains(src, "counter in_4 ") {
		t.Error("a counter for a slot past max_vms")
	}
	for name, want := range map[string][]string{"map vh_src": vhSrc, "map vh_in": vhIn,
		"map src_ports": ports} {
		if got := elements(t, block(t, src, name)); !slices.Equal(got, want) {
			t.Errorf("%s holds %q, want %q", name, got, want)
		}
	}
	if ports[3] != "10.12.0.7 : 62.210.129.131 . 51652-65535" {
		t.Errorf("the last of 4 slots holds %q", ports[3])
	}
	forward := block(t, src, "chain forward")
	count := at(t, forward, `iifname "eno1" oifname "vh*" counter name oifname map @vh_in`)
	if est := at(t, forward,
		`iifname "eno1" oifname "vh*" ct state established,related accept`); count > est {
		t.Error("inbound packets are counted after the established accept, so none is counted")
	}
	if post := block(t, src, "chain postrouting"); !slices.Equal(post, []string{
		"type nat hook postrouting priority srcnat; policy accept;",
		`oifname "eno1" meta l4proto { tcp, udp } snat ip to ip saddr map @src_ports`,
		`oifname "eno1" ip saddr 10.12.0.0/16 snat ip to 62.210.129.131`,
	}) {
		t.Errorf("postrouting is %q", post)
	}
	if strings.Contains(src, "mining") {
		t.Error("the host table holds a mining set, which the slots carry instead (S4)")
	}
}

func TestHash(t *testing.T) {
	// printf '%s\n' x | sha256sum, as check-host.sh hashes a listing
	const x = "73cb3858a687a8494ca3323053016282f3dad39d42cf62ca4e79dda2aac7d9ac"
	for _, in := range []string{"x", "x\n", "x\n\n\n"} {
		if got := Hash(in); got != x {
			t.Errorf("Hash(%q) is %s, want %s", in, got, x)
		}
	}
	if got := Hash("table inet t {\n}\n"); got !=
		"16a368a24e86f965510dbe8a5323ea38be48d72e98d94e7587fd8b977e73dfc9" {
		t.Errorf("Hash of a listing is %s", got)
	}
}

func TestReadMiningPools(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pools.txt")
	body := "# Mining pool addresses\n\n15.235.206.27/32\n  45.76.65.223  \n51.68.137.0/24\n" +
		"10.1.2.3/8\n2001:db8::1\n# end\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := ReadMiningPools(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := prefixes("15.235.206.27/32", "45.76.65.223/32", "51.68.137.0/24",
		"10.0.0.0/8"); !slices.Equal(got, want) {
		t.Errorf("ReadMiningPools is %v, want %v", got, want)
	}

	for name, body := range map[string]string{
		"a word":    "15.235.206.27/32\nminer.example\n",
		"a comment": "15.235.206.27/32 # pool\n",
		"too many":  strings.Repeat("192.0.2.1\n", MaxMiningSet+1),
	} {
		p := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadMiningPools(p); err == nil {
			t.Errorf("%s reads without an error", name)
		}
	}
	if _, err := ReadMiningPools(filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing list reads as empty, so no slot drops a pool")
	}
}

func TestNewPolicy(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mining-pools.txt")
	if err := os.WriteFile(path, []byte("15.235.206.27/32\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	n := hostcfg.Network{
		Resolvers: addrs("51.159.69.156"), EgressIPs: addrs("62.72.21.74"),
		DenyRanges: prefixes("10.0.0.0/8"), MailPorts: []int{25}, MiningPools: path,
		NewConnRate: 50, NewConnBurst: 100, MaxConns: 1000,
	}
	p, err := NewPolicy(n)
	if err != nil {
		t.Fatal(err)
	}
	want := Policy{EgressIPs: n.EgressIPs, Resolvers: n.Resolvers, DenyRanges: n.DenyRanges,
		MailPorts: n.MailPorts, MiningSet: prefixes("15.235.206.27/32"), NewConnRate: 50,
		NewConnBurst: 100, MaxConns: 1000}
	if fmt.Sprint(p) != fmt.Sprint(want) {
		t.Errorf("NewPolicy is %+v, want %+v", p, want)
	}
	n.MiningPools = filepath.Join(dir, "missing")
	if _, err := NewPolicy(n); err == nil {
		t.Error("a policy without its mining list")
	}
}

func TestPolicyCheck(t *testing.T) {
	if err := testPolicy().check(); err != nil {
		t.Fatalf("the production policy fails its check: %v", err)
	}
	for name, mutate := range map[string]func(*Policy){
		"an IPv6 resolver":   func(p *Policy) { p.Resolvers = addrs("2001:db8::1") },
		"an IPv6 egress":     func(p *Policy) { p.EgressIPs = addrs("2001:db8::1") },
		"an IPv6 proxy":      func(p *Policy) { p.Proxy = addrs("2001:db8::1") },
		"an IPv6 deny range": func(p *Policy) { p.DenyRanges = prefixes("2001:db8::/32") },
		"a mail port 0":      func(p *Policy) { p.MailPorts = []int{0} },
		"no rate":            func(p *Policy) { p.NewConnRate = 0 },
		"no burst":           func(p *Policy) { p.NewConnBurst = 0 },
		"no connection cap":  func(p *Policy) { p.MaxConns = 0 },
		"an empty address":   func(p *Policy) { p.EgressIPs = []netip.Addr{{}} },
		"a huge mining set": func(p *Policy) {
			p.MiningSet = slices.Repeat(prefixes("192.0.2.1/32"), MaxMiningSet+1)
		},
	} {
		p := testPolicy()
		mutate(&p)
		if err := p.check(); err == nil {
			t.Errorf("%s passes the check", name)
		}
	}
}
