package netslot

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strings"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// The two tables, the host's in the root netns and one in each slot's netns
const (
	HostTable = "bugnet_host"
	SlotTable = "bugnet_slot"
)

// The timed sets each hash leaves out, since their elements come and go on their own
const (
	devSources = "dev_sources"
	seenSet    = "seen"
)

// MaxMiningSet is the most mining pool ranges a slot drops (spec 3.7)
const MaxMiningSet = 10_000

// seenSize caps the 5-minute destination set, far above the scan threshold of 300
const seenSize = 4096

// The server's one interface and address, and the range every slot's veth pair is taken from
const (
	hostIface  = "eno1"
	slotPrefix = "10.12.0.0/16"
)

var hostAddr = netip.MustParseAddr("62.210.129.131")

// The slot table's named counters, which Read turns into Counters
const (
	cNonIP    = "drop_nonip"
	cMAC      = "drop_mac"
	cSrc      = "drop_src"
	cInvalid  = "drop_invalid"
	cLimit    = "drop_limit"
	cDeny     = "drop_deny"
	cMail     = "drop_mail"
	cMining   = "drop_mining"
	cRest     = "drop_rest"
	cSynOut   = "syn_out"
	cSynAckIn = "synack_in"
	cNew      = "conns_new"
	cOut      = "pkts_out"
	cIn       = "pkts_in"
)

// slotCounters is every named counter of a slot table, in the order the table declares them
var slotCounters = []string{cNonIP, cMAC, cSrc, cInvalid, cLimit, cDeny, cMail, cMining, cRest,
	cSynOut, cSynAckIn, cNew, cOut, cIn}

// first matches a connection's first packet, before conntrack confirms it, so a retry counts once
const first = "ct status & confirmed == 0"

// Policy is what a slot's out chain lets through, the host's blocks and the VM's own egress
type Policy struct {
	EgressIPs, Resolvers []netip.Addr
	DenyRanges           []netip.Prefix
	MailPorts            []int
	MiningSet            []netip.Prefix
	NewConnRate          int
	NewConnBurst         int
	MaxConns             int
	// Restricted ends out in a drop and lets TCP 443 reach Proxy alone, beside DNS
	// No package lands on it while the adapter's EgressControl is false
	Restricted bool
	Proxy      []netip.Addr
}

// NewPolicy is host.toml's network section with the mining list it names (S4)
func NewPolicy(n hostcfg.Network) (Policy, error) {
	mining, err := ReadMiningPools(n.MiningPools)
	if err != nil {
		return Policy{}, err
	}
	return Policy{EgressIPs: n.EgressIPs, Resolvers: n.Resolvers, DenyRanges: n.DenyRanges,
		MailPorts: n.MailPorts, MiningSet: mining, NewConnRate: n.NewConnRate,
		NewConnBurst: n.NewConnBurst, MaxConns: n.MaxConns}, nil
}

// ReadMiningPools reads one address or CIDR per line, skipping blank and # lines and IPv6 ranges
// A missing file is an error, so no slot ever starts without the pool drops
func ReadMiningPools(path string) ([]netip.Prefix, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("netslot: the mining pool list: %w", err)
	}
	defer func() { _ = f.Close() }()
	var out []netip.Prefix
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		p, ok := parsePrefix(line)
		if !ok {
			return nil, fmt.Errorf("netslot: %s line %d is not an IP address or a CIDR", path, n)
		}
		if !p.Addr().Is4() {
			continue
		}
		if len(out) == MaxMiningSet {
			return nil, fmt.Errorf("netslot: %s holds more than %d ranges", path, MaxMiningSet)
		}
		out = append(out, p)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("netslot: the mining pool list: %w", err)
	}
	return out, nil
}

// parsePrefix reads a CIDR, masked, or a bare address as its own one-address prefix
func parsePrefix(s string) (netip.Prefix, bool) {
	if p, err := netip.ParsePrefix(s); err == nil && p.Addr().Zone() == "" {
		return p.Masked(), true
	}
	if a, err := netip.ParseAddr(s); err == nil && a.Zone() == "" {
		return netip.PrefixFrom(a, a.BitLen()), true
	}
	return netip.Prefix{}, false
}

// check refuses what would not load as an IPv4 table or would leave a limit off
func (p Policy) check() error {
	for _, l := range []struct {
		name string
		as   []netip.Addr
	}{{"resolver", p.Resolvers}, {"egress IP", p.EgressIPs}, {"proxy", p.Proxy}} {
		for _, a := range l.as {
			if !a.Is4() {
				return fmt.Errorf("netslot: the %s %v is not an IPv4 address", l.name, a)
			}
		}
	}
	for _, l := range []struct {
		name string
		ps   []netip.Prefix
	}{{"deny range", p.DenyRanges}, {"mining range", p.MiningSet}} {
		for _, pf := range l.ps {
			if !pf.IsValid() || !pf.Addr().Is4() {
				return fmt.Errorf("netslot: the %s %v is not an IPv4 range", l.name, pf)
			}
		}
	}
	if len(p.MiningSet) > MaxMiningSet {
		return fmt.Errorf("netslot: %d mining ranges, at most %d", len(p.MiningSet), MaxMiningSet)
	}
	for _, port := range p.MailPorts {
		if port < 1 || port > 65535 {
			return fmt.Errorf("netslot: mail port %d is not a port", port)
		}
	}
	if p.NewConnRate < 1 || p.NewConnBurst < 1 || p.MaxConns < 1 {
		return errors.New("netslot: the new connection rate, burst and cap must each be at least 1")
	}
	return nil
}

// nftElem prints a range as nft lists it, a one-address range as the bare address
func nftElem(p netip.Prefix) string {
	p = p.Masked()
	if p.IsSingleIP() {
		return p.Addr().String()
	}
	return p.String()
}

// anon prints an anonymous set of values
func anon[T any](vs []T) string {
	s := make([]string, len(vs))
	for i, v := range vs {
		s[i] = fmt.Sprint(v)
	}
	return "{ " + strings.Join(s, ", ") + " }"
}

// writeSet writes an interval set of IPv4 ranges, one element a line
func writeSet(b *strings.Builder, name string, ps []netip.Prefix) {
	fmt.Fprintf(b, "\tset %s {\n\t\ttype ipv4_addr\n\t\tflags interval\n\t\tauto-merge\n", name)
	if len(ps) > 0 {
		b.WriteString("\t\telements = {\n")
		for i, p := range ps {
			sep := ","
			if i == len(ps)-1 {
				sep = ""
			}
			fmt.Fprintf(b, "\t\t\t%s%s\n", nftElem(p), sep)
		}
		b.WriteString("\t\t}\n")
	}
	b.WriteString("\t}\n\n")
}

// writeChain writes a chain, its hook line first when it has one
func writeChain(b *strings.Builder, comment, name, hook string, rules ...string) {
	if comment != "" {
		fmt.Fprintf(b, "\t# %s\n", comment)
	}
	fmt.Fprintf(b, "\tchain %s {\n", name)
	if hook != "" {
		fmt.Fprintf(b, "\t\t%s\n", hook)
	}
	for _, r := range rules {
		fmt.Fprintf(b, "\t\t%s\n", r)
	}
	b.WriteString("\t}\n")
}

// denyRanges is the policy's deny ranges with the host's own address, which every slot drops
func denyRanges(p Policy) []netip.Prefix {
	out := append([]netip.Prefix(nil), p.DenyRanges...)
	for _, d := range out {
		if d.Contains(hostAddr) {
			return out
		}
	}
	return append(out, netip.PrefixFrom(hostAddr, 32))
}

// SlotRules is slot s's own table, loaded inside its netns, which guest root cannot reach
func SlotRules(s Slot, p Policy) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Slot %d of spec 3.7, written by netslot.SlotRules\n", s.N)
	fmt.Fprintf(&b, "table inet %[1]s\ndelete table inet %[1]s\ntable inet %[1]s {\n", SlotTable)
	for _, c := range slotCounters {
		fmt.Fprintf(&b, "\tcounter %s { }\n", c)
	}
	b.WriteString("\n")
	writeSet(&b, "deny", denyRanges(p))
	writeSet(&b, "mining", p.MiningSet)
	b.WriteString("\t# Destinations of new connections, each kept 5 minutes from its latest\n")
	fmt.Fprintf(&b, "\tset %s {\n\t\ttype ipv4_addr\n\t\tsize %d\n\t\tflags dynamic,timeout\n"+
		"\t\ttimeout 5m\n\t}\n\n", seenSet, seenSize)

	tap := vmm.TapName
	writeChain(&b, "Frames from tap0, before the stack drops IPv6 and before conntrack", "guard",
		fmt.Sprintf("type filter hook ingress device %q priority filter; policy accept;", tap),
		fmt.Sprintf(`iifname %q meta protocol != { ip, arp } counter name %q drop`, tap, cNonIP),
		fmt.Sprintf(`iifname %q ether saddr != %s counter name %q drop`, tap,
			strings.ToLower(vmm.GuestMAC), cMAC),
		fmt.Sprintf(`iifname %q ip saddr != %s counter name %q drop`, tap, vmm.GuestAddr, cSrc))
	b.WriteString("\n")
	writeChain(&b, "The netns itself answers nothing", "input",
		"type filter hook input priority filter; policy drop;")
	b.WriteString("\n")
	writeChain(&b, "", "forward", "type filter hook forward priority filter; policy drop;",
		fmt.Sprintf(`iifname %q oifname %q jump vm_out`, tap, s.NSVeth),
		fmt.Sprintf(`iifname %q oifname %q jump vm_in`, s.NSVeth, tap))
	b.WriteString("\n")

	out := []string{
		fmt.Sprintf("counter name %q", cOut),
		"ct state established,related accept",
		fmt.Sprintf("ct state invalid counter name %q drop", cInvalid),
		fmt.Sprintf("%s limit rate over %d/second burst %d packets counter name %q drop", first,
			p.NewConnRate, p.NewConnBurst, cLimit),
		fmt.Sprintf("%s ct count over %d counter name %q drop", first, p.MaxConns, cLimit),
		fmt.Sprintf("%s tcp flags & (syn | ack) == syn counter name %q", first, cSynOut),
		fmt.Sprintf("%s counter name %q", first, cNew),
	}
	if len(p.Resolvers) > 0 {
		out = append(out, fmt.Sprintf("ip daddr %s udp dport 53 accept", anon(p.Resolvers)),
			fmt.Sprintf("ip daddr %s tcp dport 53 accept", anon(p.Resolvers)))
	}
	web := p.EgressIPs
	if p.Restricted {
		web = p.Proxy
	}
	if len(web) > 0 {
		out = append(out, fmt.Sprintf("ip daddr %s tcp dport 443 accept", anon(web)))
	}
	out = append(out, fmt.Sprintf("ip daddr @deny counter name %q drop", cDeny))
	if len(p.MailPorts) > 0 {
		out = append(out, fmt.Sprintf("tcp dport %s counter name %q reject with tcp reset",
			anon(p.MailPorts), cMail))
	}
	out = append(out, fmt.Sprintf("ip daddr @mining counter name %q drop", cMining),
		fmt.Sprintf("%s update @%s { ip daddr counter }", first, seenSet))
	if p.Restricted {
		out = append(out, fmt.Sprintf("counter name %q drop", cRest))
	} else {
		out = append(out, "accept")
	}
	writeChain(&b, "From the guest, new connections limited and counted", "vm_out", "", out...)
	b.WriteString("\n")
	writeChain(&b, "To the guest, replies and the gate from the host end of the veth", "vm_in", "",
		fmt.Sprintf("counter name %q", cIn),
		fmt.Sprintf("tcp flags & (syn | ack) == syn | ack counter name %q", cSynAckIn),
		"ct state established,related accept",
		fmt.Sprintf("ip saddr %s tcp dport %d accept", s.H, GatePort))
	b.WriteString("\n")
	writeChain(&b, "", "prerouting", "type nat hook prerouting priority dstnat; policy accept;",
		fmt.Sprintf("iifname %q ip saddr %s ip daddr %s tcp dport %d dnat ip to %s", s.NSVeth,
			s.H, s.G, GatePort, vmm.GuestAddr))
	b.WriteString("\n")
	writeChain(&b, "Whatever leaves by the veth takes the netns end's address, never by source",
		"postrouting", "type nat hook postrouting priority srcnat; policy accept;",
		fmt.Sprintf("oifname %q snat ip to %s", s.NSVeth, s.G))
	b.WriteString("}\n")
	return b.String()
}

// CutRules leaves slot s nothing but the gate path from H(N), loaded over its table by nft -f
func CutRules(s Slot) string {
	return fmt.Sprintf(`# Slot %[1]d cut by the abuse detector, nothing but the gate path from %[2]s
flush chain inet %[3]s vm_out
flush chain inet %[3]s vm_in
add rule inet %[3]s vm_out ip daddr %[2]s tcp sport %[4]d ct state established accept
add rule inet %[3]s vm_out counter name %[5]q drop
add rule inet %[3]s vm_in ip saddr %[2]s tcp dport %[4]d accept
add rule inet %[3]s vm_in counter name %[5]q drop
`, s.N, s.H, SlotTable, GatePort, cRest)
}

// writeElements writes a map's elements block and closes the map, a comma after all but the last
func writeElements(b *strings.Builder, n int, line func(i int) string) {
	b.WriteString("\t\telements = {\n")
	for i := range n {
		sep := ","
		if i == n-1 {
			sep = ""
		}
		fmt.Fprintf(b, "\t\t\t%s%s\n", line(i), sep)
	}
	b.WriteString("\t\t}\n\t}\n\n")
}

// HostRules is deploy/host/bugnet_host.nft for maxVMs slots and the VPS at vps
func HostRules(maxVMs int, vps netip.Addr) string {
	var b strings.Builder
	b.WriteString("# The host table of spec 3.7, loaded by nftables.service through " +
		"/etc/nftables.conf\n")
	fmt.Fprintf(&b, `# Every host rule lives in this one table, since a drop in any base chain wins
# bugnet-hostctl allow fills dev_sources, each entry lasting its own timeout or else 24 hours
# netslot.HostRules writes this file for %[1]d slots, and its test keeps the two the same
table inet %[2]s
delete table inet %[2]s
table inet %[2]s {
	set dev_sources {
		type ipv4_addr
		flags timeout
		timeout 24h
	}

	set deny {
		type ipv4_addr
		flags interval
		elements = { 10.0.0.0/8, 100.64.0.0/10, 169.254.0.0/16, 172.16.0.0/12, 192.168.0.0/16,
			     %[3]s }
	}

	# Slot N's veth vh<N> carries only its netns end G(N), the odd address of the N-th /31
	map vh_src {
		type ifname . ipv4_addr : verdict
`, maxVMs, HostTable, hostAddr)
	writeElements(&b, maxVMs, func(n int) string {
		_, g := Addr(n)
		return fmt.Sprintf(`"vh%d" . %s : jump vm_out`, n, g)
	})

	fmt.Fprintf(&b, "\t# Slot N leaves %s from its own %d source ports, so a port in a complaint "+
		"names it\n", hostIface, blockSize(maxVMs))
	b.WriteString("\tmap src_ports {\n\t\ttype ipv4_addr : interval ipv4_addr . inet_service\n" +
		"\t\tflags interval\n")
	writeElements(&b, maxVMs, func(n int) string {
		_, g := Addr(n)
		lo, hi := PortBlock(n, maxVMs)
		return fmt.Sprintf("%s : %s . %d-%d", g, hostAddr, lo, hi)
	})

	b.WriteString("\t# What the host forwards to slot N counts in in_<N>, " +
		"which wakes a paused VM\n")
	for n := range maxVMs {
		fmt.Fprintf(&b, "\tcounter in_%d { }\n", n)
	}
	b.WriteString("\n\tmap vh_in {\n\t\ttype ifname : counter\n")
	writeElements(&b, maxVMs, func(n int) string { return fmt.Sprintf(`"vh%d" : "in_%d"`, n, n) })

	fmt.Fprintf(&b, `	chain input {
		type filter hook input priority filter; policy drop;
		iif "lo" accept
		ct state established,related accept
		ct state invalid drop
		iifname "vh*" counter drop
		tcp dport 22 accept
		ip daddr %[1]s tcp dport { 443, 7443 } ip saddr %[2]s accept
		ip daddr %[1]s tcp dport { 443, 7443 } ip saddr @dev_sources accept
		udp sport 67 udp dport 68 accept
		icmp type echo-request limit rate 10/second burst 20 packets accept
		icmpv6 type { nd-neighbor-solicit, nd-neighbor-advert, nd-router-advert } accept
		counter drop
	}

	chain forward {
		type filter hook forward priority filter; policy drop;
		meta nfproto ipv6 counter drop
		iifname "vh*" oifname "vh*" counter drop
		iifname "%[3]s" oifname "vh*" counter name oifname map @vh_in
		iifname "%[3]s" oifname "vh*" ct state established,related accept
		iifname "vh*" iifname . ip saddr vmap @vh_src
		iifname "vh*" counter drop
		counter drop
	}

	# Every VM's traffic out of %[3]s, capped together at 300 Mbit/s and 60,000 packets a second
	chain vm_out {
		oifname != "%[3]s" counter drop
		limit rate over 60000/second burst 6000 packets counter drop
		limit rate over 37500000 bytes/second burst 3750000 bytes counter drop
		ct state established,related accept
		ct state != new counter drop
		ip daddr @deny counter drop
		ip daddr { 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24 } counter drop
		tcp dport { 25, 465, 587 } counter reject with tcp reset
		accept
	}

	chain postrouting {
		type nat hook postrouting priority srcnat; policy accept;
		oifname "%[3]s" meta l4proto { tcp, udp } snat ip to ip saddr map @src_ports
		oifname "%[3]s" ip saddr %[4]s snat ip to %[1]s
	}
}
`, hostAddr, vps, hostIface, slotPrefix)
	return b.String()
}

// Hash is the SHA-256 of a listing as check-host.sh takes it, trailing newlines cut to one
func Hash(listing string) string {
	sum := sha256.Sum256([]byte(strings.TrimRight(listing, "\n") + "\n"))
	return hex.EncodeToString(sum[:])
}
