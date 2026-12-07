//go:build linux

package netslot

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// The resolver the live tests reach through a slot, over UDP and TCP 53
const liveResolver = "51.159.69.156"

// stageDeploy is deploy/host as host-test.sh ships it beside the package's folder
const stageDeploy = "../deploy-host"

func live(t *testing.T) {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
}

func randHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func ipRun(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command(ipBin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("ip %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// nftIn runs nft with its arguments inside a netns
func nftIn(t *testing.T, ns string, args ...string) string {
	t.Helper()
	var out []byte
	err := inNetns(ns, func() error {
		var err error
		out, err = exec.Command(nftBin, args...).CombinedOutput()
		return err
	})
	if err != nil {
		t.Fatalf("nft %s in %s: %v: %s", strings.Join(args, " "), ns, err, out)
	}
	return string(out)
}

// procIn reads a /proc/sys file as a thread in the netns sees it
func procIn(t *testing.T, ns, path string) string {
	t.Helper()
	var b []byte
	err := inNetns(ns, func() error {
		var err error
		b, err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func writeIn(t *testing.T, ns string, kv map[string]string) {
	t.Helper()
	if err := inNetns(ns, func() error { return writeSysctls(kv) }); err != nil {
		t.Fatal(err)
	}
}

// scratchNS makes an empty netns of the test's own, deleted after the test
func scratchNS(t *testing.T) string {
	t.Helper()
	ns := "bntest-" + randHex(t, 4)
	ipRun(t, "netns", "add", ns)
	t.Cleanup(func() { _ = exec.Command(ipBin, "netns", "del", ns).Run() })
	return ns
}

// loadIn loads a ruleset into a netns
func loadIn(t *testing.T, ns, ruleset string) {
	t.Helper()
	err := inNetns(ns, func() error { return load(ruleset) })
	if err != nil {
		t.Fatal(err)
	}
}

// liveSlot is slot n of 512 with its jail uid, refused while anything of slot n exists
func liveSlot(t *testing.T, n int) Slot {
	t.Helper()
	s := New(n, 512)
	s.UID = 200000 + n
	if exists("/run/netns/"+s.NS) || exists("/sys/class/net/"+s.HostVeth) {
		t.Fatalf("slot %d is in use, %s or %s exists", n, s.NS, s.HostVeth)
	}
	return s
}

func gone(t *testing.T, s Slot) {
	t.Helper()
	if exists("/run/netns/"+s.NS) || exists("/sys/class/net/"+s.HostVeth) {
		t.Errorf("slot %d left %s or %s behind", s.N, s.NS, s.HostVeth)
	}
}

// livePolicy is the production policy with the mining list setup-host.sh installed
func livePolicy(t *testing.T) Policy {
	t.Helper()
	mining, err := ReadMiningPools("/etc/bugnet-host/mining-pools.txt")
	if err != nil {
		t.Fatal(err)
	}
	if len(mining) == 0 {
		t.Fatal("the installed mining list is empty")
	}
	p := testPolicy()
	p.MiningSet = mining
	return p
}

// setupSlot sets up a live slot and tears it down after the test, checking nothing is left
func setupSlot(t *testing.T, n int, p Policy) Slot {
	t.Helper()
	s := liveSlot(t, n)
	if err := Setup(s, p); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Teardown(s); err != nil {
			t.Errorf("teardown of slot %d: %v", s.N, err)
		}
		if err := Teardown(s); err != nil {
			t.Errorf("a second teardown of slot %d: %v", s.N, err)
		}
		gone(t, s)
	})
	return s
}

// requireHostTable fails unless the live host table is the one HostRules writes (S3)
func requireHostTable(t *testing.T) {
	t.Helper()
	got, err := HostHash()
	if err != nil {
		t.Fatal(err)
	}
	want, err := HostRulesHash(HostRules(512, vps))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("the live host table lists %s, HostRules lists %s, reload it first (S3)", got,
			want)
	}
}

// attachGuest puts a guest netns where the VM would be, a veth named tap0 for the slot's tap
// The slot's rules load again, since the guard chain's hook went with the old tap0
func attachGuest(t *testing.T, s Slot, p Policy) string {
	t.Helper()
	g := fmt.Sprintf("bngst%d", s.N)
	if exists("/run/netns/" + g) {
		t.Fatalf("%s exists", g)
	}
	ipRun(t, "-n", s.NS, "link", "del", vmm.TapName)
	ipRun(t, "netns", "add", g)
	t.Cleanup(func() { _ = exec.Command(ipBin, "netns", "del", g).Run() })
	writeIn(t, g, map[string]string{
		"/proc/sys/net/ipv6/conf/all/disable_ipv6":     "1",
		"/proc/sys/net/ipv6/conf/default/disable_ipv6": "1",
	})
	ipRun(t, "-n", s.NS, "link", "add", vmm.TapName, "type", "veth", "peer", "name", "eth0",
		"netns", g)
	writeIn(t, s.NS, map[string]string{
		"/proc/sys/net/ipv4/conf/" + vmm.TapName + "/rp_filter":    "1",
		"/proc/sys/net/ipv6/conf/" + vmm.TapName + "/disable_ipv6": "1",
	})
	ipRun(t, "-n", s.NS, "link", "set", "dev", vmm.TapName, "address", TapMAC)
	ipRun(t, "-n", s.NS, "addr", "add", vmm.HostAddr+"/30", "dev", vmm.TapName)
	ipRun(t, "-n", s.NS, "link", "set", "dev", vmm.TapName, "up")
	ipRun(t, "-n", g, "link", "set", "dev", "lo", "up")
	ipRun(t, "-n", g, "link", "set", "dev", "eth0", "address", strings.ToLower(vmm.GuestMAC))
	ipRun(t, "-n", g, "addr", "add", vmm.GuestAddr+"/30", "dev", "eth0")
	ipRun(t, "-n", g, "link", "set", "dev", "eth0", "up")
	ipRun(t, "-n", g, "route", "add", "default", "via", vmm.HostAddr)
	loadIn(t, s.NS, SlotRules(s, p))
	if h, err := SlotHash(s); err != nil {
		t.Fatal(err)
	} else if want, err := slotRulesHash(SlotRules(s, p)); err != nil || h != want {
		t.Fatalf("slot %d with its guest lists %s, its rules %s (%v)", s.N, h, want, err)
	}
	return g
}

// dialIn dials from inside a netns, the socket staying there after the call
func dialIn(ns, network, addr string, wait time.Duration) (net.Conn, error) {
	var c net.Conn
	err := inNetns(ns, func() error {
		var err error
		c, err = net.DialTimeout(network, addr, wait)
		return err
	})
	return c, err
}

// dnsQuery asks for example.com's A record with the given id
func dnsQuery(id uint16) []byte {
	q := []byte{byte(id >> 8), byte(id), 0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0}
	for _, label := range []string{"example", "com"} {
		q = append(q, byte(len(label)))
		q = append(q, label...)
	}
	return append(q, 0, 0, 1, 0, 1)
}

// askDNS sends one query over UDP from the netns and waits for its one answer packet
func askDNS(ns string, id uint16) error {
	c, err := dialIn(ns, "udp", liveResolver+":53", 3*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Write(dnsQuery(id)); err != nil {
		return err
	}
	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	b := make([]byte, 1500)
	n, err := c.Read(b)
	if err != nil {
		return err
	}
	if n < 12 || b[0] != byte(id>>8) || b[1] != byte(id) {
		return fmt.Errorf("an answer of %d bytes for another query", n)
	}
	return nil
}

// askTCP sends one length-prefixed query over an open TCP connection and reads its answer
func askTCP(c net.Conn, id uint16) error {
	q := dnsQuery(id)
	if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	if _, err := c.Write(append([]byte{byte(len(q) >> 8), byte(len(q))}, q...)); err != nil {
		return err
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(c, head); err != nil {
		return err
	}
	if head[2] != byte(id>>8) || head[3] != byte(id) {
		return fmt.Errorf("an answer for another query")
	}
	return nil
}

func read(t *testing.T, s Slot) Counters {
	t.Helper()
	c, err := Read(s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSetupReadsBackHash(t *testing.T) {
	live(t)
	p := livePolicy(t)
	s := liveSlot(t, 509)
	afterLoad = func() error {
		return exec.Command(nftBin, "add", "rule", "inet", SlotTable, "vm_out", "accept").Run()
	}
	t.Cleanup(func() { afterLoad = func() error { return nil } })
	err := Setup(s, p)
	if err == nil {
		_ = Teardown(s)
		t.Fatal("a slot whose loaded table differs from its rules is kept")
	}
	t.Logf("Setup refused: %v", err)
	gone(t, s)

	afterLoad = func() error { return nil }
	s = setupSlot(t, 509, p)
	got, err := SlotHash(s)
	if err != nil {
		t.Fatal(err)
	}
	want, err := slotRulesHash(SlotRules(s, p))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("slot 509 lists %s, its rules list %s in a scratch netns", got, want)
	}
}

func TestRPFilterStrict(t *testing.T) {
	live(t)
	s := setupSlot(t, 509, livePolicy(t))
	for _, iface := range []string{vmm.TapName, s.NSVeth, "all", "default"} {
		path := "/proc/sys/net/ipv4/conf/" + iface + "/rp_filter"
		if got := procIn(t, s.NS, path); got != "1" {
			t.Errorf("%s in %s is %s, want 1", path, s.NS, got)
		}
	}
	b, err := os.ReadFile("/proc/sys/net/ipv4/conf/" + s.HostVeth + "/rp_filter")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(b)); got != "1" {
		t.Errorf("rp_filter of %s is %s, want 1", s.HostVeth, got)
	}
	if got := procIn(t, s.NS, "/proc/sys/net/ipv4/ip_forward"); got != "1" {
		t.Errorf("ip_forward in %s is %s", s.NS, got)
	}
}

func TestNoIPv6OnTap(t *testing.T) {
	live(t)
	s := setupSlot(t, 509, livePolicy(t))
	for _, iface := range []string{vmm.TapName, s.NSVeth, "all", "default"} {
		path := "/proc/sys/net/ipv6/conf/" + iface + "/disable_ipv6"
		if got := procIn(t, s.NS, path); got != "1" {
			t.Errorf("%s in %s is %s, want 1", path, s.NS, got)
		}
	}
	b, err := os.ReadFile("/proc/sys/net/ipv6/conf/" + s.HostVeth + "/disable_ipv6")
	if err != nil || strings.TrimSpace(string(b)) != "1" {
		t.Errorf("IPv6 on %s: %q %v", s.HostVeth, b, err)
	}
	if out := ipRun(t, "-n", s.NS, "-6", "addr", "show"); strings.TrimSpace(out) != "" {
		t.Errorf("%s holds IPv6 addresses:\n%s", s.NS, out)
	}
	if out := ipRun(t, "-6", "addr", "show", "dev", s.HostVeth); strings.TrimSpace(out) != "" {
		t.Errorf("%s holds IPv6 addresses:\n%s", s.HostVeth, out)
	}
	mac := ipRun(t, "-n", s.NS, "link", "show", "dev", vmm.TapName)
	if !strings.Contains(mac, "link/ether "+TapMAC+" ") {
		t.Errorf("tap0 is not at the fixed MAC %s:\n%s", TapMAC, mac)
	}
	if !strings.Contains(ipRun(t, "-n", s.NS, "-d", "link", "show", "dev", vmm.TapName),
		fmt.Sprintf("user %d group %d", s.UID, s.UID)) {
		t.Errorf("tap0 is not owned by the jail uid %d", s.UID)
	}
}

func TestHostHashIgnoresDevSources(t *testing.T) {
	live(t)
	ns := scratchNS(t)
	loadIn(t, ns, HostRules(512, vps))
	h0, err := hostHash(ns)
	if err != nil {
		t.Fatal(err)
	}
	nftIn(t, ns, "add", "element", "inet", HostTable, "dev_sources",
		"{ 192.0.2.10 timeout 2s }")
	if !strings.Contains(nftIn(t, ns, "list", "set", "inet", HostTable, "dev_sources"),
		"192.0.2.10") {
		t.Fatal("the allow entry is not in dev_sources")
	}
	if h, err := hostHash(ns); err != nil || h != h0 {
		t.Errorf("an allow entry moves the hash from %s to %s (%v)", h0, h, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for strings.Contains(nftIn(t, ns, "list", "set", "inet", HostTable, "dev_sources"),
		"192.0.2.10") {
		if time.Now().After(deadline) {
			t.Fatal("the 2s allow entry did not expire in 10s")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if h, err := hostHash(ns); err != nil || h != h0 {
		t.Errorf("an expired allow entry moves the hash from %s to %s (%v)", h0, h, err)
	}

	nftIn(t, ns, "delete", "element", "inet", HostTable, "vh_src", `{ "vh5" . 10.12.0.11 }`)
	nftIn(t, ns, "add", "element", "inet", HostTable, "vh_src",
		`{ "vh5" . 10.12.0.99 : jump vm_out }`)
	h1, err := hostHash(ns)
	if err != nil || h1 == h0 {
		t.Errorf("a changed vh_src element leaves the hash at %s (%v)", h1, err)
	}
	nftIn(t, ns, "delete", "element", "inet", HostTable, "src_ports", "{ 10.12.0.1 }")
	if h2, err := hostHash(ns); err != nil || h2 == h1 {
		t.Errorf("a removed src_ports element leaves the hash at %s (%v)", h2, err)
	}
}

// TestHostHashAgreesWithCheckHost runs check-host.sh's host-table item and HostHash on one table
func TestHostHashAgreesWithCheckHost(t *testing.T) {
	live(t)
	script := filepath.Join(stageDeploy, "check-host.sh")
	shipped, err := os.ReadFile(filepath.Join(stageDeploy, "bugnet_host.nft"))
	if err != nil {
		t.Fatalf("host-test.sh ships deploy/host beside the package: %v", err)
	}
	if string(shipped) != HostRules(512, vps) {
		t.Fatal("the shipped bugnet_host.nft is not what HostRules writes")
	}
	root := t.TempDir()
	nftdir := filepath.Join(root, "etc/bugnet-host/nftables")
	if err := os.MkdirAll(nftdir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nftdir, "bugnet_host.nft"), shipped, 0o644); err != nil {
		t.Fatal(err)
	}
	conf := fmt.Sprintf("#!/usr/sbin/nft -f\ninclude %q\n", filepath.Join(nftdir,
		"bugnet_host.nft"))
	err = os.WriteFile(filepath.Join(root, "etc/nftables.conf"), []byte(conf), 0o644)
	if err != nil {
		t.Fatal(err)
	}
	ns := scratchNS(t)
	loadIn(t, ns, string(shipped))
	check := func() (string, error) {
		cmd := exec.Command(ipBin, "netns", "exec", ns, "/bin/bash", script, "host-table")
		cmd.Env = append(os.Environ(), "BUGNET_HOST_ROOT="+root)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	good, err := hostHash(ns)
	if err != nil {
		t.Fatal(err)
	}
	if ref, err := HostRulesHash(string(shipped)); err != nil || ref != good {
		t.Errorf("the shipped rules list %s in a scratch netns, the loaded table %s (%v)", ref,
			good, err)
	}
	out, err := check()
	if err != nil || out != "ok host-table: sha256 "+good {
		t.Errorf("check-host.sh on a good table says %q (%v), HostHash %s", out, err, good)
	}

	nftIn(t, ns, "add", "element", "inet", HostTable, "deny", "{ 192.0.2.77 }")
	changed, err := hostHash(ns)
	if err != nil || changed == good {
		t.Fatalf("a changed deny set leaves HostHash at %s (%v)", changed, err)
	}
	out, err = check()
	want := fmt.Sprintf("fail host-table: live %s, the shipped rules list %s", changed, good)
	if err == nil || out != want {
		t.Errorf("check-host.sh on a changed table says %q (%v), want %q", out, err, want)
	}
}

func TestSlotHashIgnoresDestinations(t *testing.T) {
	live(t)
	s := setupSlot(t, 509, livePolicy(t))
	h0, err := SlotHash(s)
	if err != nil {
		t.Fatal(err)
	}
	nftIn(t, s.NS, "add", "element", "inet", SlotTable, "seen", "{ 192.0.2.1, 192.0.2.2 }")
	if h, err := SlotHash(s); err != nil || h != h0 {
		t.Errorf("new destinations move the slot hash from %s to %s (%v)", h0, h, err)
	}
	if c := read(t, s); c.Distinct5m != 2 || len(c.Top) != 2 {
		t.Errorf("two destinations read %+v", c)
	}
	nftIn(t, s.NS, "add", "element", "inet", SlotTable, "mining", "{ 192.0.2.99 }")
	h1, err := SlotHash(s)
	if err != nil || h1 == h0 {
		t.Errorf("a changed mining set leaves the slot hash at %s (%v)", h1, err)
	}
	ipRun(t, "-n", s.NS, "link", "del", vmm.TapName)
	if h, err := SlotHash(s); err != nil || h == h1 {
		t.Errorf("a slot without the tap its guard hooks still hashes %s (%v)", h, err)
	}
}

func TestSynUnanswered(t *testing.T) {
	live(t)
	requireHostTable(t)
	p := livePolicy(t)
	s := setupSlot(t, 510, p)
	g := attachGuest(t, s, p)
	before := read(t, s)

	var wg sync.WaitGroup
	errs := make(chan error, 30)
	for range 30 {
		wg.Go(func() {
			c, err := dialIn(g, "tcp", "192.0.2.1:80", 700*time.Millisecond)
			if err == nil {
				_ = c.Close()
				errs <- errors.New("a documentation address answered")
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	mid := read(t, s)
	if d := mid.SynOut - before.SynOut; d != 30 {
		t.Errorf("30 SYNs to 192.0.2.1 read SynOut %d", d)
	}
	if d := mid.SynAckIn - before.SynAckIn; d != 0 {
		t.Errorf("30 unanswered SYNs read SynAckIn %d", d)
	}
	if !contains(mid.Top, "192.0.2.1") || mid.Distinct5m < 1 {
		t.Errorf("192.0.2.1 is not among the destinations: %+v", mid)
	}

	for i := range 30 {
		c, err := dialIn(g, "tcp", liveResolver+":53", 3*time.Second)
		if err != nil {
			t.Fatalf("connect %d to %s:53: %v", i, liveResolver, err)
		}
		_ = c.Close()
	}
	after := read(t, s)
	if d := after.SynOut - mid.SynOut; d != 30 {
		t.Errorf("30 answered connects read SynOut %d", d)
	}
	if d := after.SynAckIn - mid.SynAckIn; d != 30 {
		t.Errorf("30 answered connects read SynAckIn %d", d)
	}
	t.Logf("counters after %+v", after)

	// the kernel sends the SYN again after 1s and 3s, and an attempt still counts once
	if c, err := dialIn(g, "tcp", "192.0.2.2:80", 3500*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("a documentation address answered")
	}
	retried := read(t, s)
	if d := retried.SynOut - after.SynOut; d != 1 {
		t.Errorf("one attempt sent three times reads SynOut %d", d)
	}
	if d := retried.PktsOut - after.PktsOut; d < 3 {
		t.Errorf("the retried SYNs did not pass the slot, %d packets out", d)
	}
}

// TestDropsCounted sends what each drop rule is for and reads each counter move by one
func TestDropsCounted(t *testing.T) {
	live(t)
	p := livePolicy(t)
	s := setupSlot(t, 510, p)
	g := attachGuest(t, s, p)
	c0 := read(t, s)
	if c, err := dialIn(g, "tcp", "10.0.0.1:80", 500*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("a deny range answered")
	}
	if c, err := dialIn(g, "tcp", "192.0.2.1:25", 2*time.Second); err == nil {
		_ = c.Close()
		t.Fatal("a mail port answered")
	} else if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("a mail port is not refused at once: %v", err)
	}
	pool := netip.AddrPortFrom(p.MiningSet[0].Addr(), 3333).String()
	if c, err := dialIn(g, "tcp", pool, 500*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("a mining pool answered")
	}
	c1 := read(t, s)
	if c1.Deny-c0.Deny != 1 || c1.Mail-c0.Mail != 1 || c1.Mining-c0.Mining != 1 {
		t.Errorf("deny, mail and mining moved %d %d %d, want 1 each", c1.Deny-c0.Deny,
			c1.Mail-c0.Mail, c1.Mining-c0.Mining)
	}

	ipRun(t, "-n", g, "addr", "add", "169.254.0.25/30", "dev", "eth0")
	err := inNetns(g, func() error {
		d := net.Dialer{LocalAddr: &net.UDPAddr{IP: net.ParseIP("169.254.0.25")}}
		c, err := d.Dial("udp", liveResolver+":53")
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		_, err = c.Write(dnsQuery(0x5400))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	ipRun(t, "-n", g, "link", "set", "dev", "eth0", "address", "06:00:ac:10:00:09")
	if err := askDNS(g, 0x5401); err == nil {
		t.Error("an answer reached a guest sending from another MAC")
	}
	ipRun(t, "-n", g, "link", "set", "dev", "eth0", "address", strings.ToLower(vmm.GuestMAC))
	writeIn(t, g, map[string]string{"/proc/sys/net/ipv6/conf/eth0/disable_ipv6": "0"})
	deadline := time.Now().Add(5 * time.Second)
	c2 := read(t, s)
	for c2.NonIP == c1.NonIP && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
		c2 = read(t, s)
	}
	if c2.Forged-c1.Forged != 2 {
		t.Errorf("a forged source and a forged MAC read Forged %d, want 2", c2.Forged-c1.Forged)
	}
	if c2.NonIP == c1.NonIP {
		t.Error("the guest's IPv6 frames are not counted")
	}
	if err := askDNS(g, 0x5402); err != nil {
		t.Errorf("the guest at its own address and MAC: %v", err)
	}
	t.Logf("counters %+v", c2)
}

func contains(as []netip.Addr, s string) bool {
	for _, a := range as {
		if a.String() == s {
			return true
		}
	}
	return false
}

func TestReadInbound(t *testing.T) {
	live(t)
	requireHostTable(t)
	p := livePolicy(t)
	a, b := setupSlot(t, 510, p), setupSlot(t, 511, p)
	ga, gb := attachGuest(t, a, p), attachGuest(t, b, p)
	before, err := ReadInbound()
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 512 {
		t.Fatalf("ReadInbound reads %d slots, want 512", len(before))
	}
	for i := range 3 {
		if err := askDNS(ga, uint16(0x5100+i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		if err := askDNS(gb, uint16(0x5200+i)); err != nil {
			t.Fatal(err)
		}
	}
	after, err := ReadInbound()
	if err != nil {
		t.Fatal(err)
	}
	for n, v := range after {
		want := before[n]
		switch n {
		case a.N:
			want += 3
		case b.N:
			want += 5
		}
		if v != want {
			t.Errorf("in_%d reads %d, want %d", n, v, want)
		}
	}
}

func TestCutRulesLoad(t *testing.T) {
	live(t)
	requireHostTable(t)
	p := livePolicy(t)
	s := setupSlot(t, 510, p)
	g := attachGuest(t, s, p)
	var ln net.Listener
	if err := inNetns(g, func() error {
		var err error
		ln, err = net.Listen("tcp4", fmt.Sprintf("%s:%d", vmm.GuestAddr, GatePort))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("gate\n"))
			_ = c.Close()
		}
	}()
	gate := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp4",
			netip.AddrPortFrom(s.G, GatePort).String())
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		b := make([]byte, 5)
		if _, err := c.Read(b); err != nil || !bytes.Equal(b, []byte("gate\n")) {
			return fmt.Errorf("the gate answered %q: %v", b, err)
		}
		return nil
	}
	if err := gate(); err != nil {
		t.Fatalf("the gate path before the cut: %v", err)
	}
	if err := askDNS(g, 0x5300); err != nil {
		t.Fatalf("DNS before the cut: %v", err)
	}
	keep, err := dialIn(g, "tcp", liveResolver+":53", 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = keep.Close() }()
	if err := askTCP(keep, 0x5302); err != nil {
		t.Fatalf("DNS over an established connection before the cut: %v", err)
	}

	loadIn(t, s.NS, CutRules(s))
	if err := askDNS(g, 0x5301); err == nil {
		t.Error("DNS still answers after the cut")
	}
	if c, err := dialIn(g, "tcp", liveResolver+":53", time.Second); err == nil {
		_ = c.Close()
		t.Error("a new connection leaves after the cut")
	}
	if err := askTCP(keep, 0x5303); err == nil {
		t.Error("an established connection still gets answers after the cut")
	}
	if err := gate(); err != nil {
		t.Errorf("the gate path after the cut: %v", err)
	}
	if c := read(t, s); c.Refused == 0 {
		t.Errorf("the cut drops nothing it counts: %+v", c)
	}
}

func TestTeardownFlushesConntrack(t *testing.T) {
	live(t)
	requireHostTable(t)
	p := livePolicy(t)
	s := setupSlot(t, 509, p)
	g := attachGuest(t, s, p)
	for i := range 3 {
		if err := askDNS(g, uint16(0x5400+i)); err != nil {
			t.Fatal(err)
		}
	}
	n, err := countConntrack(s.H, s.G)
	if err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatal("the guest's DNS left no host conntrack entry for its slot, so nothing is proved")
	}
	if err := Teardown(s); err != nil {
		t.Fatal(err)
	}
	if left, err := countConntrack(s.H, s.G); err != nil || left != 0 {
		t.Errorf("%d of %d host entries for slot %d outlive its teardown: %v", left, n, s.N, err)
	}
}
