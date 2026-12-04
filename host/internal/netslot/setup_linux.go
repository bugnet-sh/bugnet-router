package netslot

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// The tools a slot is built with, each from Ubuntu's own packages
const (
	ipBin  = "/usr/sbin/ip"
	nftBin = "/usr/sbin/nft"
)

// netnsDir holds the named netns files ip netns makes
const netnsDir = "/run/netns"

// toolWait bounds one run of ip or nft
const toolWait = 30 * time.Second

// afterLoad runs inside the slot's netns between the load and the read-back, a live test's seam
var afterLoad = func() error { return nil }

// tool runs a command with stdin and returns its stdout, an error carries what it printed
func tool(stdin, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), toolWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	var out, errOut bytes.Buffer
	cmd.Stdin = strings.NewReader(stdin)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", filepath.Base(name), strings.Join(args, " "), err,
			strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// inNetns runs fn on a thread of its own inside the named netns, so what fn starts is there too
func inNetns(ns string, fn func() error) error {
	if ns == "" || ns == "." || ns == ".." || strings.ContainsRune(ns, '/') {
		return fmt.Errorf("netslot: %q is not a netns name", ns)
	}
	f, err := os.Open(filepath.Join(netnsDir, ns))
	if err != nil {
		return fmt.Errorf("netslot: netns %s: %w", ns, err)
	}
	defer func() { _ = f.Close() }()
	done := make(chan error, 1)
	go func() {
		// The thread stays locked, so the runtime ends it with this goroutine and reuses nothing
		runtime.LockOSThread()
		if err := unix.Setns(int(f.Fd()), unix.CLONE_NEWNET); err != nil {
			done <- fmt.Errorf("netslot: enter netns %s: %w", ns, err)
			return
		}
		done <- fn()
	}()
	return <-done
}

// writeSysctls writes each /proc/sys file as the calling thread's netns has it, in path order
func writeSysctls(kv map[string]string) error {
	keys := make([]string, 0, len(kv))
	for k := range kv {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := os.WriteFile(k, []byte(kv[k]), 0o644); err != nil {
			return fmt.Errorf("netslot: %w", err)
		}
	}
	return nil
}

// load loads a ruleset into the calling thread's netns in one nft transaction
func load(ruleset string) error {
	_, err := tool(ruleset, nftBin, "-f", "/dev/stdin")
	return err
}

// listing lists a table as check-host.sh does, its rules terse and then each static set in full
func listing(table, timed string) (string, error) {
	terse, err := tool("", nftBin, "-s", "-t", "list", "table", "inet", table)
	if err != nil {
		return "", err
	}
	var sets []string
	for _, d := range tableSets(terse, timed) {
		out, err := tool("", nftBin, "-s", "list", d.kind, "inet", table, d.name)
		if err != nil {
			return "", err
		}
		sets = append(sets, out)
	}
	return assemble(terse, sets), nil
}

// hostHash hashes the host table of a netns, the process's own when ns is empty
func hostHash(ns string) (string, error) {
	var l string
	list := func() error {
		var err error
		l, err = listing(HostTable, devSources)
		return err
	}
	var err error
	if ns == "" {
		err = list()
	} else {
		err = inNetns(ns, list)
	}
	if err != nil {
		return "", fmt.Errorf("netslot: list the host table: %w", err)
	}
	return Hash(l), nil
}

// HostHash hashes `nft -s -t list table inet bugnet_host` with each static set and map's own list
// Set contents come only from `nft -s list` by name, never from the timed dev_sources set
func HostHash() (string, error) {
	return hostHash("")
}

// SlotHash does the same for a slot's table, leaving out its timed destination set
func SlotHash(s Slot) (string, error) {
	if err := s.checkNames(); err != nil {
		return "", err
	}
	var l string
	err := inNetns(s.NS, func() error {
		var err error
		l, err = listing(SlotTable, seenSet)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("netslot: list slot %d's table: %w", s.N, err)
	}
	return Hash(l), nil
}

// HostRulesHash is what HostHash reads once a host ruleset is loaded, from a scratch netns (S18)
func HostRulesHash(ruleset string) (string, error) {
	return scratchHash(ruleset, HostTable, devSources, "")
}

// slotRulesHash is what SlotHash reads once a slot ruleset is loaded, from a scratch netns
// The guard chain hooks tap0, so a dummy tap0 stands in for it there
func slotRulesHash(ruleset string) (string, error) {
	return scratchHash(ruleset, SlotTable, seenSet, vmm.TapName)
}

// scratchHash loads a ruleset into a netns of its own and hashes one table as listed there
func scratchHash(ruleset, table, timed, device string) (string, error) {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	ns := "bnscratch-" + hex.EncodeToString(b)
	if _, err := tool("", ipBin, "netns", "add", ns); err != nil {
		return "", fmt.Errorf("netslot: %w", err)
	}
	defer func() { _, _ = tool("", ipBin, "netns", "del", ns) }()
	if device != "" {
		if _, err := tool("", ipBin, "-n", ns, "link", "add", device, "type", "dummy"); err != nil {
			return "", fmt.Errorf("netslot: %w", err)
		}
	}
	var l string
	err := inNetns(ns, func() error {
		if err := load(ruleset); err != nil {
			return err
		}
		var err error
		l, err = listing(table, timed)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("netslot: the rules in a scratch netns: %w", err)
	}
	return Hash(l), nil
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// Setup builds slot s for policy p, its netns, veth, tap0, sysctls, table and read-back hash
// A slot whose loaded table does not list as its rules do in a scratch netns is torn down
func Setup(s Slot, p Policy) error {
	if err := s.check(); err != nil {
		return err
	}
	if err := p.check(); err != nil {
		return err
	}
	if exists(filepath.Join(netnsDir, s.NS)) || exists("/sys/class/net/"+s.HostVeth) {
		return fmt.Errorf("netslot: slot %d is in use, %s or %s exists", s.N, s.NS, s.HostVeth)
	}
	rules := SlotRules(s, p)
	want, err := slotRulesHash(rules)
	if err != nil {
		return fmt.Errorf("netslot: slot %d: %w", s.N, err)
	}
	got, err := build(s, rules)
	if err == nil && got != want {
		err = fmt.Errorf("netslot: slot %d's table lists %s, its rules list %s", s.N, got, want)
	}
	if err != nil {
		if terr := Teardown(s); terr != nil {
			err = errors.Join(err, terr)
		}
		return err
	}
	return nil
}

// build makes the slot's links and loads its rules, returning the hash of what it loaded
func build(s Slot, rules string) (string, error) {
	if _, err := tool("", ipBin, "netns", "add", s.NS); err != nil {
		return "", err
	}
	// A new netns takes the kernel's defaults, not the host's, so its links inherit these
	err := inNetns(s.NS, func() error {
		return writeSysctls(map[string]string{
			"/proc/sys/net/ipv6/conf/all/disable_ipv6":     "1",
			"/proc/sys/net/ipv6/conf/default/disable_ipv6": "1",
			"/proc/sys/net/ipv4/ip_forward":                "1",
			"/proc/sys/net/ipv4/conf/all/rp_filter":        "1",
			"/proc/sys/net/ipv4/conf/default/rp_filter":    "1",
		})
	})
	if err != nil {
		return "", err
	}
	if _, err := tool("", ipBin, "link", "add", s.HostVeth, "type", "veth", "peer", "name",
		s.NSVeth, "netns", s.NS); err != nil {
		return "", err
	}
	err = writeSysctls(map[string]string{
		"/proc/sys/net/ipv6/conf/" + s.HostVeth + "/disable_ipv6": "1",
		"/proc/sys/net/ipv4/conf/" + s.HostVeth + "/rp_filter":    "1",
	})
	if err != nil {
		return "", err
	}
	host := fmt.Sprintf("addr add %s/31 dev %s\nlink set dev %[2]s up\n", s.H, s.HostVeth)
	if _, err := tool(host, ipBin, "-batch", "-"); err != nil {
		return "", err
	}
	tap := vmm.TapName
	inside := strings.Join([]string{
		"link set dev lo up",
		fmt.Sprintf("tuntap add dev %s mode tap user %d group %d", tap, s.UID, s.UID),
		fmt.Sprintf("link set dev %s address %s", tap, TapMAC),
		fmt.Sprintf("addr add %s/30 dev %s", vmm.HostAddr, tap),
		fmt.Sprintf("addr add %s/31 dev %s", s.G, s.NSVeth),
		fmt.Sprintf("link set dev %s up", s.NSVeth),
		fmt.Sprintf("link set dev %s up", tap),
		fmt.Sprintf("route add default via %s dev %s", s.H, s.NSVeth),
	}, "\n") + "\n"
	if _, err := tool(inside, ipBin, "-n", s.NS, "-batch", "-"); err != nil {
		return "", err
	}
	var got string
	err = inNetns(s.NS, func() error {
		err := writeSysctls(map[string]string{
			"/proc/sys/net/ipv4/conf/" + tap + "/rp_filter":         "1",
			"/proc/sys/net/ipv4/conf/" + s.NSVeth + "/rp_filter":    "1",
			"/proc/sys/net/ipv6/conf/" + tap + "/disable_ipv6":      "1",
			"/proc/sys/net/ipv6/conf/" + s.NSVeth + "/disable_ipv6": "1",
		})
		if err != nil {
			return err
		}
		if err := load(rules); err != nil {
			return err
		}
		if err := afterLoad(); err != nil {
			return err
		}
		l, err := listing(SlotTable, seenSet)
		got = Hash(l)
		return err
	})
	return got, err
}

// Teardown removes slot s's veth pair and netns, and leaves alone what is already gone
func Teardown(s Slot) error {
	if err := s.checkNames(); err != nil {
		return err
	}
	var errs []error
	// Deleting the host end removes the pair now, while a netns goes away in the background
	if exists("/sys/class/net/" + s.HostVeth) {
		if _, err := tool("", ipBin, "link", "del", "dev", s.HostVeth); err != nil {
			errs = append(errs, err)
		}
	}
	if exists(filepath.Join(netnsDir, s.NS)) {
		if _, err := tool("", ipBin, "netns", "del", s.NS); err != nil {
			errs = append(errs, err)
		}
	}
	// The host's own entries for the slot's addresses outlive the netns, so a reused slot
	// would get the last VM's flows, which go too (R28)
	if _, err := flushConntrack(s.H, s.G); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("netslot: tear down slot %d: %w", s.N, err)
	}
	return nil
}

// Cut loads CutRules over slot s's table, leaving the VM the gate path alone (spec 3.13)
func Cut(s Slot) error {
	if err := s.checkNames(); err != nil {
		return err
	}
	return inNetns(s.NS, func() error { return load(CutRules(s)) })
}

// AllowDev adds a dev_sources entry to the host table, which nft drops at its timeout
func AllowDev(a netip.Addr, ttl time.Duration) error {
	if !a.Is4() || a.IsUnspecified() || ttl < time.Second {
		return fmt.Errorf("netslot: a dev source %s for %v", a, ttl)
	}
	_, err := tool("", nftBin, "add", "element", "inet", HostTable, devSources,
		fmt.Sprintf("{ %s timeout %ds }", a, int64(ttl/time.Second)))
	return err
}
