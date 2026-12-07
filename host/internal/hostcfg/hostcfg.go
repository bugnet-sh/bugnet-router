// Package hostcfg loads /etc/bugnet-host/host.toml, the self host daemon's settings (spec 3.12)
// Load checks every key and refuses the whole file on the first bad one, naming that key
package hostcfg

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

// Source ports PortFirst to 65535 are split into one block per slot (spec 3.7)
const (
	PortFirst    = 10000
	PortSpan     = 55536
	MinPortBlock = 16
)

// The two From values that are not an address
const (
	FromDevSources = "dev_sources"
	FromLocal      = "local"
)

// maxFileBytes bounds what Load reads
const maxFileBytes = 64 << 10

// Config is the whole of host.toml
type Config struct {
	APIAddr, RelayAddr string
	Identities         []Identity
	Sizes              []Size
	Admission          Admission
	Network            Network
	IO                 IO
	Detector           Detector
	Window             Window
	Lab                Lab
	Pool               Pool
	Firecracker        Firecracker
	Relay              Relay
	Tombstone          time.Duration
	MaxStreams         uint32
}

// Identity is one client certificate, bound to its deployment and to where it may call from
type Identity struct {
	Name, Deployment, CertSHA256, From string // From is an IP, "dev_sources" or "local"
	MaxVMs                             int
}

// Size is one size sold on self
type Size struct {
	Name                     string
	VCPU, MemoryMiB, DiskGiB int
}

// Admission is spec 3.10 at decision 12.2 c, with the overhead of ruling R9
type Admission struct {
	Memory                           string
	ShareTemplate                    bool
	StartLinePercent                 int
	StartChargeMiB, ReclaimBelowMiB  int64
	CPUBusyPercent, CPUClearPercent  float64
	CPUHold, IdleAfter, IdleTick     time.Duration
	IdleTickRun, BalloonWait         time.Duration
	MaxVMs                           int
	HostFloorMiB, TemplateBudgetMiB  int64
	OriginCacheMiB                   int64
	OverheadBaseMiB, OverheadDivisor int64
}

// OverheadFor is what a VM of memoryMiB needs above its guest memory, R9's base plus share
func (a Admission) OverheadFor(memoryMiB int) int64 {
	return a.OverheadBaseMiB + int64(memoryMiB)/a.OverheadDivisor
}

// Network is the slots' addresses, blocks and rates (spec 3.7)
type Network struct {
	Interface             string
	HostAddr              netip.Addr
	SlotPrefix            netip.Prefix
	Resolvers, EgressIPs  []netip.Addr
	DenyRanges, DocRanges []netip.Prefix
	MailPorts             []int
	MiningPools           string
	NewConnRate           int
	NewConnBurst          int
	MaxConns              int
	VMMbit, VMPPS         int
	AllMbit, AllPPS       int
}

// IO is each VM's io.max and io.weight on the thin pool's disk (spec 3.6)
type IO struct {
	Device                                 string
	ReadBps, WriteBps, ReadIOPS, WriteIOPS int64
	Weight                                 int
}

// Detector holds the abuse thresholds of spec 3.13, each fires when its count passes the value
type Detector struct {
	Tick                 time.Duration
	ScanDistinct         int
	ScanDistinctWindow   time.Duration
	ScanUnanswered       int
	ScanUnansweredWindow time.Duration
	ScanDrops            int
	ScanDropsWindow      time.Duration
	FloodFor             time.Duration
	FloodAddresses       int
	MiningDrops          int
	MiningWindow         time.Duration
	SpoofDrops           int
	SpoofWindow          time.Duration
}

// Window is the weekly patch window of spec 8.5, in UTC
type Window struct {
	Day         time.Weekday
	At, MaxWait time.Duration
}

// Lab caps the lab identity's VMs in memory, beside its count cap (spec 3.12)
type Lab struct {
	MaxMemoryMiB int64
}

// Pool is the ready slot pool of spec 3.1
type Pool struct {
	SlotsPerSize int
}

// Relay names the folder of the relay's certificate, which the core writes and the relay reads
type Relay struct {
	CertDir string
}

// GateCertFile is the one file in Relay.CertDir, the chain then its key, replaced whole
const GateCertFile = "gate.pem"

// Firecracker names the shipped binaries' folder, the jails, the templates and the uid bases
type Firecracker struct {
	Dir, JailDir, TemplatesDir                string
	JailUIDBase, HelperUIDBase, WaiterUIDBase int
}

// SizeNamed finds a size by its name
func (c Config) SizeNamed(name string) (Size, bool) {
	for _, s := range c.Sizes {
		if s.Name == name {
			return s, true
		}
	}
	return Size{}, false
}

// CheckPins fails while an identity that calls over TCP has no certificate pin (S13)
func (c Config) CheckPins() error {
	var unpinned []string
	for _, id := range c.Identities {
		if id.From != FromLocal && id.CertSHA256 == "" {
			unpinned = append(unpinned, id.Name)
		}
	}
	if len(unpinned) > 0 {
		return fmt.Errorf("identities %s have no cert_sha256, so the API serves no TCP",
			strings.Join(unpinned, ", "))
	}
	return nil
}

// Load reads and checks a host.toml
func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxFileBytes+1))
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if len(raw) > maxFileBytes {
		return Config{}, fmt.Errorf("%s: larger than 64 KiB", path)
	}
	c, err := parse(raw)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

func parse(raw []byte) (Config, error) {
	f, err := decode(raw)
	if err != nil {
		return Config{}, err
	}
	return f.config()
}

// decode reads the file strictly and turns a panic inside go-toml into an error
func decode(raw []byte) (f file, err error) {
	defer func() {
		if recover() != nil {
			f, err = file{}, errors.New("the file could not be decoded")
		}
	}()
	dec := toml.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		var strict *toml.StrictMissingError
		if errors.As(err, &strict) && len(strict.Errors) > 0 {
			return file{}, fmt.Errorf("unknown key %s",
				strings.Join(strict.Errors[0].Key(), "."))
		}
		var de *toml.DecodeError
		if errors.As(err, &de) {
			row, col := de.Position()
			return file{}, fmt.Errorf("line %d column %d: %w", row, col, err)
		}
		return file{}, err
	}
	return f, nil
}

// file is host.toml as written, before its checks
type file struct {
	APIAddr     string          `toml:"api_addr"`
	RelayAddr   string          `toml:"relay_addr"`
	Tombstone   string          `toml:"tombstone"`
	MaxStreams  int64           `toml:"max_streams"`
	Sizes       []fileSize      `toml:"sizes"`
	Identities  []fileIdentity  `toml:"identities"`
	Admission   fileAdmission   `toml:"admission"`
	Network     fileNetwork     `toml:"network"`
	IO          fileIO          `toml:"io"`
	Detector    fileDetector    `toml:"detector"`
	Window      fileWindow      `toml:"window"`
	Lab         fileLab         `toml:"lab"`
	Pool        filePool        `toml:"pool"`
	Firecracker fileFirecracker `toml:"firecracker"`
	Relay       fileRelay       `toml:"relay"`
}

type fileSize struct {
	Name      string `toml:"name"`
	VCPU      int64  `toml:"vcpu"`
	MemoryMiB int64  `toml:"memory_mib"`
	DiskGiB   int64  `toml:"disk_gib"`
}

type fileIdentity struct {
	Name       string `toml:"name"`
	Deployment string `toml:"deployment"`
	From       string `toml:"from"`
	MaxVMs     int64  `toml:"max_vms"`
	CertSHA256 string `toml:"cert_sha256"`
}

type fileAdmission struct {
	Memory            string  `toml:"memory"`
	ShareTemplate     *bool   `toml:"share_template"`
	StartLinePercent  int64   `toml:"start_line_percent"`
	StartChargeMiB    int64   `toml:"start_charge_mib"`
	ReclaimBelowMiB   int64   `toml:"reclaim_below_mib"`
	CPUBusyPercent    float64 `toml:"cpu_busy_percent"`
	CPUClearPercent   float64 `toml:"cpu_clear_percent"`
	CPUHold           string  `toml:"cpu_hold"`
	IdleAfter         string  `toml:"idle_after"`
	IdleTick          string  `toml:"idle_tick"`
	IdleTickRun       string  `toml:"idle_tick_run"`
	BalloonWait       string  `toml:"balloon_wait"`
	MaxVMs            int64   `toml:"max_vms"`
	HostFloorMiB      int64   `toml:"host_floor_mib"`
	TemplateBudgetMiB int64   `toml:"template_budget_mib"`
	OriginCacheMiB    int64   `toml:"origin_cache_mib"`
	OverheadBaseMiB   int64   `toml:"overhead_base_mib"`
	OverheadDivisor   int64   `toml:"overhead_divisor"`
}

type fileNetwork struct {
	Interface    string   `toml:"interface"`
	HostAddr     string   `toml:"host_addr"`
	SlotPrefix   string   `toml:"slot_prefix"`
	Resolvers    []string `toml:"resolvers"`
	EgressIPs    []string `toml:"egress_ips"`
	DenyRanges   []string `toml:"deny_ranges"`
	DocRanges    []string `toml:"doc_ranges"`
	MailPorts    []int64  `toml:"mail_ports"`
	MiningPools  string   `toml:"mining_pools"`
	NewConnRate  int64    `toml:"new_conn_rate"`
	NewConnBurst int64    `toml:"new_conn_burst"`
	MaxConns     int64    `toml:"max_conns"`
	VMMbit       int64    `toml:"vm_mbit"`
	VMPPS        int64    `toml:"vm_pps"`
	AllMbit      int64    `toml:"all_mbit"`
	AllPPS       int64    `toml:"all_pps"`
}

type fileIO struct {
	Device    string `toml:"device"`
	ReadBps   int64  `toml:"read_bps"`
	WriteBps  int64  `toml:"write_bps"`
	ReadIOPS  int64  `toml:"read_iops"`
	WriteIOPS int64  `toml:"write_iops"`
	Weight    int64  `toml:"weight"`
}

type fileDetector struct {
	Tick                 string `toml:"tick"`
	ScanDistinct         int64  `toml:"scan_distinct"`
	ScanDistinctWindow   string `toml:"scan_distinct_window"`
	ScanUnanswered       int64  `toml:"scan_unanswered"`
	ScanUnansweredWindow string `toml:"scan_unanswered_window"`
	ScanDrops            int64  `toml:"scan_drops"`
	ScanDropsWindow      string `toml:"scan_drops_window"`
	FloodFor             string `toml:"flood_for"`
	FloodAddresses       int64  `toml:"flood_addresses"`
	MiningDrops          int64  `toml:"mining_drops"`
	MiningWindow         string `toml:"mining_window"`
	SpoofDrops           int64  `toml:"spoof_drops"`
	SpoofWindow          string `toml:"spoof_window"`
}

type fileWindow struct {
	Day     string `toml:"day"`
	At      string `toml:"at"`
	MaxWait string `toml:"max_wait"`
}

type fileLab struct {
	MaxMemoryMiB int64 `toml:"max_memory_mib"`
}

type filePool struct {
	SlotsPerSize int64 `toml:"slots_per_size"`
}

type fileRelay struct {
	CertDir string `toml:"cert_dir"`
}

type fileFirecracker struct {
	Dir           string `toml:"dir"`
	JailDir       string `toml:"jail_dir"`
	TemplatesDir  string `toml:"templates_dir"`
	JailUIDBase   int64  `toml:"jail_uid_base"`
	HelperUIDBase int64  `toml:"helper_uid_base"`
	WaiterUIDBase int64  `toml:"waiter_uid_base"`
}

var (
	nameRE   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	devRE    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,14}$`)
	sha256RE = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func (f file) config() (Config, error) {
	var k check
	c := Config{
		Tombstone:  k.dur("tombstone", f.Tombstone, time.Minute, 30*24*time.Hour),
		MaxStreams: uint32(k.num("max_streams", f.MaxStreams, 1, 100000)),
	}
	c.Sizes = k.sizes(f.Sizes)
	c.Admission = k.admission(f.Admission)
	c.Identities = k.identities(f.Identities, c.Admission.MaxVMs)
	c.Network = k.network(f.Network, c.Admission.MaxVMs)
	api := k.bind("api_addr", f.APIAddr, c.Network.HostAddr)
	relay := k.bind("relay_addr", f.RelayAddr, c.Network.HostAddr)
	c.APIAddr, c.RelayAddr = api.String(), relay.String()
	// the values compare as address and port, so a port written with a leading zero is the same
	if api.IsValid() && relay == api {
		k.fail("relay_addr must differ from api_addr %s", c.APIAddr)
	}
	c.IO = k.io(f.IO)
	c.Detector = k.detector(f.Detector)
	c.Window = k.window(f.Window)
	c.Lab = Lab{MaxMemoryMiB: k.num("lab.max_memory_mib", f.Lab.MaxMemoryMiB, 512, 1<<20)}
	c.Pool = Pool{SlotsPerSize: int(k.num("pool.slots_per_size", f.Pool.SlotsPerSize, 1, 4))}
	c.Firecracker = k.firecracker(f.Firecracker, c.Admission.MaxVMs)
	c.Relay = Relay{CertDir: k.path("relay.cert_dir", f.Relay.CertDir)}
	if k.err != nil {
		return Config{}, k.err
	}
	return c, nil
}

// check keeps the first failure, so each step can read on without testing an error
type check struct{ err error }

func (k *check) fail(format string, args ...any) {
	if k.err == nil {
		k.err = fmt.Errorf(format, args...)
	}
}

func (k *check) num(key string, v, lo, hi int64) int64 {
	if v < lo || v > hi {
		k.fail("%s must be %d to %d, not %d", key, lo, hi, v)
	}
	return v
}

func (k *check) dur(key, s string, lo, hi time.Duration) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil || d < lo || d > hi {
		k.fail("%s must be a duration from %v to %v such as 30s, not %q", key, lo, hi, s)
	}
	return d
}

func (k *check) path(key, p string) string {
	if !filepath.IsAbs(p) || filepath.Clean(p) != p {
		k.fail("%s must be a clean absolute path, not %q", key, p)
	}
	return p
}

func (k *check) addr4(key, s string) netip.Addr {
	a, err := netip.ParseAddr(s)
	if err != nil || !a.Is4() || a.IsUnspecified() {
		k.fail("%s must be an IPv4 address, not %q", key, s)
	}
	return a
}

func (k *check) addrs4(key string, ss []string) []netip.Addr {
	if len(ss) == 0 {
		k.fail("%s must list at least one IPv4 address", key)
	}
	var out []netip.Addr
	for i, s := range ss {
		out = append(out, k.addr4(fmt.Sprintf("%s[%d]", key, i), s))
	}
	return out
}

func (k *check) prefix4(key, s string) netip.Prefix {
	p, err := netip.ParsePrefix(s)
	if err != nil || !p.Addr().Is4() || p != p.Masked() {
		k.fail("%s must be an IPv4 range such as 10.0.0.0/8, not %q", key, s)
	}
	return p
}

func (k *check) prefixes4(key string, ss []string) []netip.Prefix {
	if len(ss) == 0 {
		k.fail("%s must list at least one IPv4 range", key)
	}
	var out []netip.Prefix
	for i, s := range ss {
		out = append(out, k.prefix4(fmt.Sprintf("%s[%d]", key, i), s))
	}
	return out
}

// bind checks a listen address, the host's own IPv4 address and a port, never a bare port or IPv6
func (k *check) bind(key, s string, host netip.Addr) netip.AddrPort {
	ap, err := netip.ParseAddrPort(s)
	if err != nil || !ap.Addr().Is4() || ap.Port() == 0 || ap.Addr() != host {
		k.fail("%s must be network.host_addr %s and a port, not %q", key, host, s)
	}
	return ap
}

func (k *check) sizes(fs []fileSize) []Size {
	if len(fs) == 0 {
		k.fail("sizes must list at least one size")
	}
	seen := map[string]bool{}
	var out []Size
	for i, s := range fs {
		key := fmt.Sprintf("sizes[%d]", i)
		if !nameRE.MatchString(s.Name) || seen[s.Name] {
			k.fail("%s.name must be a new name of a-z, 0-9 and -, not %q", key, s.Name)
		}
		seen[s.Name] = true
		out = append(out, Size{
			Name:      s.Name,
			VCPU:      int(k.num(key+".vcpu", s.VCPU, 1, 64)),
			MemoryMiB: int(k.num(key+".memory_mib", s.MemoryMiB, 128, 1<<20)),
			DiskGiB:   int(k.num(key+".disk_gib", s.DiskGiB, 1, 4096)),
		})
	}
	return out
}

func (k *check) identities(fs []fileIdentity, maxVMs int) []Identity {
	if len(fs) == 0 {
		k.fail("identities must list at least one identity")
	}
	names, deployments, pins := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var out []Identity
	for i, f := range fs {
		key := fmt.Sprintf("identities[%d]", i)
		if !nameRE.MatchString(f.Name) || names[f.Name] {
			k.fail("%s.name must be a new name of a-z, 0-9 and -, not %q", key, f.Name)
		}
		if !nameRE.MatchString(f.Deployment) || deployments[f.Deployment] {
			k.fail("%s.deployment must be a deployment no other identity has, not %q", key,
				f.Deployment)
		}
		names[f.Name], deployments[f.Deployment] = true, true
		if f.From != FromDevSources && f.From != FromLocal {
			if a, err := netip.ParseAddr(f.From); err != nil || !a.Is4() || a.IsUnspecified() {
				k.fail("%s.from must be an IPv4 address, %q or %q, not %q", key,
					FromDevSources, FromLocal, f.From)
			}
		}
		if f.CertSHA256 != "" && !sha256RE.MatchString(f.CertSHA256) {
			k.fail("%s.cert_sha256 must be empty or 64 lowercase hex", key)
		}
		if f.CertSHA256 != "" && pins[f.CertSHA256] {
			k.fail("%s.cert_sha256 must differ from every other identity's pin", key)
		}
		pins[f.CertSHA256] = true
		out = append(out, Identity{
			Name: f.Name, Deployment: f.Deployment, CertSHA256: f.CertSHA256, From: f.From,
			MaxVMs: int(k.num(key+".max_vms", f.MaxVMs, 1, int64(maxVMs))),
		})
	}
	return out
}

func (k *check) admission(f fileAdmission) Admission {
	const p = "admission."
	switch f.Memory {
	case "touched":
	case "reserved":
		k.fail(`%smemory "reserved" is decision 12.2 a, and 12.2 a is not built`, p)
	default:
		k.fail(`%smemory must be "touched", not %q`, p, f.Memory)
	}
	if f.ShareTemplate == nil {
		k.fail("%sshare_template must be true or false", p)
	}
	a := Admission{
		Memory:            f.Memory,
		ShareTemplate:     f.ShareTemplate != nil && *f.ShareTemplate,
		StartLinePercent:  int(k.num(p+"start_line_percent", f.StartLinePercent, 1, 100)),
		StartChargeMiB:    k.num(p+"start_charge_mib", f.StartChargeMiB, 1, 1<<16),
		ReclaimBelowMiB:   k.num(p+"reclaim_below_mib", f.ReclaimBelowMiB, 1, 1<<20),
		CPUBusyPercent:    f.CPUBusyPercent,
		CPUClearPercent:   f.CPUClearPercent,
		CPUHold:           k.dur(p+"cpu_hold", f.CPUHold, time.Second, time.Hour),
		IdleAfter:         k.dur(p+"idle_after", f.IdleAfter, time.Second, 24*time.Hour),
		IdleTick:          k.dur(p+"idle_tick", f.IdleTick, time.Second, time.Hour),
		IdleTickRun:       k.dur(p+"idle_tick_run", f.IdleTickRun, time.Second/10, time.Minute),
		BalloonWait:       k.dur(p+"balloon_wait", f.BalloonWait, time.Second/10, time.Minute),
		HostFloorMiB:      k.num(p+"host_floor_mib", f.HostFloorMiB, 256, 1<<20),
		TemplateBudgetMiB: k.num(p+"template_budget_mib", f.TemplateBudgetMiB, 1, 1<<20),
		OriginCacheMiB:    k.num(p+"origin_cache_mib", f.OriginCacheMiB, 1, 1<<20),
		OverheadBaseMiB:   k.num(p+"overhead_base_mib", f.OverheadBaseMiB, 1, 1024),
		OverheadDivisor:   k.num(p+"overhead_divisor", f.OverheadDivisor, 1, 1<<16),
	}
	if !(a.CPUBusyPercent > 0 && a.CPUBusyPercent <= 100) {
		k.fail("%scpu_busy_percent must be over 0 and at most 100, not %v", p, a.CPUBusyPercent)
	}
	if !(a.CPUClearPercent >= 0 && a.CPUClearPercent < a.CPUBusyPercent) {
		k.fail("%scpu_clear_percent must be 0 or more and under cpu_busy_percent %v, not %v", p,
			a.CPUBusyPercent, a.CPUClearPercent)
	}
	if a.ReclaimBelowMiB >= a.HostFloorMiB {
		k.fail("%sreclaim_below_mib must be under host_floor_mib %d, not %d", p, a.HostFloorMiB,
			a.ReclaimBelowMiB)
	}
	if a.IdleTickRun >= a.IdleTick {
		k.fail("%sidle_tick_run must be under idle_tick %v, not %v", p, a.IdleTick, a.IdleTickRun)
	}
	if a.BalloonWait >= a.IdleAfter {
		k.fail("%sballoon_wait must be under idle_after %v, not %v", p, a.IdleAfter, a.BalloonWait)
	}
	if f.MaxVMs < 1 || f.MaxVMs > PortSpan/MinPortBlock {
		k.fail("%smax_vms must be 1 to %d, so each slot keeps at least %d source ports, not %d",
			p, PortSpan/MinPortBlock, MinPortBlock, f.MaxVMs)
	}
	a.MaxVMs = int(f.MaxVMs)
	return a
}

func (k *check) network(f fileNetwork, maxVMs int) Network {
	const p = "network."
	if !devRE.MatchString(f.Interface) {
		k.fail("%sinterface must be an interface name, not %q", p, f.Interface)
	}
	n := Network{
		Interface:    f.Interface,
		HostAddr:     k.addr4(p+"host_addr", f.HostAddr),
		SlotPrefix:   k.prefix4(p+"slot_prefix", f.SlotPrefix),
		Resolvers:    k.addrs4(p+"resolvers", f.Resolvers),
		EgressIPs:    k.addrs4(p+"egress_ips", f.EgressIPs),
		DenyRanges:   k.prefixes4(p+"deny_ranges", f.DenyRanges),
		DocRanges:    k.prefixes4(p+"doc_ranges", f.DocRanges),
		MiningPools:  k.path(p+"mining_pools", f.MiningPools),
		NewConnRate:  int(k.num(p+"new_conn_rate", f.NewConnRate, 1, 1e5)),
		NewConnBurst: int(k.num(p+"new_conn_burst", f.NewConnBurst, 1, 1e5)),
		MaxConns:     int(k.num(p+"max_conns", f.MaxConns, 1, 1<<20)),
		VMMbit:       int(k.num(p+"vm_mbit", f.VMMbit, 1, 1e5)),
		VMPPS:        int(k.num(p+"vm_pps", f.VMPPS, 1, 1e7)),
		AllMbit:      int(k.num(p+"all_mbit", f.AllMbit, 1, 1e5)),
		AllPPS:       int(k.num(p+"all_pps", f.AllPPS, 1, 1e7)),
	}
	if slots := 1 << (32 - n.SlotPrefix.Bits()); n.SlotPrefix.IsValid() && slots < 2*maxVMs {
		k.fail("%sslot_prefix %s holds %d addresses, under two per slot for %d slots", p,
			n.SlotPrefix, slots, maxVMs)
	}
	covered := false
	for _, r := range n.DenyRanges {
		covered = covered || r.Contains(n.HostAddr)
	}
	if !covered {
		k.fail("%sdeny_ranges must cover host_addr %s, so no VM reaches the host by it", p,
			n.HostAddr)
	}
	if len(f.MailPorts) == 0 {
		k.fail("%smail_ports must list at least one port", p)
	}
	seen := map[int64]bool{}
	for i, port := range f.MailPorts {
		key := fmt.Sprintf("%smail_ports[%d]", p, i)
		if seen[port] {
			k.fail("%s repeats port %d", key, port)
		}
		seen[port] = true
		n.MailPorts = append(n.MailPorts, int(k.num(key, port, 1, 65535)))
	}
	return n
}

func (k *check) io(f fileIO) IO {
	const p = "io."
	if !devRE.MatchString(f.Device) {
		k.fail("%sdevice must be a block device name such as sdb, not %q", p, f.Device)
	}
	return IO{
		Device:    f.Device,
		ReadBps:   k.num(p+"read_bps", f.ReadBps, 1, 1e11),
		WriteBps:  k.num(p+"write_bps", f.WriteBps, 1, 1e11),
		ReadIOPS:  k.num(p+"read_iops", f.ReadIOPS, 1, 1e7),
		WriteIOPS: k.num(p+"write_iops", f.WriteIOPS, 1, 1e7),
		Weight:    int(k.num(p+"weight", f.Weight, 1, 10000)),
	}
}

func (k *check) detector(f fileDetector) Detector {
	const p = "detector."
	d := Detector{Tick: k.dur(p+"tick", f.Tick, time.Second, time.Minute)}
	win := func(key, s string) time.Duration {
		return k.dur(p+key, s, max(d.Tick, time.Second), 24*time.Hour)
	}
	count := func(key string, v int64) int {
		return int(k.num(p+key, v, 1, 1e7))
	}
	d.ScanDistinct = count("scan_distinct", f.ScanDistinct)
	d.ScanDistinctWindow = win("scan_distinct_window", f.ScanDistinctWindow)
	d.ScanUnanswered = count("scan_unanswered", f.ScanUnanswered)
	d.ScanUnansweredWindow = win("scan_unanswered_window", f.ScanUnansweredWindow)
	d.ScanDrops = count("scan_drops", f.ScanDrops)
	d.ScanDropsWindow = win("scan_drops_window", f.ScanDropsWindow)
	d.FloodFor = win("flood_for", f.FloodFor)
	d.FloodAddresses = int(k.num(p+"flood_addresses", f.FloodAddresses, 1, 1000))
	d.MiningDrops = count("mining_drops", f.MiningDrops)
	d.MiningWindow = win("mining_window", f.MiningWindow)
	d.SpoofDrops = count("spoof_drops", f.SpoofDrops)
	d.SpoofWindow = win("spoof_window", f.SpoofWindow)
	return d
}

func (k *check) window(f fileWindow) Window {
	const p = "window."
	w := Window{Day: -1}
	for d := time.Sunday; d <= time.Saturday; d++ {
		if f.Day == strings.ToLower(d.String()) {
			w.Day = d
		}
	}
	if w.Day < 0 {
		k.fail("%sday must be a weekday in lower case such as tuesday, not %q", p, f.Day)
	}
	at, err := time.Parse("15:04", f.At)
	if err != nil {
		k.fail("%sat must be a UTC time such as 04:00, not %q", p, f.At)
	}
	w.At = time.Duration(at.Hour())*time.Hour + time.Duration(at.Minute())*time.Minute
	w.MaxWait = k.dur(p+"max_wait", f.MaxWait, time.Minute, 2*time.Hour)
	return w
}

func (k *check) firecracker(f fileFirecracker, maxVMs int) Firecracker {
	const p = "firecracker."
	c := Firecracker{
		Dir:           k.path(p+"dir", f.Dir),
		JailDir:       k.path(p+"jail_dir", f.JailDir),
		TemplatesDir:  k.path(p+"templates_dir", f.TemplatesDir),
		JailUIDBase:   int(k.num(p+"jail_uid_base", f.JailUIDBase, 1000, 1<<30)),
		HelperUIDBase: int(k.num(p+"helper_uid_base", f.HelperUIDBase, 1000, 1<<30)),
		WaiterUIDBase: int(k.num(p+"waiter_uid_base", f.WaiterUIDBase, 1000, 1<<30)),
	}
	for _, tmpfs := range []string{"/run", "/dev/shm", "/tmp"} {
		if c.TemplatesDir == tmpfs || strings.HasPrefix(c.TemplatesDir, tmpfs+"/") {
			k.fail("%stemplates_dir must be on the root disk, never under %s (R5)", p, tmpfs)
		}
	}
	bases := []struct {
		key  string
		base int
	}{{"jail_uid_base", c.JailUIDBase}, {"helper_uid_base", c.HelperUIDBase},
		{"waiter_uid_base", c.WaiterUIDBase}}
	for i, a := range bases {
		for _, b := range bases[i+1:] {
			if a.base < b.base+maxVMs && b.base < a.base+maxVMs {
				k.fail("%s%s range %d to %d overlaps %s%s for admission.max_vms %d", p, b.key,
					b.base, b.base+maxVMs-1, p, a.key, maxVMs)
			}
		}
	}
	return c
}
