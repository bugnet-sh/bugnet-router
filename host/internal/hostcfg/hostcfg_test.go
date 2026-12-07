package hostcfg

import (
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// production is the settings file ship-host.sh installs as /etc/bugnet-host/host.toml
const production = "../../../deploy/host/host.toml"

// The pins of the two network identities and their lines, each found once in host.toml
const (
	selfSum = `"e4006db21f227cba5ffede50b6a37d5d9ddd5253eebf90b4b9af8176b89d48a8"`
	devSum  = `"326233c6700dc2b980b48131af9b693754d0db04330cd7d8b9e36a37da8957d8"`
	selfPin = "from = \"62.72.21.74\"\nmax_vms = 512\ncert_sha256 = " + selfSum
	devPin  = "from = \"dev_sources\"\nmax_vms = 2\ncert_sha256 = " + devSum
)

// denyBlock is host.toml's deny_ranges list as written
const denyBlock = `deny_ranges = [
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "100.64.0.0/10",
    "169.254.0.0/16",
    "62.210.129.131/32",
]`

// variant writes the production file with each old line replaced by its new one
func variant(t *testing.T, pairs ...string) string {
	t.Helper()
	b, err := os.ReadFile(production)
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	for i := 0; i+1 < len(pairs); i += 2 {
		if strings.Count(src, pairs[i]) != 1 {
			t.Fatalf("host.toml holds %q %d times, want once", pairs[i],
				strings.Count(src, pairs[i]))
		}
		src = strings.Replace(src, pairs[i], pairs[i+1], 1)
	}
	path := filepath.Join(t.TempDir(), "host.toml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func addrs(t *testing.T, ss ...string) []netip.Addr {
	t.Helper()
	var out []netip.Addr
	for _, s := range ss {
		out = append(out, netip.MustParseAddr(s))
	}
	return out
}

func prefixes(t *testing.T, ss ...string) []netip.Prefix {
	t.Helper()
	var out []netip.Prefix
	for _, s := range ss {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}

func TestLoadProductionHostToml(t *testing.T) {
	c, err := Load(production)
	if err != nil {
		t.Fatal(err)
	}
	if c.APIAddr != "62.210.129.131:7443" || c.RelayAddr != "62.210.129.131:443" {
		t.Errorf("addresses %q %q", c.APIAddr, c.RelayAddr)
	}
	sizes := []Size{
		{Name: "canary", VCPU: 1, MemoryMiB: 512, DiskGiB: 4},
		{Name: "2x2", VCPU: 2, MemoryMiB: 2048, DiskGiB: 10},
		{Name: "2x4", VCPU: 2, MemoryMiB: 4096, DiskGiB: 40},
		{Name: "4x8", VCPU: 4, MemoryMiB: 8192, DiskGiB: 10},
		{Name: "4x12", VCPU: 4, MemoryMiB: 12288, DiskGiB: 100},
	}
	if !reflect.DeepEqual(c.Sizes, sizes) {
		t.Errorf("sizes %+v", c.Sizes)
	}
	adm := Admission{
		Memory: "touched", ShareTemplate: true, StartLinePercent: 85, StartChargeMiB: 128,
		ReclaimBelowMiB: 1024, CPUBusyPercent: 40, CPUClearPercent: 25,
		CPUHold: 30 * time.Second, IdleAfter: 60 * time.Second, IdleTick: 30 * time.Second,
		IdleTickRun: 2 * time.Second, BalloonWait: 3 * time.Second, MaxVMs: 512,
		HostFloorMiB: 2048, TemplateBudgetMiB: 1408, OriginCacheMiB: 2048,
		OverheadBaseMiB: 40, OverheadDivisor: 256,
	}
	if c.Admission != adm {
		t.Errorf("admission\n got %+v\nwant %+v", c.Admission, adm)
	}
	ids := []Identity{
		{Name: "self-client", Deployment: "main", From: "62.72.21.74", MaxVMs: 512,
			CertSHA256: strings.Trim(selfSum, `"`)},
		{Name: "dev-client", Deployment: "dev", From: "dev_sources", MaxVMs: 2,
			CertSHA256: strings.Trim(devSum, `"`)},
		{Name: "lab", Deployment: "lab", From: "local", MaxVMs: 2},
	}
	if !reflect.DeepEqual(c.Identities, ids) {
		t.Errorf("identities %+v", c.Identities)
	}
	if c.MaxStreams != 1000 || c.Tombstone != 24*time.Hour {
		t.Errorf("max_streams %d, tombstone %v", c.MaxStreams, c.Tombstone)
	}
	nw := Network{
		Interface: "eno1", HostAddr: netip.MustParseAddr("62.210.129.131"),
		SlotPrefix: netip.MustParsePrefix("10.12.0.0/16"),
		Resolvers:  addrs(t, "51.159.69.156", "51.159.69.162"),
		EgressIPs:  addrs(t, "62.72.21.74"),
		DenyRanges: prefixes(t, "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16",
			"100.64.0.0/10", "169.254.0.0/16", "62.210.129.131/32"),
		DocRanges:   prefixes(t, "192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24"),
		MailPorts:   []int{25, 465, 587},
		MiningPools: "/etc/bugnet-host/mining-pools.txt",
		NewConnRate: 50, NewConnBurst: 100, MaxConns: 1000,
		VMMbit: 100, VMPPS: 20000, AllMbit: 300, AllPPS: 60000,
	}
	if !reflect.DeepEqual(c.Network, nw) {
		t.Errorf("network\n got %+v\nwant %+v", c.Network, nw)
	}
	io := IO{Device: "sdb", ReadBps: 50000000, WriteBps: 50000000, ReadIOPS: 4000,
		WriteIOPS: 4000, Weight: 100}
	if c.IO != io {
		t.Errorf("io %+v", c.IO)
	}
	det := Detector{
		Tick:         10 * time.Second,
		ScanDistinct: 2000, ScanDistinctWindow: 5 * time.Minute,
		ScanUnanswered: 200, ScanUnansweredWindow: time.Minute,
		ScanDrops: 50, ScanDropsWindow: 10 * time.Minute,
		FloodFor: 30 * time.Minute, FloodAddresses: 4,
		MiningDrops: 20, MiningWindow: 10 * time.Minute,
		SpoofDrops: 10, SpoofWindow: time.Minute,
	}
	if c.Detector != det {
		t.Errorf("detector\n got %+v\nwant %+v", c.Detector, det)
	}
	w := Window{Day: time.Tuesday, At: 4 * time.Hour, MaxWait: 10 * time.Minute}
	if c.Window != w {
		t.Errorf("window %+v", c.Window)
	}
	if c.Lab != (Lab{MaxMemoryMiB: 4096}) || c.Pool != (Pool{SlotsPerSize: 1}) {
		t.Errorf("lab %+v, pool %+v", c.Lab, c.Pool)
	}
	fc := Firecracker{
		Dir: "/opt/bugnet/host/current", JailDir: "/run/bugnet-host/jail",
		TemplatesDir: "/var/lib/bugnet-host/templates",
		JailUIDBase:  200000, HelperUIDBase: 201000, WaiterUIDBase: 202000,
	}
	if c.Firecracker != fc {
		t.Errorf("firecracker %+v", c.Firecracker)
	}
	if c.Relay != (Relay{CertDir: "/var/lib/bugnet-host/relay"}) {
		t.Errorf("relay %+v", c.Relay)
	}
}

func TestLoadRefusesReservedMemory(t *testing.T) {
	_, err := Load(variant(t, `memory = "touched"`, `memory = "reserved"`))
	if err == nil || !strings.Contains(err.Error(), "12.2 a is not built") {
		t.Fatalf("reserved memory loads: %v", err)
	}
}

func TestLoadRefusesBadAdmission(t *testing.T) {
	for _, c := range []struct{ old, new, key string }{
		{"cpu_clear_percent = 25", "cpu_clear_percent = 40", "admission.cpu_clear_percent"},
		{"cpu_clear_percent = 25", "cpu_clear_percent = 55", "admission.cpu_clear_percent"},
		{"start_line_percent = 85", "start_line_percent = 0", "admission.start_line_percent"},
		{"start_line_percent = 85", "start_line_percent = 101", "admission.start_line_percent"},
		{"blocks\nmax_vms = 512", "blocks\nmax_vms = 0", "admission.max_vms"},
		{"blocks\nmax_vms = 512", "blocks\nmax_vms = 3472", "admission.max_vms"},
	} {
		_, err := Load(variant(t, c.old, c.new))
		t.Logf("%s: %v", c.new, err)
		if err == nil || !strings.Contains(err.Error(), c.key) {
			t.Errorf("%s loads or names another key: %v", c.new, err)
		}
	}
}

func TestLoadRefusesBadValues(t *testing.T) {
	for _, c := range []struct{ old, new, want string }{
		{"share_template = true", "", "admission.share_template"},
		{"reclaim_below_mib = 1024", "reclaim_below_mib = 2048", "admission.reclaim_below_mib"},
		{"idle_tick_run = \"2s\"", "idle_tick_run = \"30s\"", "admission.idle_tick_run"},
		{"overhead_divisor = 256", "overhead_divisor = 0", "admission.overhead_divisor"},
		{"cpu_hold = \"30s\"", "cpu_hold = \"thirty\"", "admission.cpu_hold"},
		{"overhead_base_mib = 40", "overhead_mib = 16", "unknown key admission.overhead_mib"},
		{`api_addr = "62.210.129.131:7443"`, `api_addr = ":7443"`, "api_addr"},
		{`relay_addr = "62.210.129.131:443"`, `relay_addr = "[::1]:443"`, "relay_addr"},
		{`from = "dev_sources"`, `from = "anywhere"`, "identities[1].from"},
		{`name = "lab"`, `name = "dev-client"`, "identities[2].name"},
		{`deployment = "lab"`, `deployment = "dev"`, "identities[2].deployment"},
		{devPin, strings.Replace(devPin, devSum, `"abc"`, 1), "identities[1].cert_sha256"},
		{"\"dev_sources\"\nmax_vms = 2", "\"dev_sources\"\nmax_vms = 513",
			"identities[1].max_vms"},
		{`name = "4x8"`, `name = "2x2"`, "sizes[3].name"},
		{"vcpu = 1", "vcpu = 0", "sizes[0].vcpu"},
		{`"62.210.129.131/32"`, `"62.210.129.0/32"`, "network.deny_ranges"},
		{"mail_ports = [25, 465, 587]", "mail_ports = [25, 465, 70000]", "network.mail_ports"},
		{`day = "tuesday"`, `day = "someday"`, "window.day"},
		{`at = "04:00"`, `at = "25:00"`, "window.at"},
		{`templates_dir = "/var/lib/bugnet-host/templates"`,
			`templates_dir = "/run/bugnet-host/templates"`, "firecracker.templates_dir"},
		{"helper_uid_base = 201000", "helper_uid_base = 200300", "firecracker.helper_uid_base"},
		{"scan_distinct_window = \"5m\"", "scan_distinct_window = \"5s\"",
			"detector.scan_distinct_window"},
		{"slots_per_size = 1", "slots_per_size = 0", "pool.slots_per_size"},
		{"max_streams = 1000", "max_streams = 0", "max_streams"},
		{`cert_dir = "/var/lib/bugnet-host/relay"`, `cert_dir = "relay"`, "relay.cert_dir"},
		{denyBlock, "deny_ranges = []", "network.deny_ranges must list"},
		{"doc_ranges = [\"192.0.2.0/24\", \"198.51.100.0/24\", \"203.0.113.0/24\"]",
			"doc_ranges = []", "network.doc_ranges must list"},
		{"mail_ports = [25, 465, 587]", "mail_ports = []", "network.mail_ports must list"},
		{"mail_ports = [25, 465, 587]", "mail_ports = [25, 465, 25]", "network.mail_ports[2]"},
		{`relay_addr = "62.210.129.131:443"`, `relay_addr = "62.210.129.131:7443"`,
			"relay_addr must differ from api_addr"},
		{`relay_addr = "62.210.129.131:443"`, `relay_addr = "62.210.129.131:07443"`,
			"relay_addr must differ from api_addr"},
	} {
		_, err := Load(variant(t, c.old, c.new))
		t.Logf("%q: %v", c.new, err)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q in place of %q: got %v, want an error naming %s", c.new, c.old, err,
				c.want)
		}
	}
}

func TestLoadRefusesMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "host.toml")); err == nil {
		t.Fatal("a missing file loads")
	}
}

func TestCheckPins(t *testing.T) {
	c, err := Load(variant(t, selfPin, strings.Replace(selfPin, selfSum, `""`, 1),
		devPin, strings.Replace(devPin, devSum, `""`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	err = c.CheckPins()
	if err == nil || !strings.Contains(err.Error(), "self-client") ||
		!strings.Contains(err.Error(), "dev-client") || strings.Contains(err.Error(), "lab") {
		t.Errorf("empty pins of the network identities: %v", err)
	}
	c, err = Load(production)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckPins(); err != nil {
		t.Errorf("both network identities pinned: %v", err)
	}
}

// pinOf is a quoted pin of 32 repeats of the hex pair
func pinOf(pair string) string {
	return `"` + strings.Repeat(pair, 32) + `"`
}

func TestLoadRefusesSharedPin(t *testing.T) {
	_, err := Load(variant(t, selfPin, strings.Replace(selfPin, selfSum, pinOf("ab"), 1),
		devPin, strings.Replace(devPin, devSum, pinOf("ab"), 1)))
	if err == nil || !strings.Contains(err.Error(), "identities[1].cert_sha256 must differ") {
		t.Fatalf("two identities with one pin load: %v", err)
	}
}

func TestSizeNamed(t *testing.T) {
	c, err := Load(production)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.SizeNamed("4x12"); !ok || s.MemoryMiB != 12288 || s.DiskGiB != 100 {
		t.Errorf("4x12 reads %+v %v", s, ok)
	}
	if _, ok := c.SizeNamed("xlarge"); ok {
		t.Error("an unknown size is found")
	}
}

func TestOverheadFor(t *testing.T) {
	a := Admission{OverheadBaseMiB: 40, OverheadDivisor: 256}
	for mib, want := range map[int]int64{512: 42, 2048: 48, 4096: 56, 12288: 88} {
		if got := a.OverheadFor(mib); got != want {
			t.Errorf("OverheadFor(%d) = %d, want %d", mib, got, want)
		}
	}
}
