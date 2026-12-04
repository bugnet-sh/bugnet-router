package config

import (
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// selfSizes are spec 2.6's five sizes as [[self.sizes]] tables
const selfSizes = `
[[self.sizes]]
name = "canary"
vcpu = 1
memory_mib = 512
disk_gib = 4

[[self.sizes]]
name = "2x2"
vcpu = 2
memory_mib = 2048
disk_gib = 10

[[self.sizes]]
name = "2x4"
vcpu = 2
memory_mib = 4096
disk_gib = 40

[[self.sizes]]
name = "4x8"
vcpu = 4
memory_mib = 8192
disk_gib = 10

[[self.sizes]]
name = "4x12"
vcpu = 4
memory_mib = 12288
disk_gib = 100
`

// wantSelfSizes are the sizes selfSizes writes, in the order written
var wantSelfSizes = []SelfSize{
	{Name: "canary", VCPU: 1, MemoryMiB: 512, DiskGiB: 4},
	{Name: "2x2", VCPU: 2, MemoryMiB: 2048, DiskGiB: 10},
	{Name: "2x4", VCPU: 2, MemoryMiB: 4096, DiskGiB: 40},
	{Name: "4x8", VCPU: 4, MemoryMiB: 8192, DiskGiB: 10},
	{Name: "4x12", VCPU: 4, MemoryMiB: 12288, DiskGiB: 100},
}

// selfBlock is spec 2.2's settings block with self listed, less the [abuse] keys of Task 26
const selfBlock = `providers = ["self"]

[self]
addr = "62.210.129.131:7443"
server_name = "h1.hosts.bugnet.sh"
gate_host = "h1.hosts.bugnet.sh"
ca_file = "/etc/bugnet/self-ca.pem"
cert_file = "/etc/bugnet/self-client.pem"
key_credential = "self_client_key"
vcpu_hour_price_micros = 900
gib_hour_price_micros = 700
min_order_micros = 1000
max_lifetime = "24h7m"
max_concurrent = 512
creates_per_second = 2
ops_per_second = 20
ready_timeout = "60s"
harden_required = true
harden_no_gateway = true
harden_allow = []
` + selfSizes + `
[pricing]
max_window = "24h"

[pricing.overhead]
self = "0s"

[images.self]
version = "2026.12.1"

[wallets]
max_concurrent = 1000000
`

// selfListed lists self with the least settings it needs and a head of top-level keys
func selfListed(head, tables string) string {
	return `providers = ["self"]
` + head + `
[self]
addr = "127.0.0.1:7443"
server_name = "h1.hosts.test"
gate_host = "h1.hosts.test"
ca_file = "/etc/bugnet/self-ca.pem"
cert_file = "/etc/bugnet/self-client.pem"

[[self.sizes]]
name = "2x2"
vcpu = 2
memory_mib = 2048
disk_gib = 10
` + tables
}

func TestSelfTableLoads(t *testing.T) {
	c, err := LoadFile(writeFile(t, selfBlock))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Providers, []string{"self"})
	eq(t, c.Self, Self{
		Addr: "62.210.129.131:7443", ServerName: "h1.hosts.bugnet.sh",
		GateHost: "h1.hosts.bugnet.sh", CAFile: "/etc/bugnet/self-ca.pem",
		CertFile: "/etc/bugnet/self-client.pem", KeyCredential: "self_client_key",
		VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700, MinOrderMicros: 1000,
		MaxLifetime: 24*time.Hour + 7*time.Minute, Sizes: wantSelfSizes,
		CertDir: "/var/lib/bugnet-certs/self-h1",
	})
	eq(t, c.MaxConcurrent["self"], 512)
	eq(t, c.CreatesPerSecond["self"], 2)
	eq(t, c.ProviderOps["self"], 20)
	eq(t, c.ReadyTimeouts["self"], time.Minute)
	eq(t, c.Pricing.Windows.CPU, 1440)
	over, ok := c.Pricing.Rule.Overhead["self"]
	eq(t, []any{over, ok}, []any{time.Duration(0), true})
	eq(t, c.Images.Self.Version, "2026.12.1")
	eq(t, c.Images.Versions(c.Providers), map[string]string{"self": "2026.12.1"})
	eq(t, c.Wallets.MaxConcurrent, 1_000_000)
}

func TestSelfDefaults(t *testing.T) {
	c, err := LoadFile(writeFile(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	// The connection settings are a deployment's, so none has a default
	eq(t, c.Self, Self{
		KeyCredential: "self_client_key", VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700,
		MinOrderMicros: 1000, MaxLifetime: 24*time.Hour + 7*time.Minute,
		CertDir: "/var/lib/bugnet-certs/self-h1",
	})
	eq(t, c.MaxConcurrent["self"], 512)
	eq(t, c.CreatesPerSecond["self"], 2)
	eq(t, c.ProviderOps["self"], 20)
	eq(t, c.ReadyTimeouts["self"], time.Minute)
	eq(t, slices.Contains(c.Providers, "self"), false)
	empty, err := LoadFile(writeFile(t, "[self]\nkey_credential = \"\"\nmax_lifetime = \"\"\n"+
		"ready_timeout = \"\"\ncert_dir = \"\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, empty.Self, c.Self)
	eq(t, empty.ReadyTimeouts["self"], time.Minute)
}

func TestSelfPricesNeverZero(t *testing.T) {
	for _, key := range []string{"vcpu_hour_price_micros", "gib_hour_price_micros"} {
		for _, v := range []string{"0", "-1", "100000001"} {
			msg := problem(t, "[self]\n"+key+" = "+v+"\n")
			want := "self." + key + " must be 1 to 100000000"
			if !strings.Contains(msg, want) {
				t.Errorf("%s = %s gave %q, want %q", key, v, msg, want)
			}
		}
	}
	for _, v := range []string{"-1", "100000001"} {
		msg := problem(t, "[self]\nmin_order_micros = "+v+"\n")
		if want := "self.min_order_micros must be 0 to 100000000"; !strings.Contains(msg, want) {
			t.Errorf("min_order_micros = %s gave %q, want %q", v, msg, want)
		}
	}
	// Decision 12.1 a sells with no least price, and c at 3500 and 1800
	for _, doc := range []string{
		"[self]\nmin_order_micros = 0\n",
		"[self]\nvcpu_hour_price_micros = 3500\ngib_hour_price_micros = 1800\n",
	} {
		if _, err := LoadFile(writeFile(t, doc)); err != nil {
			t.Errorf("%q: %v", doc, err)
		}
	}
}

func TestSelfInFeatureLists(t *testing.T) {
	c, err := LoadFile(writeFile(t, selfListed("", `
[previews]
providers = ["self"]

[secrets]
providers = ["self"]

[pricing.overhead]
self = "0s"

[images]
accept = ["2026.12.1"]
exempt = ["local", "self"]

[images.self]
version = "2026.12.1"
`)))
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string][]string{
		"providers": c.Providers, "previews.providers": c.Previews.Providers,
		"secrets.providers": c.Secrets.Providers,
	} {
		if !slices.Equal(got, []string{"self"}) {
			t.Errorf("%s gave %v, want self", name, got)
		}
	}
	eq(t, c.Images.Exempt, []string{"local", "self"})
	eq(t, c.Images.Accept, []string{"2026.12.1"})
	eq(t, c.Pricing.Rule.Overhead, map[string]time.Duration{"self": 0})
}

// TestSelfRefusedWhereItCannotServe is one row for each list or switch self never takes
func TestSelfRefusedWhereItCannotServe(t *testing.T) {
	pool := "[[pools.pool]]\nprovider = %q\nsize = \"2x2\"\nmax = 1\n"
	runGPUChecks(t, map[string]gpuCheck{
		"ssh": {
			pass:   "[ssh]\nproviders = [\"e2b\"]\n",
			refuse: "[ssh]\nproviders = [\"e2b\", \"self\"]\n",
			want:   "ssh.providers may not list self",
		},
		"hooks": {
			pass:   "[hooks]\nproviders = [\"e2b\"]\n",
			refuse: "[hooks]\nproviders = [\"e2b\", \"self\"]\n",
			want:   "hooks.providers may not list self",
		},
		"pool": {
			pass:   fmt.Sprintf(pool, "boxd"),
			refuse: fmt.Sprintf(pool, "self"),
			want:   "pools.pool[0].provider self cannot keep a pool",
		},
		"reserve": {
			pass:   "[reserve]\nspeculative_providers = [\"e2b\"]\n",
			refuse: "[reserve]\nspeculative_providers = [\"e2b\", \"self\"]\n",
			want:   "reserve.speculative_providers cannot list self",
		},
		"harden required": {
			pass:   "[self]\nharden_required = true\n",
			refuse: "[self]\nharden_required = false\n",
			want:   "self.harden_required must stay true",
		},
		"harden no gateway": {
			pass:   "[self]\nharden_no_gateway = true\n",
			refuse: "[self]\nharden_no_gateway = false\n",
			want:   "self.harden_no_gateway must stay true",
		},
		"harden allow gateway": {
			pass:   "[self]\nharden_allow = [\"198.51.100.7\"]\n",
			refuse: "[self]\nharden_allow = [\"198.51.100.7\", \"169.254.0.22\"]\n",
			want:   "self.harden_allow entry 2 overlaps 169.254.0.0/16, where a VM reaches",
		},
		"harden allow slots": {
			pass:   "[self]\nharden_allow = [\"10.13.0.0/16\"]\n",
			refuse: "[self]\nharden_allow = [\"10.13.0.0/16\", \"10.0.0.0/8\"]\n",
			want:   "self.harden_allow entry 2 overlaps 10.12.0.0/16, where a VM reaches",
		},
		"harden allow everything": {
			pass:   "[self]\nharden_allow = [\"198.51.100.0/24\", \"::/0\"]\n",
			refuse: "[self]\nharden_allow = [\"0.0.0.0/0\"]\n",
			want:   "self.harden_allow entry 1 overlaps 169.254.0.0/16",
		},
		"harden allow server": {
			pass: "[self]\naddr = \"h1.example.net:7443\"\n" +
				"harden_allow = [\"203.0.113.0/24\"]\n",
			refuse: "[self]\naddr = \"203.0.113.10:7443\"\n" +
				"harden_allow = [\"203.0.113.0/24\"]\n",
			want: "self.harden_allow entry 1 overlaps 203.0.113.10/32",
		},
	})
}

func TestSelfHardenRule(t *testing.T) {
	c, err := LoadFile(writeFile(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	// The VM's gateway is the host, so harden blocks it like any other address
	eq(t, c.Hardening.Rules["self"], HardenRule{Required: true, Allow: []string{}, NoGateway: true})
	c, err = LoadFile(writeFile(t, "[self]\nharden_allow = [\"198.51.100.7\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Hardening.Rules["self"], HardenRule{
		Required: true, Allow: []string{"198.51.100.7/32"}, NoGateway: true,
	})
}

func TestSelfImageVersionAlone(t *testing.T) {
	c, err := LoadFile(writeFile(t, selfListed("", `
[images.self]
version = "2026.12.1"
os = "ubuntu-24.04"
tools = { git = "2.43", python3 = "3.12", docker = "none" }
`)))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Images.Self, ProviderImage{
		Version: "2026.12.1", OS: "ubuntu-24.04",
		Tools: map[string]string{"git": "2.43", "python3": "3.12", "docker": "none"},
	})
	eq(t, c.ImageTools["self"], ImageTools{Git: "2.43", Python3: "3.12", Docker: "none"})
	got, ok := c.Images.Of("self")
	eq(t, ok, true)
	eq(t, got, c.Images.Self)
	// The daemon keeps its templates by version, so no artifact names the image
	for doc, want := range map[string]string{
		"[images.self]\nversion = \"2026.12.1\"\nref = \"x\"\n": "images.self names no ref",
		"[images.self]\nrefs = { 2x2 = \"x\" }\n":               "images.self names no ref",
		"[images.self]\nversion = \"2026.12\"\n":                "images.self.version",
	} {
		if msg := problem(t, doc); !strings.Contains(msg, want) {
			t.Errorf("%q gave %q, want %q", doc, msg, want)
		}
	}
}

func TestSelfSettingsRefused(t *testing.T) {
	cases := map[string]struct{ doc, want string }{
		"addr without a port": {"[self]\naddr = \"62.210.129.131\"\n",
			"self.addr must be host:port"},
		"addr port zero": {"[self]\naddr = \"62.210.129.131:0\"\n", "self.addr must be host:port"},
		"server name in capitals": {"[self]\nserver_name = \"H1.hosts.bugnet.sh\"\n",
			"self.server_name must be a lowercase host name"},
		"server name an address": {"[self]\nserver_name = \"62.210.129.131\"\n",
			"self.server_name must be a lowercase host name"},
		"gate host a URL": {"[self]\ngate_host = \"https://h1.hosts.bugnet.sh\"\n",
			"self.gate_host must be a lowercase host name"},
		"credential a path": {"[self]\nkey_credential = \"keys/self\"\n",
			"self.key_credential must be a credential name"},
		"credential hidden": {"[self]\nkey_credential = \".key\"\n",
			"self.key_credential must be a credential name"},
		"lifetime negative": {"[self]\nmax_lifetime = \"-1h\"\n", "self.max_lifetime"},
		"lifetime a word":   {"[self]\nmax_lifetime = \"a day\"\n", "self.max_lifetime"},
		"ready short":       {"[self]\nready_timeout = \"59s\"\n", "self.ready_timeout"},
		"max concurrent":    {"[self]\nmax_concurrent = -1\n", "self.max_concurrent"},
		"creates":           {"[self]\ncreates_per_second = -1\n", "self.creates_per_second"},
		"ops":               {"[self]\nops_per_second = -1\n", "self.ops_per_second"},
		"harden allow":      {"[self]\nharden_allow = [\"h1\"]\n", "self.harden_allow entry 1"},
		"harden kind":       {"[self]\nharden_required = 1\n", "self.harden_required"},
		"size name": {"[[self.sizes]]\nname = \"2X2\"\nvcpu = 2\nmemory_mib = 2048\n" +
			"disk_gib = 10\n", "self.sizes entry 1 name must be 1 to 32 lowercase"},
		"size twice": {"[[self.sizes]]\nname = \"2x2\"\nvcpu = 2\nmemory_mib = 2048\n" +
			"disk_gib = 10\n[[self.sizes]]\nname = \"2x2\"\nvcpu = 4\nmemory_mib = 4096\n" +
			"disk_gib = 10\n", "self.sizes entry 2 repeats the name of entry 1"},
		"size no vcpu": {"[[self.sizes]]\nname = \"2x2\"\nmemory_mib = 2048\ndisk_gib = 10\n",
			"self.sizes entry 1 vcpu must be 1 to 256"},
		"size huge vcpu": {"[[self.sizes]]\nname = \"2x2\"\nvcpu = 257\nmemory_mib = 2048\n" +
			"disk_gib = 10\n", "self.sizes entry 1 vcpu must be 1 to 256"},
		"size no memory": {"[[self.sizes]]\nname = \"2x2\"\nvcpu = 2\ndisk_gib = 10\n",
			"self.sizes entry 1 memory_mib must be 1 to 1048576"},
		"size no disk": {"[[self.sizes]]\nname = \"2x2\"\nvcpu = 2\nmemory_mib = 2048\n",
			"self.sizes entry 1 disk_gib must be 1 to 65536"},
		"size unknown key": {"[[self.sizes]]\nname = \"2x2\"\ngpus = 1\n",
			"self.sizes.gpus is not a setting"},
	}
	for name, c := range cases {
		if msg := problem(t, c.doc); !strings.Contains(msg, c.want) {
			t.Errorf("%s: %q, want %q", name, msg, c.want)
		}
	}
	// An entry is never quoted, since a secret could have been pasted there
	const secret = "pastedsecretvalue"
	for _, doc := range []string{
		"[self]\naddr = \"" + secret + "\"\n", "[self]\nkey_credential = \"/" + secret + "\"\n",
		"[self]\nserver_name = \"" + secret + "!\"\n",
		"[[self.sizes]]\nname = \"" + secret + "!\"\nvcpu = 1\nmemory_mib = 1\ndisk_gib = 1\n",
	} {
		if msg := problem(t, doc); strings.Contains(msg, secret) {
			t.Errorf("%q: the error quotes the value: %q", doc, msg)
		}
	}
}

func TestSelfRequiredWhileListed(t *testing.T) {
	if _, err := LoadFile(writeFile(t, selfListed("", ""))); err != nil {
		t.Fatal(err)
	}
	full := selfListed("", "")
	for _, key := range []string{"addr", "server_name", "gate_host", "ca_file", "cert_file"} {
		doc := dropLine(full, key)
		msg := problem(t, doc)
		want := "self." + key + " is required while providers lists self"
		if !strings.Contains(msg, want) {
			t.Errorf("no %s gave %q, want %q", key, msg, want)
		}
	}
	noSizes, _, _ := strings.Cut(full, "[[self.sizes]]")
	msg := problem(t, noSizes)
	if want := "self.sizes must name at least one size while providers lists self"; !strings.
		Contains(msg, want) {
		t.Errorf("no sizes gave %q, want %q", msg, want)
	}
	// Unlisted, the table may stay as empty as the defaults leave it
	unlisted := "providers = [\"e2b\"]\n[self]\naddr = \"\"\n"
	if _, err := LoadFile(writeFile(t, unlisted)); err != nil {
		t.Fatal(err)
	}
}

// dropLine drops the line of doc that sets key
func dropLine(doc, key string) string {
	var out []string
	for line := range strings.SplitSeq(doc, "\n") {
		if !strings.HasPrefix(line, key+" = ") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

func TestSelfPathsResolve(t *testing.T) {
	c, err := LoadFile(writeFile(t, "[self]\nca_file = \"self-ca.pem\"\ncert_file = \"c.pem\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{c.Self.CAFile, c.Self.CertFile} {
		if !strings.HasPrefix(p, "/") {
			t.Errorf("path %s, want an absolute path", p)
		}
	}
	eq(t, strings.HasSuffix(c.Self.CAFile, "/self-ca.pem"), true)
	c, err = LoadFile(writeFile(t, "[self]\ncert_dir = \"certs/self-h1\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(c.Self.CertDir) || !strings.HasSuffix(c.Self.CertDir, "/certs/self-h1") {
		t.Errorf("cert_dir %s, want an absolute path", c.Self.CertDir)
	}
	c, err = LoadFile(writeFile(t, "[self]\ncert_dir = \"/srv/certs/h1\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Self.CertDir, "/srv/certs/h1")
}

func TestSelfHeartbeatURL(t *testing.T) {
	path := writeFile(t, serving(t))
	c, err := Load(path, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.SelfHeartbeatURL, "")
	const ping = "https://hc-ping.example/7f0c1e2a-secret-uuid"
	c, err = Load(path, env(map[string]string{"SELF_HEARTBEAT_URL": ping}))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.SelfHeartbeatURL, ping)
	for name, v := range map[string]string{
		"plain http":   "http://hc-ping.example/7f0c1e2a-secret-uuid",
		"no scheme":    "hc-ping.example/7f0c1e2a-secret-uuid",
		"no host":      "https:///7f0c1e2a-secret-uuid",
		"a user":       "https://u:7f0c1e2a-secret-uuid@hc-ping.example/x",
		"a bad escape": "https://hc-ping.example/%zz-7f0c1e2a-secret-uuid",
	} {
		over := map[string]string{"SELF_HEARTBEAT_URL": v}
		_, err := Load(path, env(over))
		if err == nil || !strings.Contains(err.Error(), "SELF_HEARTBEAT_URL must be an https URL") {
			t.Errorf("%s: %v, want an error naming SELF_HEARTBEAT_URL", name, err)
			continue
		}
		if strings.Contains(err.Error(), "secret-uuid") {
			t.Errorf("%s: the error quotes the address: %v", name, err)
		}
	}
	// The address is a secret, so the file may not hold it
	msg := problem(t, "[self]\nheartbeat_url = \""+ping+"\"\n")
	want := "self.heartbeat_url is a secret, set SELF_HEARTBEAT_URL in the environment instead"
	if !strings.Contains(msg, want) || strings.Contains(msg, "secret-uuid") {
		t.Errorf("heartbeat_url in the file gave %q, want %q", msg, want)
	}
}

func TestExampleTomlWritesEverySelfKey(t *testing.T) {
	doc, err := outline([]byte(committed(t, "example.toml")))
	if err != nil {
		t.Fatal(err)
	}
	for table, schema := range map[string]reflect.Type{
		"self": reflect.TypeFor[selfFile](), "self.sizes": reflect.TypeFor[SelfSize](),
	} {
		for i := range schema.NumField() {
			path := slices.Concat(strings.Split(table, "."),
				[]string{schema.Field(i).Tag.Get("toml")})
			if !writes(doc, path) {
				t.Errorf("config/example.toml does not write %s", strings.Join(path, "."))
			}
		}
	}
	for _, key := range []string{"version", "os", "tools"} {
		if path := []string{"images", "self", key}; !writes(doc, path) {
			t.Errorf("config/example.toml does not write %s", strings.Join(path, "."))
		}
	}
	example := loadExample(t)
	eq(t, example.Self.Sizes, wantSelfSizes)
}
