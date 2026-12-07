package providers

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/self"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// selfConfig lists self with stand-in TLS files, its daemon at an address nothing answers on
func selfConfig(t *testing.T, files testenv.SelfFiles, tables string) config.Config {
	t.Helper()
	return settings(t, `providers = ["self"]

[pricing]
markup = 0.10

[previews]
providers = ["self"]

[self]
addr = "`+testenv.ClosedAddr(t)+`"
server_name = "h1.hosts.test"
gate_host = "h1.hosts.test"
ca_file = "`+files.CAFile+`"
cert_file = "`+files.CertFile+`"
ready_timeout = "90s"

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

[images.self]
version = "2026.12.1"
`+tables)
}

func TestSelfKeyFromCredentials(t *testing.T) {
	files := testenv.SelfTLS(t, "self_client_key")
	cfg := selfConfig(t, files, "")
	t.Setenv("CREDENTIALS_DIRECTORY", files.CredentialsDir)
	reg, err := Build(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, ok := reg.Get("self")
	if !ok {
		t.Fatalf("registry %v lacks self", reg.Ordered())
	}
	t.Cleanup(func() { closeAll([]provider.Provider{p}) })
	if _, ok := provider.As[provider.Gater](p); !ok || !reg.Capabilities(p).Preview {
		t.Errorf("self capabilities %+v, want previews through its gate route",
			reg.Capabilities(p))
	}
	if got := p.Capabilities().MaxLifetime; got != 24*time.Hour+7*time.Minute {
		t.Errorf("self lives %v at most, want 24h7m", got)
	}
	size, ok := p.SizeFor(provider.Resources{VCPU: 2, MemoryMiB: 2048, DiskGiB: 10})
	if !ok || size.Name != "2x2" || p.HourlyCostMicros(size) != 2909 {
		t.Errorf("small lands on %+v at %d an hour, want 2x2 at 2909", size,
			p.HourlyCostMicros(size))
	}
	eq(t, reg.ImageVersion(p), "2026.12.1")

	s, err := selfSettings(cfg, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	eq(t, s.KeyFile, filepath.Join(files.CredentialsDir, "self_client_key"))
	eq(t, s.ImageVersion, "2026.12.1")

	// A credential under another name reads the file it names
	other := testenv.SelfTLS(t, "dev_client_key")
	named := selfConfig(t, other, "")
	named.Self.KeyCredential = "dev_client_key"
	s, err = selfSettings(named, env(map[string]string{
		"CREDENTIALS_DIRECTORY": other.CredentialsDir}))
	if err != nil || s.KeyFile != filepath.Join(other.CredentialsDir, "dev_client_key") {
		t.Fatalf("key file %q, %v, want dev_client_key", s.KeyFile, err)
	}

	// A directory under the credential's name holds no key
	holder := t.TempDir()
	if err := os.Mkdir(filepath.Join(holder, "self_client_key"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		vars map[string]string
		want string
	}{
		"unset": {nil, "self.key_credential needs $CREDENTIALS_DIRECTORY, which is not set"},
		"empty": {map[string]string{"CREDENTIALS_DIRECTORY": ""},
			"self.key_credential needs $CREDENTIALS_DIRECTORY, which is not set"},
		"file missing": {map[string]string{"CREDENTIALS_DIRECTORY": t.TempDir()},
			"self.key_credential names a file under $CREDENTIALS_DIRECTORY that is missing"},
		"a directory": {map[string]string{"CREDENTIALS_DIRECTORY": holder},
			"self.key_credential names a file under $CREDENTIALS_DIRECTORY that is not a " +
				"regular file"},
	} {
		_, err := selfSettings(cfg, env(c.vars))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error with %q", name, err, c.want)
		}
	}

	// Build refuses the same way, from the process environment
	t.Setenv("CREDENTIALS_DIRECTORY", "")
	if err := os.Unsetenv("CREDENTIALS_DIRECTORY"); err != nil {
		t.Fatal(err)
	}
	if _, err := Build(cfg, nil, nil); err == nil ||
		!strings.Contains(err.Error(), "self.key_credential") {
		t.Errorf("build without the credentials directory gave %v, want it naming "+
			"self.key_credential", err)
	}
	t.Setenv("CREDENTIALS_DIRECTORY", t.TempDir())
	if _, err := Build(cfg, nil, nil); err == nil ||
		!strings.Contains(err.Error(), "self.key_credential") {
		t.Errorf("build without the key file gave %v, want it naming self.key_credential", err)
	}
}

func TestSelfSettingsCarryEverySetting(t *testing.T) {
	var cfg config.Config
	cfg.Self = config.Self{
		Addr: "62.210.129.131:7443", ServerName: "h1.hosts.bugnet.sh",
		GateHost: "h1.hosts.bugnet.sh", CAFile: "/etc/bugnet/self-ca.pem",
		CertFile: "/etc/bugnet/self-client.pem", KeyCredential: "self_client_key",
		VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700, MinOrderMicros: 1000,
		MaxLifetime: 24*time.Hour + 7*time.Minute,
		Sizes: []config.SelfSize{
			{Name: "canary", VCPU: 1, MemoryMiB: 512, DiskGiB: 4},
			{Name: "4x12", VCPU: 4, MemoryMiB: 12288, DiskGiB: 100},
		},
	}
	cfg.Pricing.Rule.MarkupBP = 1000
	cfg.ReadyTimeouts = map[string]time.Duration{"self": 2 * time.Minute}
	cfg.Images.Self = config.ProviderImage{Version: "2026.12.1"}
	dir := t.TempDir()
	key := filepath.Join(dir, "self_client_key")
	if err := os.WriteFile(key, []byte("stand-in"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := selfSettings(cfg, env(map[string]string{"CREDENTIALS_DIRECTORY": dir}))
	if err != nil {
		t.Fatal(err)
	}
	want := self.Settings{
		Addr: "62.210.129.131:7443", ServerName: "h1.hosts.bugnet.sh",
		GateHost: "h1.hosts.bugnet.sh", CAFile: "/etc/bugnet/self-ca.pem",
		CertFile: "/etc/bugnet/self-client.pem", KeyFile: key, ImageVersion: "2026.12.1",
		VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700, MinOrderMicros: 1000,
		MarkupBP: 1000, MaxLifetime: 24*time.Hour + 7*time.Minute,
		ReadyTimeout: 2 * time.Minute,
		Sizes: []provider.Size{
			{Name: "canary", Resources: provider.Resources{VCPU: 1, MemoryMiB: 512, DiskGiB: 4}},
			{Name: "4x12", Resources: provider.Resources{
				VCPU: 4, MemoryMiB: 12288, DiskGiB: 100}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("self settings %+v, want %+v", got, want)
	}
}

// env stands in for the process environment, holding vars alone
func env(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := vars[k]; return v, ok }
}

// eq fails the test when got and want differ
func eq[T any](t *testing.T, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
