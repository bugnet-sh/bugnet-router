package catalog_test

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/providers"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// upHealth reports every provider healthy
type upHealth struct{}

func (upHealth) Healthy(string) bool           { return true }
func (upHealth) ReadyP95(string) time.Duration { return 0 }

// productionEngine builds production's providers from its settings, each with a stand-in key
func productionEngine(t *testing.T) (*placement.Engine, config.Config) {
	t.Helper()
	reg, cfg := productionRegistry(t)
	return placement.New(reg, upHealth{}, nil), cfg
}

// productionRegistry builds production's providers from its settings with stand-in secrets
func productionRegistry(t *testing.T) (*provider.Registry, config.Config) {
	t.Helper()
	return productionRegistryWith(t, nil)
}

// productionRegistryWith builds production's providers after set, if not nil, changes the settings
func productionRegistryWith(
	t *testing.T, set func(*config.Config),
) (*provider.Registry, config.Config) {
	t.Helper()
	cfg, err := config.LoadFile("../../deploy/vps/config/router.toml")
	if err != nil {
		t.Fatal(err)
	}
	if set != nil {
		set(&cfg)
	}
	cfg.ProviderKeys = map[string]string{}
	for _, name := range cfg.Providers {
		cfg.ProviderKeys[name] = "stand-in-key"
	}
	cfg.ProviderSeeds = map[string][]byte{"lium": make([]byte, 32)}
	// self reads stand-in TLS files and its key credential, and never dials the real daemon
	files := testenv.SelfTLS(t, cfg.Self.KeyCredential)
	cfg.Self.CAFile, cfg.Self.CertFile = files.CAFile, files.CertFile
	cfg.Self.Addr = testenv.ClosedAddr(t)
	t.Setenv("CREDENTIALS_DIRECTORY", files.CredentialsDir)
	reg, err := providers.Build(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, p := range reg.Ordered() {
			if c, ok := provider.As[io.Closer](p); ok {
				_ = c.Close()
			}
		}
	})
	if len(reg.Ordered()) == 0 {
		t.Fatal("production runs no provider")
	}
	return reg, cfg
}

// TestProductionCatalog holds each package to a live price that lands on a production server
func TestProductionCatalog(t *testing.T) {
	c, err := catalog.Load("../../config/packages.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.All()) == 0 {
		t.Fatal("the production catalog sells nothing")
	}
	e, cfg := productionEngine(t)
	if cfg.Pricing.Rule.MarkupBP != 1000 {
		t.Fatalf("production marks cost up %d bp, want 1000", cfg.Pricing.Rule.MarkupBP)
	}
	for _, p := range c.All() {
		if p.Resources.GPUCount > 0 {
			// Lium prices each live node, TestProductionGPUPackagesLandOnLium checks the sizes
			continue
		}
		if p.FixedPrice {
			t.Errorf("package %s sets price_micros, production quotes every package live", p.ID)
		}
		in := placement.Inputs{
			Package: p, Rule: cfg.Pricing.Rule, ImageAccept: cfg.Images.Accept,
		}
		if len(e.Lands(in)) == 0 {
			t.Errorf("package %s lands on no production server", p.ID)
		}
	}
}

// TestProductionCatalogAtTheCut lands every CPU package on self alone and xlarge on its 4x12 size
func TestProductionCatalogAtTheCut(t *testing.T) {
	c, err := catalog.Load("../../config/packages.json")
	if err != nil {
		t.Fatal(err)
	}
	e, cfg := productionEngine(t)
	for _, p := range c.All() {
		if p.Resources.GPUCount > 0 {
			continue
		}
		in := placement.Inputs{Package: p, Rule: cfg.Pricing.Rule, ImageAccept: cfg.Images.Accept}
		if got := landed(e.Lands(in)); len(got) != 1 || !strings.HasPrefix(got[0], "self ") {
			t.Errorf("package %s lands on %q, want self alone", p.ID, got)
		}
	}
	x, ok := c.Get("xlarge-10m")
	want := provider.Resources{VCPU: 4, MemoryMiB: 12288, DiskGiB: 100}
	if !ok || x.Resources != want {
		t.Fatalf("xlarge-10m is %+v, want %+v", x.Resources, want)
	}
	in := placement.Inputs{Package: x, Rule: cfg.Pricing.Rule, ImageAccept: cfg.Images.Accept}
	if got := landed(e.Lands(in)); len(got) != 1 || got[0] != "self 4x12" {
		t.Errorf("xlarge-10m lands on %q, want self 4x12", got)
	}
}

// TestProductionSettingsAtTheCut holds each stage 1 setting to the decision behind it
func TestProductionSettingsAtTheCut(t *testing.T) {
	cfg, err := config.LoadFile("../../deploy/vps/config/router.toml")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []struct {
		name string
		ok   bool
	}{
		{"self first in providers (spec 10 stage 1)", len(cfg.Providers) > 0 &&
			cfg.Providers[0] == "self"},
		{"self in previews.providers", slices.Contains(cfg.Previews.Providers, "self")},
		{"self in secrets.providers", slices.Contains(cfg.Secrets.Providers, "self")},
		{"wallets.max_concurrent at no cap (12.9)", cfg.Wallets.MaxConcurrent == 1000000},
		{"abuse.self_degraded provider_failed (2.8)", cfg.Abuse.SelfDegraded == "provider_failed"},
		{"abuse.self_abuse control_lost (12.15 a)", cfg.Abuse.SelfAbuse == "control_lost"},
		{"abuse.self_crash_outage false (R12)", !cfg.Abuse.SelfCrashOutage},
		{"self.ops_per_second 500 (R34)", cfg.ProviderOps["self"] == 500},
		{"self.max_lifetime 24h7m (12.5 c)", cfg.Self.MaxLifetime == 24*time.Hour+7*time.Minute},
	} {
		if !s.ok {
			t.Errorf("production misses %s", s.name)
		}
	}
}

// TestSelfImageTools holds [images.self]'s os and tools to the build record of its version
func TestSelfImageTools(t *testing.T) {
	cfg, err := config.LoadFile("../../deploy/vps/config/router.toml")
	if err != nil {
		t.Fatal(err)
	}
	self := cfg.Images.Self
	name := fmt.Sprintf("../../deploy/image/builds/%s-%s.json", cfg.Images.Channel, self.Version)
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var rec struct {
		Version string `json:"version"`
		Self    struct {
			OS    string            `json:"os"`
			Tools map[string]string `json:"tools"`
		} `json:"self"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Version != self.Version || rec.Self.OS == "" || len(rec.Self.Tools) == 0 {
		t.Fatalf("%s names no self os and tools for %s", name, self.Version)
	}
	if self.OS != rec.Self.OS {
		t.Errorf("[images.self] os is %q, the record's %q", self.OS, rec.Self.OS)
	}
	if !maps.Equal(self.Tools, rec.Self.Tools) {
		t.Errorf("[images.self.tools] is %v, the record's %v", self.Tools, rec.Self.Tools)
	}
	r := rec.Self.Tools
	want := config.ImageTools{Git: r["git"], Tar: r["tar"], Python3: r["python3"],
		Node: r["node"], Docker: r["docker"]}
	if got := cfg.ImageTools["self"]; got != want {
		t.Errorf("the estimator reads self's tools as %+v, want %+v", got, want)
	}
}

// landed names each landing's provider and size
func landed(lands []placement.Landing) []string {
	var out []string
	for _, l := range lands {
		out = append(out, l.Provider.Name()+" "+l.Size.Name)
	}
	return out
}

// TestProductionWindows holds each production start package's longest window to a server, under
// the shipped settings, the kill switch and the founder's longest windows
func TestProductionWindows(t *testing.T) {
	c, err := catalog.Load("../../config/packages.json")
	if err != nil {
		t.Fatal(err)
	}
	reg, cfg := productionRegistry(t)
	most := catalog.Windows{CPU: 1440, GPU: 110}
	if w := cfg.Pricing.Windows; w.CPU > most.CPU || w.GPU > most.GPU {
		t.Fatalf("production windows %+v, want at most %+v", w, most)
	}
	e := placement.New(reg, upHealth{}, nil)
	caps := map[string]provider.Capabilities{}
	for _, p := range reg.Ordered() {
		caps[p.Name()] = reg.Capabilities(p)
	}
	lium, ok := caps["lium"]
	// Lium already runs the 110-minute window a top-up would turn on
	if !ok || lium.MaxLifetime < 110*time.Minute+placement.LifetimeSlack {
		t.Errorf("lium runs %s at most, want 110m and the slack", lium.MaxLifetime)
	}
	// self runs the day-long CPU window the cut sells, and 2 minutes of boot before ready
	day := time.Duration(most.CPU)*time.Minute + placement.LifetimeSlack + 2*time.Minute
	if self, ok := caps["self"]; !ok || self.MaxLifetime < day {
		t.Errorf("self runs %s at most, want %d minutes, the slack and the boot", self.MaxLifetime,
			most.CPU)
	}
	if got := placement.LongestRun(caps["e2b"].MaxLifetime, 10, 120); got != 50 {
		t.Errorf("e2b's longest 10-minute window is %d, want 50", got)
	}
	for _, ws := range []catalog.Windows{cfg.Pricing.Windows, {CPU: 10, GPU: 10}, most} {
		starts := 0
		for _, p := range c.All() {
			if p.ExtensionOf != "" {
				continue
			}
			starts++
			top := ws.Cap(p)
			w, ok := p.Window(top)
			if !ok {
				t.Errorf("package %s refuses its own longest window %d under %+v", p.ID, top, ws)
				continue
			}
			if p.Resources.GPUCount > 0 {
				// Lium prices each live node, so the window is held to its lifetime alone
				if placement.LongestRun(lium.MaxLifetime, p.Minutes, top) != top {
					t.Errorf("package %s's %d-minute window does not fit lium", p.ID, w.Minutes)
				}
				continue
			}
			in := placement.Inputs{
				Package: w, Rule: cfg.Pricing.Rule, ImageAccept: cfg.Images.Accept,
			}
			if len(e.Lands(in)) == 0 {
				t.Errorf("package %s's %d-minute window lands on no production server", p.ID,
					w.Minutes)
			}
		}
		if starts == 0 {
			t.Fatal("the production catalog sells no start package")
		}
	}
}

// TestProductionExtensions holds every base package to one extension at its own rate
func TestProductionExtensions(t *testing.T) {
	c, err := catalog.Load("../../config/packages.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, base := range c.All() {
		if base.ExtensionOf != "" {
			continue
		}
		var found []catalog.Package
		for _, p := range c.All() {
			if p.ExtensionOf == base.ID {
				found = append(found, p)
			}
		}
		if len(found) != 1 {
			t.Errorf("package %s has %d extensions, want 1", base.ID, len(found))
			continue
		}
		ext := found[0]
		if ext.ID != base.ID+"-more" || ext.Resources != base.Resources ||
			ext.Minutes != base.Minutes {
			t.Errorf("extension %s differs from %s in id, resources or minutes",
				ext.ID, base.ID)
		}
	}
}
