package providers_test

import (
	"runtime"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/providers"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// TestUnlistedBuildsAProviderOutOfProviders builds a dropped provider once from its settings
func TestUnlistedBuildsAProviderOutOfProviders(t *testing.T) {
	cfg := load(t, `providers = ["local"]
[local]
enabled = true
root = "`+t.TempDir()+`"
runner = "/opt/bugnet-run"
hourly_micros = 2500
`, map[string]string{"boat": "boat_test", "boxd": "bxd_test", "e2b": "e2b_test"})
	u := providers.NewUnlisted(cfg, nil, nil)
	t.Cleanup(func() { _ = u.Close() })

	// Each builds from its key alone, as at stage 3 once their tables are gone
	for _, name := range []string{"boat", "boxd", "e2b"} {
		p, err := u.Get(name)
		if err != nil || p.Name() != name {
			t.Fatalf("%s: %v, %v, want its adapter", name, p, err)
		}
		if again, err := u.Get(name); err != nil || again != p {
			t.Fatalf("%s again: %v, %v, want the adapter built the first time", name, again, err)
		}
	}
	for name, want := range map[string]string{
		"koyeb": "KOYEB_API_TOKEN",
		"nope":  "nope has no adapter",
		"local": "local is in providers",
	} {
		for range 2 {
			if p, err := u.Get(name); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %v, %v, want an error naming %q", name, p, err, want)
			}
		}
	}
}

// TestUnlistedCloseStopsWhatItBuilt stops a built adapter's background reads and builds no more
func TestUnlistedCloseStopsWhatItBuilt(t *testing.T) {
	swapNet(t, liumAnswers)
	settings := strings.NewReplacer(
		"providers = [\"lium\"]\n[limits_poll]", "providers = [\"boxd\"]\n[limits_poll]",
		"[ssh]\nproviders = [\"lium\"]\n", "",
	).Replace(liumSettings)
	cfg := load(t, settings, map[string]string{"boxd": "bxd_test", "lium": "lium_test"})
	cfg.ProviderSeeds = seeds("lium")
	u := providers.NewUnlisted(cfg, nil, nil)
	p, err := u.Get("lium")
	if err != nil || p.Name() != "lium" {
		t.Fatalf("lium: %v, %v, want its adapter", p, err)
	}
	const started = "github.com/bugnet-sh/bugnet-router/internal/provider/lium.New"
	if !running(started) {
		t.Fatal("lium's listing loop never started")
	}
	if err := u.Close(); err != nil {
		t.Fatal(err)
	}
	if !testenv.GoroutinesGone(started) {
		t.Error("lium's listing loop still runs after Close")
	}
	if p, err := u.Get("e2b"); err == nil {
		t.Errorf("e2b after Close: %v, want a refusal", p)
	}
}

// running reports whether a goroutine fn started is alive now
func running(fn string) bool {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Contains(string(buf[:n]), "created by "+fn+" in goroutine ")
}
