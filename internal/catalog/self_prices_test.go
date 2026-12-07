package catalog_test

import (
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
)

// selfPrice is one row of the cut's price table in micros under decision 12.1's a, b and c
type selfPrice struct {
	packages []string
	minutes  int
	a, b, c  int64
}

// selfPrices is the cut's price table, plan Task 35
var selfPrices = []selfPrice{
	{[]string{"small-10m", "small-10m-more"}, 10, 534, 1000, 1767},
	{[]string{"small-10m"}, 20, 1067, 1067, 3534},
	{[]string{"small-10m"}, 60, 3200, 3200, 10600},
	{[]string{"small-10m"}, 1440, 76798, 76798, 254391},
	{[]string{"medium-10m", "medium-10m-more"}, 10, 767, 1000, 2368},
	{[]string{"medium-10m"}, 60, 4600, 4600, 14200},
	{[]string{"large-10m"}, 10, 1534, 1534, 4734},
	{[]string{"large-10m"}, 60, 9200, 9200, 28400},
	{[]string{"xlarge-10m"}, 10, 2001, 2001, 5934},
	{[]string{"xlarge-10m"}, 60, 12000, 12000, 35600},
}

// TestSelfPriceTable prices the table on the production registry at the cut's b, then a and c
func TestSelfPriceTable(t *testing.T) {
	c, err := catalog.Load("../../config/packages.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, opt := range []struct {
		name  string
		set   func(*config.Self)
		price func(selfPrice) int64
	}{
		{"b", nil, func(r selfPrice) int64 { return r.b }},
		{"a", func(s *config.Self) {
			s.MinOrderMicros = 0
		}, func(r selfPrice) int64 { return r.a }},
		{"c", func(s *config.Self) {
			s.VCPUHourPriceMicros, s.GiBHourPriceMicros = 3500, 1800
		}, func(r selfPrice) int64 { return r.c }},
	} {
		reg, cfg := productionRegistryWith(t, func(cfg *config.Config) {
			if opt.set != nil {
				opt.set(&cfg.Self)
			}
		})
		e := placement.New(reg, upHealth{}, nil)
		for _, r := range selfPrices {
			for _, id := range r.packages {
				got, ok := selfPriceOf(t, e, c, cfg, id, r.minutes)
				if want := opt.price(r); !ok || got != want {
					t.Errorf("%s: %s for %d minutes costs %d on self, want %d", opt.name, id,
						r.minutes, got, want)
				}
			}
		}
		for _, p := range c.All() {
			if p.ExtensionOf != "" || p.Resources.GPUCount > 0 {
				continue
			}
			land, ok := selfLanding(e, cfg, p)
			if !ok {
				t.Errorf("%s: %s lands on no self size", opt.name, p.ID)
				continue
			}
			cs := []placement.Candidate{land.Candidate}
			if got := e.MaxWindow(cs, p.Minutes, cfg.Pricing.Windows.Cap(p)); got != 1440 {
				t.Errorf("%s: %s's max_window_minutes on self is %d, want 1440", opt.name, p.ID,
					got)
			}
		}
	}
}

// selfPriceOf prices package id for minutes on self, an extension as an extend prices it
func selfPriceOf(
	t *testing.T, e *placement.Engine, c *catalog.Catalog, cfg config.Config, id string,
	minutes int,
) (int64, bool) {
	t.Helper()
	p, ok := c.Get(id)
	if !ok {
		t.Fatalf("the catalog has no %s", id)
	}
	if p.ExtensionOf == "" {
		if minutes > cfg.Pricing.Windows.Cap(p) {
			t.Fatalf("production sells %s for at most %d minutes, not %d", id,
				cfg.Pricing.Windows.Cap(p), minutes)
		}
		w, ok := p.Window(minutes)
		if !ok {
			t.Fatalf("%s has no %d-minute window", id, minutes)
		}
		land, ok := selfLanding(e, cfg, w)
		return land.PriceMicros, ok
	}
	base, ok := c.Get(p.ExtensionOf)
	if !ok {
		t.Fatalf("the catalog has no %s, the base of %s", p.ExtensionOf, id)
	}
	land, ok := selfLanding(e, cfg, base)
	if !ok || minutes != p.Minutes {
		return 0, false
	}
	// The quote's extension option and the saga's extend price one extension alike
	quoted, err := land.ExtensionPrice(p, cfg.Pricing.Rule)
	if err != nil {
		t.Fatal(err)
	}
	extended, err := e.RentedExtensionPrice(p, "self", land.Size.Name, 0, cfg.Pricing.Rule)
	if err != nil {
		t.Fatal(err)
	}
	if quoted != extended {
		t.Errorf("%s quotes %d and extends for %d on self", id, quoted, extended)
	}
	return quoted, true
}

// selfLanding is p's landing on self under the production rule and image versions
func selfLanding(
	e *placement.Engine, cfg config.Config, p catalog.Package,
) (placement.Landing, bool) {
	in := placement.Inputs{Package: p, Rule: cfg.Pricing.Rule, ImageAccept: cfg.Images.Accept}
	for _, l := range e.Lands(in) {
		if l.Provider.Name() == "self" {
			return l, true
		}
	}
	return placement.Landing{}, false
}
