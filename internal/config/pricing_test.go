package config

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
)

func TestPricingDefaults(t *testing.T) {
	c, err := LoadFile(writeFile(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	if c.Pricing.Rule.MarkupBP != 1000 || len(c.Pricing.Rule.Overhead) != 0 ||
		c.Pricing.QuoteHold != 45*time.Minute || c.Pricing.QuoteRiseMicros != 30000 {
		t.Fatalf("pricing defaults %+v", c.Pricing)
	}
	eq(t, c.Pricing.Windows, catalog.Windows{CPU: 120, GPU: 110})
	if c.Boxd.USDPerEUR != 1.12 {
		t.Fatalf("boxd usd_per_eur %v, want 1.12", c.Boxd.USDPerEUR)
	}
}

func TestPricingSettings(t *testing.T) {
	c, err := LoadFile(writeFile(t, `[pricing]
markup = 0.1234
quote_hold = "1h"
quote_rise_micros = 1000000

[pricing.overhead]
boat = "10s"
e2b = "0s"

[boxd]
usd_per_eur = 1.2
`))
	if err != nil {
		t.Fatal(err)
	}
	p := c.Pricing
	if p.Rule.MarkupBP != 1234 || p.QuoteHold != time.Hour || p.QuoteRiseMicros != 1_000_000 ||
		p.Rule.Overhead["boat"] != 10*time.Second || p.Rule.Overhead["e2b"] != 0 {
		t.Fatalf("pricing %+v", p)
	}
	if c.Boxd.USDPerEUR != 1.2 {
		t.Fatalf("boxd usd_per_eur %v", c.Boxd.USDPerEUR)
	}
	c, err = LoadFile(writeFile(t, "[pricing]\nmarkup = 0.10\n"))
	if err != nil || c.Pricing.Rule.MarkupBP != 1000 {
		t.Fatalf("markup 0.10 gave %+v, %v", c.Pricing, err)
	}
	// Both ends of the bounds load, and a rise of 0 stays 0
	c, err = LoadFile(writeFile(t, "[pricing]\nquote_hold = \"24h\"\nquote_rise_micros = 0\n"))
	if err != nil || c.Pricing.QuoteHold != 24*time.Hour || c.Pricing.QuoteRiseMicros != 0 {
		t.Fatalf("a 24h hold and no rise gave %+v, %v", c.Pricing, err)
	}
	c, err = LoadFile(writeFile(t, "[pricing]\nmax_window = \"60m\"\nmax_gpu_window = \"2h\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Pricing.Windows, catalog.Windows{CPU: 60, GPU: 120})
	c, err = LoadFile(writeFile(t, "[pricing]\nmax_window = \"24h\"\nmax_gpu_window = \"1m\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, c.Pricing.Windows, catalog.Windows{CPU: 1440, GPU: 1})
}

func TestPricingRefusals(t *testing.T) {
	for _, c := range []struct{ name, body, want string }{
		{"negative markup", "[pricing]\nmarkup = -1\n", "pricing.markup"},
		{"nan markup", "[pricing]\nmarkup = nan\n", "pricing.markup"},
		{"large markup", "[pricing]\nmarkup = 11\n", "pricing.markup"},
		{"unknown overhead", "[pricing.overhead]\nnosuch = \"1s\"\n", "nosuch"},
		{"long overhead", "[pricing.overhead]\nboat = \"6m\"\n", "pricing.overhead.boat"},
		{"negative overhead", "[pricing.overhead]\nboat = \"-1s\"\n", "pricing.overhead.boat"},
		{"bad overhead", "[pricing.overhead]\nboat = \"soon\"\n", "pricing.overhead.boat"},
		{"short hold", "[pricing]\nquote_hold = \"30s\"\n", "pricing.quote_hold"},
		{"bad hold", "[pricing]\nquote_hold = \"x\"\n", "pricing.quote_hold"},
		{"long hold", "[pricing]\nquote_hold = \"24h1s\"\n", "pricing.quote_hold"},
		{"negative rise", "[pricing]\nquote_rise_micros = -1\n", "pricing.quote_rise_micros"},
		{"large rise", "[pricing]\nquote_rise_micros = 1000001\n", "pricing.quote_rise_micros"},
		{"low rate", "[boxd]\nusd_per_eur = 0.4\n", "boxd.usd_per_eur"},
		{"high rate", "[boxd]\nusd_per_eur = 3.5\n", "boxd.usd_per_eur"},
		{"nan rate", "[boxd]\nusd_per_eur = nan\n", "boxd.usd_per_eur"},
	} {
		_, err := LoadFile(writeFile(t, c.body))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err %v, want it to name %s", c.name, err, c.want)
		}
	}
	for _, key := range []string{"max_window", "max_gpu_window"} {
		for _, v := range []string{"0s", "30s", "90s", "24h1m", "-10m", "soon"} {
			_, err := LoadFile(writeFile(t, "[pricing]\n"+key+" = \""+v+"\"\n"))
			want := "pricing." + key + " must be a whole number of minutes from 1m to 24h"
			if err == nil || !strings.Contains(err.Error(), want) ||
				strings.Contains(err.Error(), v) {
				t.Errorf("%s = %q: err %v, want it to name the key and not the value", key, v, err)
			}
		}
	}
}

func TestExampleTomlHoldsPricingDefaults(t *testing.T) {
	empty, err := LoadFile(writeFile(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, loadExample(t).Pricing, empty.Pricing)
	doc, err := outline([]byte(committed(t, "example.toml")))
	if err != nil {
		t.Fatal(err)
	}
	var written, keys []string
	for _, s := range doc {
		if len(s.path) == 2 && s.path[0] == "pricing" {
			written = append(written, s.path[1])
		}
	}
	schema := reflect.TypeFor[pricingFile]()
	for i := range schema.NumField() {
		keys = append(keys, schema.Field(i).Tag.Get("toml"))
	}
	slices.Sort(written)
	slices.Sort(keys)
	eq(t, written, keys)
}
