package catalog

import (
	"reflect"
	"slices"
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

func loaded(t *testing.T, packages, id string) Package {
	t.Helper()
	c, err := load(t, packages)
	if err != nil {
		t.Fatal(err)
	}
	p, ok := c.Get(id)
	if !ok {
		t.Fatalf("no package %q", id)
	}
	return p
}

func TestWindowLive(t *testing.T) {
	p := loaded(t, `{"id":"small-10m",`+smallRes+`,"minutes":10}`, "small-10m")
	w, ok := p.Window(60)
	if !ok {
		t.Fatal("a 60-minute window of a 10-minute package was refused")
	}
	if w.Minutes != 60 || w.BaseMinutes != 10 || w.ID != "small-10m" || w.FixedPrice ||
		w.PriceMicros != 0 {
		t.Fatalf("window %+v", w)
	}
	if !w.Windowed() || w.QuoteMinutes() != 60 {
		t.Fatalf("windowed %v, quote minutes %d", w.Windowed(), w.QuoteMinutes())
	}
	if w.Resources != p.Resources || w.ExtensionOf != p.ExtensionOf {
		t.Fatalf("window resources %+v, want %+v", w.Resources, p.Resources)
	}
}

func TestWindowFixedScalesPrice(t *testing.T) {
	p := loaded(t, small("small-10m", ""), "small-10m")
	w, ok := p.Window(60)
	if !ok || !w.FixedPrice || w.PriceMicros != 300000 {
		t.Fatalf("fixed 50000 to 60 minutes: %+v %v, want 300000", w, ok)
	}
}

func TestWindowScalesOwnBytes(t *testing.T) {
	p := loaded(t, small("small-10m", `,"edge": {"bytes": "4GiB",
		"bytes_per_second": "10MiB", "transfer_max_bytes": "4GiB", "egress_bytes": "1GiB",
		"egress_bytes_per_second": "4MiB", "websockets": 64},
		"egress": {"allow": ["api.example.com"]}`), "small-10m")
	w, ok := p.Window(60)
	if !ok {
		t.Fatal("window refused")
	}
	want := p.Edge
	want.Bytes, want.EgressBytes = 24<<30, 6<<30
	if w.Edge != want {
		t.Fatalf("edge %+v, want %+v", w.Edge, want)
	}
	if !slices.Equal(w.EgressAllow, []string{"api.example.com"}) {
		t.Fatalf("egress allow %v", w.EgressAllow)
	}
	plain := loaded(t, small("plain", ""), "plain")
	if w, _ := plain.Window(60); w.Edge != (Edge{}) {
		t.Fatalf("a zero budget scaled to %+v", w.Edge)
	}
}

func TestWindowOwnMinutesIsTheCatalogPackage(t *testing.T) {
	p := loaded(t, small("small-10m", `,"edge": {"bytes": "4GiB"}`), "small-10m")
	w, ok := p.Window(10)
	if !ok || !reflect.DeepEqual(w, p) {
		t.Fatalf("own minutes: %+v %v, want %+v", w, ok, p)
	}
	if w.Windowed() || w.QuoteMinutes() != 0 {
		t.Fatalf("windowed %v, quote minutes %d", w.Windowed(), w.QuoteMinutes())
	}
}

func TestWindowRefusesBadMinutes(t *testing.T) {
	p := loaded(t, small("small-10m", ""), "small-10m")
	for _, m := range []int{25, 5, 0, -10, 1450} {
		if w, ok := p.Window(m); ok {
			t.Errorf("minutes %d gave %+v", m, w)
		}
	}
	if w, ok := p.Window(1440); !ok || w.Minutes != 1440 {
		t.Errorf("a day: %+v %v", w, ok)
	}
	if _, ok := (Package{ID: "none"}).Window(10); ok {
		t.Error("a package without minutes took a window")
	}
}

func TestWindowLeavesTheCatalogAlone(t *testing.T) {
	c, err := load(t, small("small-10m", `,"edge": {"bytes": "4GiB", "egress_bytes": "1GiB"},
		"egress": {"allow": ["api.example.com"]}`))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := c.Get("small-10m")
	allow := slices.Clone(before.EgressAllow)
	if _, ok := before.Window(60); !ok {
		t.Fatal("window refused")
	}
	after, _ := c.Get("small-10m")
	if !reflect.DeepEqual(after, before) || after.Minutes != 10 || after.PriceMicros != 50000 ||
		after.Edge.Bytes != 4<<30 || !slices.Equal(after.EgressAllow, allow) {
		t.Fatalf("catalog package after a window: %+v", after)
	}
}

func TestWindowsCap(t *testing.T) {
	cpu := func(minutes int) Package { return Package{Minutes: minutes} }
	gpu := func(minutes int) Package {
		return Package{Minutes: minutes, Resources: provider.Resources{GPUCount: 1}}
	}
	w := Windows{CPU: 120, GPU: 110}
	for _, c := range []struct {
		name    string
		windows Windows
		p       Package
		want    int
	}{
		{"cpu 120", w, cpu(10), 120},
		{"gpu 110", w, gpu(10), 110},
		{"75-minute dev package under 120", w, cpu(75), 75},
		{"30-minute gpu package under 110", w, gpu(30), 90},
		{"a setting of 10", Windows{CPU: 10, GPU: 10}, cpu(10), 10},
		{"a setting of 0", Windows{}, cpu(10), 10},
		{"a gpu setting of 0", Windows{CPU: 120}, gpu(10), 10},
	} {
		if got := c.windows.Cap(c.p); got != c.want {
			t.Errorf("%s: cap %d, want %d", c.name, got, c.want)
		}
	}
}
