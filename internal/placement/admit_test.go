package placement

import (
	"errors"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
)

// selfRate is the 2x2 size's hourly cost under 12.1 b, its 3,200 an hour less the 10% markup
const selfRate = 2909

// admitting is a local provider that admits a start while admits holds and keeps each life asked
type admitting struct {
	*local.Provider
	admits bool
	lives  []time.Duration
}

func (a *admitting) Admits(_ provider.Size, life time.Duration) bool {
	a.lives = append(a.lives, life)
	return a.admits
}

// floored is a local provider whose every start, window and extension costs at least floor
type floored struct {
	*local.Provider
	floor int64
}

func (f floored) MinPriceMicros() int64 { return f.floor }

func newFloored(t *testing.T, floor int64) floored {
	t.Helper()
	return floored{Provider: newLocal(t, "self", selfRate, time.Second), floor: floor}
}

func TestAdmitterClosesLanding(t *testing.T) {
	full := &admitting{Provider: newLocal(t, "self", selfRate, time.Second)}
	e := engine(fakeHealth{}, full)
	in := Inputs{Package: live(10), Rule: boatRule}
	lands := e.Lands(in)
	eq(t, len(lands), 1)
	eq(t, []any{lands[0].Open, lands[0].PriceMicros}, []any{false, int64(534)})
	_, err := e.Candidates(in)
	eq(t, errors.Is(err, ErrNoCandidate), true)
	// The quote keeps the landing's price and reads unavailable
	c, ok := e.Quote(in)
	eq(t, []any{ok, c.Provider.Name(), c.PriceMicros}, []any{false, "self", int64(534)})

	full.admits = true
	eq(t, e.Lands(in)[0].Open, true)
	got, err := e.Candidates(in)
	eq(t, err, nil)
	eq(t, names(got), []string{"self"})
	_, ok = e.Quote(in)
	eq(t, ok, true)
}

func TestAdmitterAsksForTheWholeLife(t *testing.T) {
	a := &admitting{Provider: newLocal(t, "self", selfRate, time.Second), admits: true}
	e := engine(fakeHealth{}, a)
	window, _ := live(10).Window(20)
	// The paid minutes and the slack, Reserve's hold on top, never the 45-minute quote hold
	for _, c := range []struct {
		in   Inputs
		want time.Duration
	}{
		{Inputs{Package: live(10), Rule: boatRule}, 15 * time.Minute},
		{Inputs{Package: window, Rule: boatRule}, 25 * time.Minute},
		{Inputs{
			Package: live(10), Rule: boatRule, Hold: time.Minute, HoldMax: 3 * time.Minute,
		}, 18 * time.Minute},
	} {
		a.lives = nil
		if _, err := e.Candidates(c.in); err != nil {
			t.Fatal(err)
		}
		eq(t, a.lives, []time.Duration{c.want})
	}
}

func TestFloorOnStart(t *testing.T) {
	// 600 s at 2,909 an hour cost 485, which 10% takes to 534, under the floor of 1,000
	bare := engine(fakeHealth{}, newLocal(t, "self", selfRate, time.Second))
	got, err := bare.Candidates(Inputs{Package: live(10), Rule: boatRule})
	eq(t, err, nil)
	eq(t, []int64{got[0].CostMicros, got[0].PriceMicros}, []int64{485, 534})
	e := engine(fakeHealth{}, newFloored(t, 1000))
	got, err = e.Candidates(Inputs{Package: live(10), Rule: boatRule})
	eq(t, err, nil)
	eq(t, []int64{got[0].CostMicros, got[0].PriceMicros}, []int64{485, 1000})
	c, ok := e.Quote(Inputs{Package: live(10), Rule: boatRule})
	eq(t, []any{ok, c.PriceMicros}, []any{true, int64(1000)})
	// The budget and a fixed price are held against the floored price
	_, err = e.Candidates(Inputs{Package: live(10), Rule: boatRule, BudgetMicros: 999})
	eq(t, errors.Is(err, ErrNoCandidate), true)
	_, err = e.Candidates(Inputs{Package: live(10), Rule: boatRule, BudgetMicros: 1000})
	eq(t, err, nil)
	_, err = e.Candidates(Inputs{Package: pkg(10, 999), Rule: boatRule})
	eq(t, errors.Is(err, ErrNoCandidate), true)
	got, err = e.Candidates(Inputs{Package: pkg(10, 1000), Rule: boatRule})
	eq(t, err, nil)
	eq(t, got[0].PriceMicros, int64(1000))
}

func TestFloorOnWindow(t *testing.T) {
	// 1,200 s at 2,909 an hour cost 970, priced at 1,067 over the floor
	window, ok := live(10).Window(20)
	eq(t, ok, true)
	e := engine(fakeHealth{}, newFloored(t, 1000))
	got, err := e.Candidates(Inputs{Package: window, Rule: boatRule})
	eq(t, err, nil)
	eq(t, []int64{got[0].CostMicros, got[0].PriceMicros}, []int64{970, 1067})
}

func TestFloorOnExtension(t *testing.T) {
	// 10 minutes at 2,909 an hour priced at 534, raised to the floor
	e := engine(fakeHealth{}, newFloored(t, 1000))
	c, ok := e.Quote(Inputs{Package: live(10), Rule: boatRule})
	eq(t, ok, true)
	price, err := c.ExtensionPrice(live(10), boatRule)
	eq(t, []any{price, err}, []any{int64(1000), nil})
	price, err = e.ExtensionPrice(live(10), "self", smallSize.Name, boatRule)
	eq(t, []any{price, err}, []any{int64(1000), nil})
	price, err = e.RentedExtensionPrice(live(10), "self", smallSize.Name, 0, boatRule)
	eq(t, []any{price, err}, []any{int64(1000), nil})
	// Twenty minutes clear the floor and keep their own price
	twenty := live(20)
	price, err = c.ExtensionPrice(twenty, boatRule)
	eq(t, []any{price, err}, []any{int64(1067), nil})
}

func TestHeldQuoteKeepsFloor(t *testing.T) {
	e := engine(fakeHealth{}, newFloored(t, 1000))
	q, ok := e.Quote(Inputs{Package: live(10), Rule: boatRule})
	eq(t, []any{ok, q.Provider.Name(), q.PriceMicros}, []any{true, "self", int64(1000)})
	// The order paid the held 1,000 and starts on the held server at that price
	got, err := e.Candidates(Inputs{
		Package: live(10), Rule: boatRule, BudgetMicros: q.PriceMicros,
		Prefer: &Server{Provider: "self", Size: q.Size.Name}, PreferRiseMicros: 30_000,
	})
	eq(t, err, nil)
	eq(t, names(got), []string{"self"})
	eq(t, []int64{got[0].CostMicros, got[0].PriceMicros}, []int64{485, 1000})
}

func TestNoFloorWhenZero(t *testing.T) {
	window, _ := live(10).Window(20)
	for _, p := range []provider.Provider{
		newLocal(t, "self", selfRate, time.Second), newFloored(t, 0),
	} {
		e := engine(fakeHealth{}, p)
		start, err := e.Candidates(Inputs{Package: live(10), Rule: boatRule})
		eq(t, err, nil)
		win, err := e.Candidates(Inputs{Package: window, Rule: boatRule})
		eq(t, err, nil)
		ext, err := start[0].ExtensionPrice(live(10), boatRule)
		eq(t, err, nil)
		eq(t, []int64{start[0].PriceMicros, win[0].PriceMicros, ext}, []int64{534, 1067, 534})
	}
}
