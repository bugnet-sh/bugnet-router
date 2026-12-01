package saga_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/ordertoken"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// startReady creates the start order c, waits for its placing and wants it ready
func (e *env) startReady(t *testing.T, c ordertoken.Claims) (store.Placement, string) {
	t.Helper()
	p, h, err := e.saga.Create(t.Context(), saga.CreateInput{Token: e.token(t, c)})
	if err != nil {
		t.Fatalf("create %s: %v", c.OrderID, err)
	}
	e.saga.Wait()
	p = e.reload(t, p.ID)
	if p.State != store.PlacementReady {
		t.Fatalf("placement %s is %s (%s), want ready", c.OrderID, p.State, p.FailureReason)
	}
	return p, h
}

func TestStartPackage(t *testing.T) {
	cat := loadCatalog(t, windowCatalogJSON)
	own, _ := cat.Get(smallPkg)
	more, _ := cat.Get(morePkg)
	hour, _ := own.Window(60)
	for _, c := range []struct {
		pkg     string
		seconds int64
		want    catalog.Package
	}{
		{smallPkg, 3600, hour},
		{smallPkg, 600, own},
		{smallPkg, 0, own},
		{smallPkg, 1500, own},
		{smallPkg, 3630, own},
		{morePkg, 3600, more},
	} {
		got := saga.StartPackage(cat, store.Placement{PackageID: c.pkg, StartSeconds: c.seconds})
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s at %d s gave %+v, want %+v", c.pkg, c.seconds, got, c.want)
		}
	}
	eq(t, hour.Minutes, 60)
}

func TestWindowPlacementExtendsByTenMinutes(t *testing.T) {
	e := newEnvWith(t, func(d *saga.Deps) { d.Catalog = loadCatalog(t, windowCatalogJSON) },
		newLocal(t, local.Options{Name: "a"}))
	p, h := e.startReady(t, windowFor(smallPkg, "order-1", 6*smallPrice, 60))
	got, err := e.saga.Extend(t.Context(), h, e.extendToken(t, "ext-1", morePkg, morePrice, h))
	if err != nil || !near(*got.Deadline, p.ReadyAt.Add(70*time.Minute)) {
		t.Fatalf("extension gave %v, %v, want ready + 70m", got.Deadline, err)
	}
	o, err := e.store.OrderByID(t.Context(), "ext-1")
	eq(t, []any{o.SecondsBought, err}, []any{int64(600), nil})
	exts, err := e.saga.ListExtensions(t.Context(), h)
	if err != nil || len(exts) == 0 {
		t.Fatalf("extensions %+v, %v", exts, err)
	}
	for _, x := range exts {
		if x.Package.Minutes != 10 || x.Package.Windowed() || x.Refusal != nil {
			t.Errorf("listed %+v (%v), want a 10-minute catalog extension", x.Package, x.Refusal)
		}
	}
	eq(t, e.reload(t, p.ID).PackageID, smallPkg)
}

func TestFiftyMinuteWindowOnAnHourServerCannotExtend(t *testing.T) {
	e := newEnv(t, newCapped(t, t.TempDir(), time.Hour))
	_, h := e.startReady(t, windowFor(smallPkg, "order-1", 5*smallPrice, 50))
	if _, _, _, err := e.saga.CheckExtend(t.Context(), h, morePkg); !errors.Is(err,
		saga.ErrExceedsLifetime) {
		t.Fatalf("check extend gave %v, want ErrExceedsLifetime", err)
	}
	exts, err := e.saga.ListExtensions(t.Context(), h)
	if err != nil || len(exts) == 0 {
		t.Fatalf("extensions %+v, %v", exts, err)
	}
	for _, x := range exts {
		if !errors.Is(x.Refusal, saga.ErrExceedsLifetime) {
			t.Errorf("listed %s with %v, want ErrExceedsLifetime", x.Package.ID, x.Refusal)
		}
	}
}

// limited lives at most limit from its sandbox's creation cut to the second, as adapters keep it
type limited struct {
	*local.Provider
	limit time.Duration
	mu    *sync.Mutex
	born  *time.Time
	asked *[]time.Time
}

// newLimited is a limited provider whose create notes its moment on clk, then moves clk by late
func newLimited(t *testing.T, limit, late time.Duration, clk *clock) limited {
	t.Helper()
	l := limited{limit: limit, mu: &sync.Mutex{}, born: &time.Time{}, asked: &[]time.Time{}}
	l.Provider = newLocal(t, local.Options{Name: "a", CreateHook: func(int,
		provider.CreateRequest) error {
		l.mu.Lock()
		*l.born = clk.Now()
		l.mu.Unlock()
		clk.Advance(late)
		return nil
	}})
	return l
}

func (l limited) Capabilities() provider.Capabilities {
	caps := l.Provider.Capabilities()
	caps.MaxLifetime = l.limit
	return caps
}

func (l limited) SetLifetime(ctx context.Context, ref provider.Ref, until time.Time) error {
	l.mu.Lock()
	*l.asked = append(*l.asked, until)
	end := l.born.Truncate(time.Second).Add(l.limit)
	l.mu.Unlock()
	if until.After(end) {
		return &provider.Error{Code: provider.CodeInvalid, Err: errors.New("past its lifetime")}
	}
	return l.Provider.SetLifetime(ctx, ref, until)
}

func TestReadyAtTheLongestWindowKeepsTheProviderLifetime(t *testing.T) {
	clk := &clock{}
	logs := &syncBuffer{}
	prov := newLimited(t, 2*time.Hour, 6*time.Minute, clk)
	e := newEnvWith(t, func(d *saga.Deps) {
		d.Now = clk.Now
		d.Log = slog.New(slog.NewTextHandler(logs, nil))
	}, prov)
	p, _ := e.startReady(t, windowFor(smallPkg, "order-1", 11*smallPrice, 110))
	prov.mu.Lock()
	born, asked := *prov.born, append([]time.Time(nil), *prov.asked...)
	prov.mu.Unlock()
	if !near(*p.Deadline, born.Add(116*time.Minute)) {
		t.Fatalf("deadline %v, want 116 minutes after creation at %v", p.Deadline, born)
	}
	limit := born.Truncate(time.Second).Add(2 * time.Hour)
	if len(asked) != 1 || asked[0].After(limit) || !asked[0].After(*p.Deadline) {
		t.Fatalf("lifetimes %v, want one after %v and by %v", asked, p.Deadline, limit)
	}
	if warned(logs.String()) {
		t.Fatalf("a warning was logged:\n%s", logs.String())
	}
}

func TestReadyTooLateForTheWindowFailsOver(t *testing.T) {
	clk := &clock{}
	a := newLimited(t, 2*time.Hour, 11*time.Minute, clk)
	b := newLocal(t, local.Options{Name: "b"})
	e := newEnvWith(t, func(d *saga.Deps) { d.Now = clk.Now }, a, b)
	p, _ := e.startReady(t, windowFor(smallPkg, "order-1", 11*smallPrice, 110))
	a.mu.Lock()
	asked := len(*a.asked)
	a.mu.Unlock()
	// a's lifetime would end the sandbox a minute before the paid deadline, so b runs the window
	eq(t, []any{p.Provider, asked, len(owned(t, a))}, []any{"b", 0, 0})
	want := []attemptRow{{1, "a", "failed", ""}, {2, "b", "ready", ""}}
	eq(t, e.attempts(t, p.ID), want)
}

func TestReadyTooLateForTheWindowFailsRefundable(t *testing.T) {
	for _, c := range []struct {
		late  time.Duration
		ready bool
	}{
		{8 * time.Minute, true},
		{10 * time.Minute, false},
		{11 * time.Minute, false},
	} {
		t.Run(c.late.String(), func(t *testing.T) {
			clk := &clock{}
			a := newLimited(t, 2*time.Hour, c.late, clk)
			e := newEnvWith(t, func(d *saga.Deps) { d.Now = clk.Now }, a)
			p, _, err := e.saga.Create(t.Context(), saga.CreateInput{
				Token: e.token(t, windowFor(smallPkg, "order-1", 11*smallPrice, 110)),
			})
			if err != nil {
				t.Fatal(err)
			}
			e.saga.Wait()
			p = e.reload(t, p.ID)
			a.mu.Lock()
			born, asked := *a.born, len(*a.asked)
			a.mu.Unlock()
			if c.ready {
				limit := born.Truncate(time.Second).Add(2 * time.Hour)
				if p.State != store.PlacementReady || !limit.After(p.Deadline.Add(time.Minute)) {
					t.Fatalf("placement %s (%s) until %v, want ready a minute or more before %v",
						p.State, p.FailureReason, p.Deadline, limit)
				}
				return
			}
			if p.State != store.PlacementFailed || !p.Refundable ||
				p.FailureReason != saga.ReasonExceedsLifetime {
				t.Fatalf("placement %s (%s) refundable %v, want a refundable exceeds_lifetime",
					p.State, p.FailureReason, p.Refundable)
			}
			eq(t, []any{asked, len(owned(t, a))}, []any{0, 0})
		})
	}
}
