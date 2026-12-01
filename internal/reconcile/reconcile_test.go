package reconcile

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// a lifetime the router cannot move never drifts, so reconcile never calls SetLifetime on it
func TestDriftedSkipsLifetimesThatCannotMove(t *testing.T) {
	deadline := now.Add(time.Hour)
	far := deadline.Add(saga.LifetimeSlack + time.Hour)
	for prov, want := range map[string]bool{
		"e2b": true, "boat": true, "lium": true, "koyeb": false, "hf": false,
	} {
		if got := Drifted(prov, far, &deadline, 2*time.Minute); got != want {
			t.Errorf("%s drifted %v, want %v", prov, got, want)
		}
	}
	eq(t, Drifted("lium", deadline.Add(saga.LifetimeSlack), &deadline, 2*time.Minute), false)
}

// lifeProbe is a server whose sandboxes live at most limit, keeping each lifetime it is asked for
type lifeProbe struct {
	provider.Provider
	limit time.Duration
	asked []time.Time
}

func (l *lifeProbe) Name() string { return "boat" }

func (l *lifeProbe) Capabilities() provider.Capabilities {
	return provider.Capabilities{MaxLifetime: l.limit}
}

func (l *lifeProbe) SetLifetime(_ context.Context, _ provider.Ref, until time.Time) error {
	l.asked = append(l.asked, until)
	return nil
}

// readyOn records a placement ready on boat until deadline, made earlier when pooled is set
func readyOn(
	t *testing.T, st *store.Store, deadline func(born time.Time) time.Time, pooled time.Duration,
) store.Placement {
	t.Helper()
	ctx := t.Context()
	id := uuid.New()
	p, _, err := st.CreatePlacement(ctx, store.NewPlacement{
		ID: id, HandleSHA256: []byte(id.String()), OrderID: id.String(), PackageID: "small-10m",
	})
	if err != nil {
		t.Fatal(err)
	}
	if pooled > 0 {
		made := p.CreatedAt.Add(-pooled)
		if err := st.SetPlacementStart(ctx, id, store.PathPooled, &made); err != nil {
			t.Fatal(err)
		}
	}
	born := p.CreatedAt.Add(-pooled)
	ref := provider.Ref{Provider: "boat", ID: "sbx-" + id.String()}
	err = st.MarkPlacementReady(ctx, id, ref, "small", p.CreatedAt.Add(time.Minute),
		deadline(born), nil)
	if err != nil {
		t.Fatal(err)
	}
	if p, err = st.PlacementByID(ctx, id); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestFixLifetimeLeavesACappedLifetime(t *testing.T) {
	url := testenv.DatabaseURL(t)
	if err := store.Migrate(t.Context(), url); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := store.New(pool)
	// A bound below the minute a capped lifetime falls short, so only the cap keeps it
	r := New(Deps{Store: st, Settings: config.Reconcile{LifetimeDrift: 30 * time.Second}})
	slack := saga.LifetimeSlack
	at := func(d time.Duration) func(time.Time) time.Time {
		return func(born time.Time) time.Time { return born.Add(d) }
	}
	for _, c := range []struct {
		name     string
		deadline time.Duration // after the sandbox was made
		expires  time.Duration // after the sandbox was made
		pooled   time.Duration // how long the sandbox was made before its placement
		want     []time.Duration
		// whole counts want from the whole second the sandbox was made in
		whole bool
	}{
		{"capped one minute short of the slack", 2*time.Hour + time.Minute - slack, 2 * time.Hour,
			0, nil, false},
		{"capped from a later attempt", 2*time.Hour + 2*time.Minute, 2*time.Hour + 6*time.Minute,
			0, nil, false},
		{"capped from a pooled sandbox's making", 2*time.Hour + time.Minute - slack,
			2 * time.Hour, 30 * time.Minute, nil, false},
		{"past the slack comes down to it", time.Hour, 3 * time.Hour, 0,
			[]time.Duration{time.Hour + slack}, false},
		{"short of the cap goes up to it", 2*time.Hour + time.Minute - slack, time.Hour, 0,
			[]time.Duration{2 * time.Hour}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			prov := &lifeProbe{limit: 2 * time.Hour}
			p := readyOn(t, st, at(c.deadline), c.pooled)
			born := p.CreatedAt.Add(-c.pooled)
			r.fixLifetime(t.Context(), prov, p, provider.Status{
				State: provider.StateRunning, ExpiresAt: born.Add(c.expires),
			})
			from := born
			if c.whole {
				from = born.Truncate(time.Second)
			}
			var got []time.Duration
			for _, at := range prov.asked {
				got = append(got, at.Sub(from))
			}
			eq(t, got, c.want)
		})
	}
}
