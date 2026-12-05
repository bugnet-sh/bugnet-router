package saga_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// countedDestroy counts the destroys it is asked for
type countedDestroy struct {
	*local.Provider
	destroys *atomic.Int64
}

func (c countedDestroy) Destroy(ctx context.Context, ref provider.Ref) error {
	c.destroys.Add(1)
	return c.Provider.Destroy(ctx, ref)
}

// stuckOn is a placement whose saga failed on tried, then left a sandbox on gone and went away
func stuckOn(
	t *testing.T, e *env, tried string, gone provider.Provider,
) (store.Placement, provider.Ref) {
	t.Helper()
	ctx := t.Context()
	p, _, err := e.store.CreatePlacement(ctx, store.NewPlacement{
		HandleSHA256: []byte("stuck-handle"), OrderID: "order-stuck", PackageID: smallPkg,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := gone.Create(ctx, provider.CreateRequest{
		IdempotencyKey: "left", Size: small, Lifetime: time.Hour,
		Labels: map[string]string{
			"bugnet": "1", "bugnet_deployment": "main", "placement": p.ID.String(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []store.Attempt{
		{PlacementID: p.ID, Attempt: 1, Provider: tried, IdempotencyKey: "k1", State: "failed",
			ErrorCode: "capacity", Error: "full"},
		{PlacementID: p.ID, Attempt: 2, Provider: gone.Name(), IdempotencyKey: "k2",
			State: "creating", SandboxID: ref.ID},
	} {
		if err := e.store.RecordAttempt(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	return p, ref
}

// TestFailStuckSweepsAnUnlistedProvider reaches a provider a deploy dropped through its settings
func TestFailStuckSweepsAnUnlistedProvider(t *testing.T) {
	a := newLocal(t, local.Options{Name: "a"})
	gone := countedDestroy{newLocal(t, local.Options{Name: "gone"}), &atomic.Int64{}}
	var mu sync.Mutex
	var asked []string
	e := newEnvWith(t, func(d *saga.Deps) {
		d.Unlisted = func(name string) (provider.Provider, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, name)
			if name == gone.Name() {
				return gone, nil
			}
			return nil, fmt.Errorf("%s has no settings", name)
		}
	}, a)
	p, _ := stuckOn(t, e, "a", gone)
	// An earlier attempt's sandbox on another dropped provider is already destroyed
	err := e.store.RecordAttempt(t.Context(), store.Attempt{
		PlacementID: p.ID, Attempt: 3, Provider: "older", IdempotencyKey: "k3", State: "failed",
		SandboxID: "old-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.store.MarkSandboxDestroyed(t.Context(), "older", "old-1", time.Now()); err != nil {
		t.Fatal(err)
	}

	if err := e.saga.FailStuck(t.Context(), p.ID, saga.ReasonPlacingStalled); err != nil {
		t.Fatalf("fail stuck: %v", err)
	}
	e.saga.Wait()
	if got := e.reload(t, p.ID); got.State != store.PlacementFailed || !got.Refundable {
		t.Fatalf("placement %+v, want failed and refundable", got)
	}
	if n, left := gone.destroys.Load(), len(owned(t, gone)); n != 1 || left != 0 {
		t.Fatalf("gone saw %d destroys and holds %d sandboxes, want 1 and 0", n, left)
	}
	// Only a live attempt's provider out of the registry is built, a listed one never
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(asked, []string{"gone"}) {
		t.Fatalf("asked to build %q, want only gone", asked)
	}
	var destroyed *time.Time
	err = e.pool.QueryRow(t.Context(), `select destroyed_at from placement_attempts
		where placement_id = $1 and attempt = 2`, p.ID).Scan(&destroyed)
	if err != nil || destroyed == nil {
		t.Fatalf("the attempt on gone is not stamped destroyed: %v %v", destroyed, err)
	}
}

// TestFailStuckLogsAnUnlistedProviderItCannotBuild names the sandbox a person must delete
func TestFailStuckLogsAnUnlistedProviderItCannotBuild(t *testing.T) {
	for name, unlisted := range map[string]func(string) (provider.Provider, error){
		"no builder": nil,
		"no key": func(name string) (provider.Provider, error) {
			return nil, errors.New("providers: " + name + " needs its API key")
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := newLocal(t, local.Options{Name: "a"})
			gone := newLocal(t, local.Options{Name: "gone"})
			logs := &syncBuffer{}
			e := newEnvWith(t, func(d *saga.Deps) {
				d.Log = slog.New(slog.NewTextHandler(logs, nil))
				d.Unlisted = unlisted
			}, a)
			p, ref := stuckOn(t, e, "a", gone)

			if err := e.saga.FailStuck(t.Context(), p.ID, saga.ReasonPlacingStalled); err != nil {
				t.Fatalf("fail stuck: %v", err)
			}
			e.saga.Wait()
			if left := owned(t, gone); len(left) != 1 || left[0].Ref.ID != ref.ID {
				t.Fatalf("gone holds %+v, want the sandbox left as it was", left)
			}
			line := regexp.MustCompile(`(?m)^.*level=ERROR.*$`)
			var errs []string
			for _, l := range line.FindAllString(logs.String(), -1) {
				if strings.Contains(l, "provider=gone") {
					errs = append(errs, l)
				}
			}
			want := []string{"placement=" + p.ID.String(), "provider=gone", "sandbox=" + ref.ID,
				"state=creating", `error_code=""`}
			if len(errs) != 1 || !containsAll(errs[0], want) {
				t.Fatalf("want one error line naming %q, got %q:\n%s", want, errs, logs.String())
			}
		})
	}
}

// TestFailStuckAsksAHandDeleteForEveryAttemptItCannotSweep asks for each attempt not destroyed
func TestFailStuckAsksAHandDeleteForEveryAttemptItCannotSweep(t *testing.T) {
	a := newLocal(t, local.Options{Name: "a"})
	logs := &syncBuffer{}
	e := newEnvWith(t, func(d *saga.Deps) {
		d.Log = slog.New(slog.NewTextHandler(logs, nil))
	}, a)
	p, _, err := e.store.CreatePlacement(t.Context(), store.NewPlacement{
		HandleSHA256: []byte("stuck-handle"), OrderID: "order-stuck", PackageID: smallPkg,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []store.Attempt{
		{Attempt: 1, Provider: "a", State: "failed", ErrorCode: "capacity", Error: "full"},
		// A refusal may follow a try whose sandbox was made and whose answer was lost
		{Attempt: 2, Provider: "boxd", State: "failed", ErrorCode: "capacity", Error: "full"},
		{Attempt: 3, Provider: "e2b", State: "failed", ErrorCode: "outcome_unknown",
			Error: "timeout"},
		{Attempt: 4, Provider: "boat", State: "creating"},
		{Attempt: 5, Provider: "koyeb", State: "failed", ErrorCode: "internal", Error: "boot",
			SandboxID: "kb-1"},
		{Attempt: 6, Provider: "hf", State: "failed", Error: "context canceled"},
		{Attempt: 7, Provider: "lium", State: "failed", ErrorCode: "hedge_lost", Error: "lost"},
		{Attempt: 8, Provider: "older", State: "failed", ErrorCode: "internal", Error: "boot",
			SandboxID: "old-1"},
	} {
		rec.PlacementID, rec.IdempotencyKey = p.ID, fmt.Sprintf("k%d", rec.Attempt)
		if err := e.store.RecordAttempt(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.store.MarkSandboxDestroyed(t.Context(), "older", "old-1", time.Now()); err != nil {
		t.Fatal(err)
	}

	if err := e.saga.FailStuck(t.Context(), p.ID, saga.ReasonPlacingStalled); err != nil {
		t.Fatalf("fail stuck: %v", err)
	}
	e.saga.Wait()
	line := regexp.MustCompile(`(?m)^.*cannot sweep a provider out of providers.*$`)
	got := line.FindAllString(logs.String(), -1)
	want := map[string][]string{
		"boxd":  {`sandbox=""`, "state=failed", "error_code=capacity"},
		"e2b":   {`sandbox=""`, "state=failed", "error_code=outcome_unknown"},
		"boat":  {`sandbox=""`, "state=creating", `error_code=""`},
		"koyeb": {"sandbox=kb-1", "state=failed", "error_code=internal"},
		"hf":    {`sandbox=""`, "state=failed", `error_code=""`},
		"lium":  {`sandbox=""`, "state=failed", "error_code=hedge_lost"},
	}
	if len(got) != len(want) {
		t.Fatalf("want %d hand-delete lines, got %q", len(want), got)
	}
	for name, fields := range want {
		fields = append(fields, "placement="+p.ID.String(), "provider="+name)
		if !slices.ContainsFunc(got, func(l string) bool { return containsAll(l, fields) }) {
			t.Errorf("no hand-delete line naming %q in %q", fields, got)
		}
	}
	if strings.Contains(logs.String(), "provider=older") {
		t.Errorf("an attempt whose sandbox is destroyed asks for a hand delete:\n%s", logs.String())
	}
}

// TestFailStuckAsksAHandDeleteAfterAnUnknownCreateRefused asks for a refusal after a lost answer
func TestFailStuckAsksAHandDeleteAfterAnUnknownCreateRefused(t *testing.T) {
	var gone *local.Provider
	var calls, destroys atomic.Int64
	var inner atomic.Bool
	gone = newLocal(t, local.Options{Name: "gone", CreateHook: func(
		_ int, req provider.CreateRequest,
	) error {
		if inner.Load() {
			return nil
		}
		if calls.Add(1) > 1 {
			return &provider.Error{Code: provider.CodeCapacity, CanFailOver: true,
				Err: errors.New("full")}
		}
		inner.Store(true)
		defer inner.Store(false)
		if _, err := gone.Create(context.Background(), req); err != nil {
			return err
		}
		return &provider.Error{Code: provider.CodeOutcomeUnknown, Err: errors.New("timeout")}
	}})
	listed := newEnv(t, countedDestroy{gone, &destroys})
	placed, _ := listed.place(t, "order-1")
	listed.saga.Wait()
	rows, err := listed.store.Attempts(t.Context(), placed.ID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("attempts %+v %v, want one", rows, err)
	}
	rec := rows[0]
	if rec.State != "failed" || rec.ErrorCode != "capacity" || rec.SandboxID != "" ||
		destroys.Load() != 1 {
		t.Fatalf("attempt %+v after %d destroys, want a plain refusal whose sweep found a sandbox",
			rec, destroys.Load())
	}

	// The same row, left by a router-api that went away, on a provider the deploy dropped
	logs := &syncBuffer{}
	e := newEnvWith(t, func(d *saga.Deps) {
		d.Log = slog.New(slog.NewTextHandler(logs, nil))
	}, newLocal(t, local.Options{Name: "a"}))
	p, _, err := e.store.CreatePlacement(t.Context(), store.NewPlacement{
		HandleSHA256: []byte("stuck-handle"), OrderID: "order-stuck", PackageID: smallPkg,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec.PlacementID, rec.DestroyedAt = p.ID, nil
	if err := e.store.RecordAttempt(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	if err := e.saga.FailStuck(t.Context(), p.ID, saga.ReasonPlacingStalled); err != nil {
		t.Fatalf("fail stuck: %v", err)
	}
	e.saga.Wait()
	want := []string{"cannot sweep a provider out of providers", "placement=" + p.ID.String(),
		"provider=gone", `sandbox=""`, "state=failed", "error_code=capacity"}
	if !containsAll(logs.String(), want) {
		t.Fatalf("want a hand-delete line naming %q:\n%s", want, logs.String())
	}
}

// containsAll reports whether s holds every one of subs
func containsAll(s string, subs []string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}
