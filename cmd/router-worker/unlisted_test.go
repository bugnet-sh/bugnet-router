package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
	"github.com/bugnet-sh/bugnet-router/internal/vkinfo"
)

// fakeE2B lists one sandbox under whatever labels it is asked for and logs every call
type fakeE2B struct {
	mu   sync.Mutex
	seen []string
}

func (f *fakeE2B) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.seen = append(f.seen, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v2/sandboxes":
		labels, err := url.ParseQuery(r.URL.Query().Get("metadata"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		md := map[string]string{}
		for k := range labels {
			md[k] = labels.Get(k)
		}
		now := time.Now().UTC()
		_ = json.NewEncoder(w).Encode([]map[string]any{{
			"sandboxID": "sbx-left", "templateID": "bugnet-2x2", "clientID": "c",
			"state": "running", "metadata": md, "startedAt": now, "endAt": now.Add(time.Hour),
		}})
	case r.Method == http.MethodDelete && r.URL.Path == "/sandboxes/sbx-left":
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeE2B) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

// lockedBuffer is a log sink the worker's goroutines write to while the test reads it
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestServeSweepsADroppedProvider has the watch destroy a stalled start's sandbox on dropped E2B
func TestServeSweepsADroppedProvider(t *testing.T) {
	dbURL := testenv.DatabaseURL(t)
	if err := store.Migrate(t.Context(), dbURL); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	_, prefix := testenv.Valkey(t)
	path := setup(t, dbURL, prefix, "")
	// E2B is out of providers, and its key is still in the environment
	t.Setenv("E2B_API_KEY", "e2b_test")
	cfg, err := config.Load(path, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(cfg.Providers, "e2b") {
		t.Fatalf("providers %q, want e2b left out", cfg.Providers)
	}
	e2b := &fakeE2B{}
	testenv.LocalInternet(t, e2b)

	pool, err := pgxpool.New(t.Context(), dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	st := store.New(pool)
	p, _, err := st.CreatePlacement(t.Context(), store.NewPlacement{
		HandleSHA256: []byte("stalled"), OrderID: "order-stalled", PackageID: "small-10m",
	})
	if err != nil {
		t.Fatal(err)
	}
	err = st.RecordAttempt(t.Context(), store.Attempt{
		PlacementID: p.ID, Attempt: 1, Provider: "e2b", IdempotencyKey: "k1",
		State: "creating", SandboxID: "sbx-left",
	})
	if err != nil {
		t.Fatal(err)
	}
	// The router-api that placed it went away without a heartbeat
	_, err = pool.Exec(t.Context(), `update placements
		set created_at = now() - interval '10 minutes' where id = $1`, p.ID)
	if err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, slog.New(slog.NewTextHandler(logs, nil)), cfg, ln, vkinfo.Read)
	}()
	const deleted = "DELETE /sandboxes/sbx-left"
	deadline := time.Now().Add(30 * time.Second)
	for !slices.Contains(e2b.calls(), deleted) &&
		!strings.Contains(logs.String(), "cannot sweep a provider out of providers") {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve after cancel: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not return after cancel")
	}
	if calls := e2b.calls(); !slices.Contains(calls, deleted) {
		t.Fatalf("E2B saw %q, want the sandbox the stalled start left destroyed:\n%s", calls,
			logs.String())
	}
	got, err := st.PlacementByID(t.Context(), p.ID)
	if err != nil || got.State != store.PlacementFailed {
		t.Fatalf("placement %+v, %v, want failed", got, err)
	}
}
