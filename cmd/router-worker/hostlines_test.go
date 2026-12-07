package main

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// reporting is a local provider whose daemon reading the test sets
type reporting struct {
	*local.Provider
	mu      sync.Mutex
	report  provider.HostReport
	reached bool
}

func (r *reporting) HostReport() (provider.HostReport, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.report, r.reached
}

func (r *reporting) set(rep provider.HostReport, reached bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.report, r.reached = rep, reached
}

func TestHostLines(t *testing.T) {
	now := time.Now()
	self := &reporting{Provider: local.New(local.Options{Name: "self", Root: t.TempDir()})}
	plain := local.New(local.Options{Name: "local", Root: t.TempDir()})
	reg, err := provider.NewRegistry([]provider.Provider{plain, self}, provider.Features{})
	if err != nil {
		t.Fatal(err)
	}
	source := hostLines(reg, now.Add(-time.Hour), func() time.Time { return now })
	at := func(r provider.HostReport) []string {
		t.Helper()
		self.set(r, true)
		return source(t.Context())
	}
	well := provider.HostReport{At: now, Skew: time.Second, MaxSkew: 2 * time.Second}
	eq(t, len(at(well)), 0)

	sick := well
	sick.Problems = []string{"chrony unsynced", "thin pool at 85%", "escape suspected"}
	sick.Cordoned, sick.CordonReason = true, "escape"
	eq(t, at(sick), []string{
		"self chrony unsynced", "self thin pool at 85%", "self escape suspected",
	})

	// Each line shows on /monitor, one a line
	st := store.New(migrated(t))
	vk, _ := testenv.Valkey(t)
	rec := httptest.NewRecorder()
	monitor(discard, st, vk, testPrefix, healthy, testPools, feedCheck{}, nil, limitsCheck{},
		nil, canaryCheck{}, lossCheck{}, spendCheck{}, source)(rec,
		httptest.NewRequest(http.MethodGet, "/monitor", nil))
	eq(t, rec.Code, http.StatusServiceUnavailable)
	eq(t, rec.Body.String(),
		"self chrony unsynced\nself thin pool at 85%\nself escape suspected\n")

	// A line the daemon broke stays one line of printable text
	broken := well
	broken.Problems = []string{"disk sdb\nwarning\x1b[31m"}
	eq(t, at(broken), []string{"self disk sdb warning [31m"})
}

func TestHostLinesShowClockSkew(t *testing.T) {
	now := time.Now()
	self := &reporting{Provider: local.New(local.Options{Name: "self", Root: t.TempDir()})}
	reg, err := provider.NewRegistry([]provider.Provider{self}, provider.Features{})
	if err != nil {
		t.Fatal(err)
	}
	source := hostLines(reg, now.Add(-time.Hour), func() time.Time { return now })
	for _, c := range []struct {
		skew, slack time.Duration
		want        []string
	}{
		{3 * time.Second, 0, []string{"self clock skew 3s"}},
		{2*time.Second + 250*time.Millisecond, 0, []string{"self clock skew 2.25s"}},
		{2 * time.Second, 0, nil},
		{1500 * time.Millisecond, 0, nil},
		{3*time.Second + 123456*time.Microsecond, 0, []string{"self clock skew 3.123s"}},
		// Admission adds half the round trip, so a slow read in step stops every start too
		{0, 2100 * time.Millisecond, []string{"self clock unsure"}},
		{100 * time.Millisecond, 2100 * time.Millisecond, []string{"self clock unsure"}},
		{time.Second, time.Second + 1, []string{"self clock unsure"}},
		// A skew past the bound on its own is named, whatever the round trip
		{3 * time.Second, time.Millisecond, []string{"self clock skew 3s"}},
		{2*time.Second + time.Millisecond, time.Second, []string{"self clock skew 2.001s"}},
		{time.Second, time.Second, nil},
		{1500 * time.Millisecond, 400 * time.Millisecond, nil},
	} {
		self.set(provider.HostReport{
			At: now, Skew: c.skew, Slack: c.slack, MaxSkew: 2 * time.Second,
		}, true)
		eq(t, source(t.Context()), c.want)
	}
}

func TestHostLinesShowADaemonNotReached(t *testing.T) {
	now := time.Now()
	self := &reporting{Provider: local.New(local.Options{Name: "self", Root: t.TempDir()})}
	reg, err := provider.NewRegistry([]provider.Provider{self}, provider.Features{})
	if err != nil {
		t.Fatal(err)
	}
	clock := func() time.Time { return now }
	// Never reached since the worker started 2 minutes ago, and not yet a minute ago
	eq(t, hostLines(reg, now.Add(-2*time.Minute), clock)(t.Context()),
		[]string{"self host not reached for 120 s"})
	eq(t, len(hostLines(reg, now.Add(-10*time.Second), clock)(t.Context())), 0)

	source := hostLines(reg, now.Add(-time.Hour), clock)
	last := provider.HostReport{
		At: now.Add(-90 * time.Second), Problems: []string{"chrony unsynced"},
		MaxSkew: 2 * time.Second,
	}
	self.set(last, false)
	eq(t, source(t.Context()), []string{"self host not reached for 90 s", "self chrony unsynced"})
	// One failed read inside the minute is no line yet
	last.At = now.Add(-10 * time.Second)
	self.set(last, false)
	eq(t, source(t.Context()), []string{"self chrony unsynced"})
	// A reached reading that went a minute without a newer one means the poller is stuck
	last.At = now.Add(-90 * time.Second)
	self.set(last, true)
	eq(t, source(t.Context()), []string{"self host not reached for 90 s", "self chrony unsynced"})
	last.At = now.Add(-10 * time.Second)
	self.set(last, true)
	eq(t, source(t.Context()), []string{"self chrony unsynced"})
}
