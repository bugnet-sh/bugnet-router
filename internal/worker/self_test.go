package worker_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river/rivertype"

	"github.com/bugnet-sh/bugnet-router/internal/jobargs"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/worker"
)

// hostSelf is a local provider named self whose daemon reports and pushes the test controls
type hostSelf struct {
	*local.Provider
	mu      sync.Mutex
	report  provider.HostReport
	reached bool
	pushes  [][2][]byte
	pushErr error
}

func newHostSelf(t *testing.T) *hostSelf {
	t.Helper()
	return &hostSelf{Provider: newLocal(t, "self")}
}

func (h *hostSelf) HostReport() (provider.HostReport, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.report
	r.Problems = append([]string(nil), r.Problems...)
	return r, h.reached
}

func (h *hostSelf) PushGateCertificate(_ context.Context, certPEM, keyPEM []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pushErr != nil {
		return h.pushErr
	}
	h.pushes = append(h.pushes, [2][]byte{bytes.Clone(certPEM), bytes.Clone(keyPEM)})
	return nil
}

// set makes r the newest report, reached or not
func (h *hostSelf) set(r provider.HostReport, reached bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.report, h.reached = r, reached
}

func (h *hostSelf) pushed() [][2][]byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([][2][]byte(nil), h.pushes...)
}

var (
	_ provider.HostReporter   = (*hostSelf)(nil)
	_ provider.GateCertPusher = (*hostSelf)(nil)
)

// good is a reading of the daemon at now with nothing wrong
func good(now time.Time) provider.HostReport {
	return provider.HostReport{At: now, Skew: 300 * time.Millisecond, MaxSkew: 2 * time.Second}
}

// beats is an outside heartbeat check that counts its GETs
type beats struct {
	n      atomic.Int32
	method atomic.Value
	srv    *httptest.Server
}

func newBeats(t *testing.T) *beats {
	t.Helper()
	b := &beats{}
	b.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		b.method.Store(r.Method)
		b.n.Add(1)
		_, _ = rw.Write([]byte("OK"))
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *beats) url() string { return b.srv.URL + "/ping/7f0c1e2a-secret-path" }

func (b *beats) count() int { return int(b.n.Load()) }

// stillClock is a clock that stands at a fixed time until the test moves it
func stillClock() *clock {
	return &clock{at: time.Now().UTC().Truncate(time.Second)}
}

// certPair writes a fresh self-signed pair as bugnet-certs names them and returns its bytes
func certPair(t *testing.T, dir string) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "h1.hosts.bugnet.sh"},
		DNSNames: []string{"h1.hosts.bugnet.sh"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(90 * 24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder})
	for name, b := range map[string][]byte{"fullchain.pem": certPEM, "key.pem": keyPEM} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	return certPEM, keyPEM
}

func TestSelfJobsScheduled(t *testing.T) {
	got := worker.PollEvery(worker.Deps{}, newHostSelf(t))
	eq(t, got["self_window"], time.Minute)
	eq(t, got["self_cert_push"], 24*time.Hour)
	// A provider of another name, or a self without the daemon's interfaces, gets neither job
	for _, p := range []provider.Provider{newLocal(t, "self"),
		&hostSelf{Provider: newLocal(t, "local")}} {
		got := worker.PollEvery(worker.Deps{}, p)
		for _, kind := range []string{"self_window", "self_cert_push"} {
			if _, ok := got[kind]; ok {
				t.Errorf("%s got %s", p.Name(), kind)
			}
		}
	}
	window, push := jobargs.SelfWindow{}.InsertOpts(), jobargs.SelfCertPush{}.InsertOpts()
	eq(t, window.MaxAttempts, 1)
	if push.MaxAttempts < 2 {
		t.Errorf("self_cert_push retries %d times, want a failed push retried", push.MaxAttempts)
	}
	// A unique insert that skips a running job keeps the job to one run at a time
	for _, o := range [][]rivertype.JobState{window.UniqueOpts.ByState, push.UniqueOpts.ByState} {
		if !slices.Contains(o, rivertype.JobStateRunning) {
			t.Errorf("a self job's unique states are %v, so it may run twice at once", o)
		}
	}
}

func TestCertPushSendsPair(t *testing.T) {
	var logs syncBuffer
	dir := t.TempDir()
	h := newHostSelf(t)
	e := newEnv(t, options{providers: []provider.Provider{h}, selfCertDir: dir, log: &logs})
	certPEM, keyPEM := certPair(t, dir)
	e.start(t)
	e.run(t, jobargs.SelfCertPush{})
	pushed := h.pushed()
	eq(t, len(pushed), 1)
	if !bytes.Equal(pushed[0][0], certPEM) || !bytes.Equal(pushed[0][1], keyPEM) {
		t.Fatal("the pushed pair differs from the files in cert_dir")
	}

	// A missing file completes the job without a retry, so the next try is the next day's run
	if err := os.Remove(filepath.Join(dir, "key.pem")); err != nil {
		t.Fatal(err)
	}
	e.run(t, jobargs.SelfCertPush{})
	eq(t, len(h.pushed()), 1)
	if !strings.Contains(logs.String(), filepath.Join(dir, "key.pem")) {
		t.Errorf("the log does not name the missing file:\n%s", logs.String())
	}

	// A pair whose key is another certificate's is never sent, and neither key is logged
	otherDir := t.TempDir()
	_, otherKey := certPair(t, otherDir)
	certPair(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "key.pem"), otherKey, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := e.worker.PushSelfCert(t.Context()); err != nil {
		t.Fatalf("a bad pair gave %v, want it logged for the next day", err)
	}
	eq(t, len(h.pushed()), 1)
	for _, k := range [][]byte{keyPEM, otherKey} {
		body := strings.Split(string(k), "\n")[1]
		if strings.Contains(logs.String(), body) {
			t.Fatal("the log holds key material")
		}
	}

	// A push the daemon refuses fails the run, so River retries it
	certPair(t, dir)
	h.mu.Lock()
	h.pushErr = errors.New("daemon unreachable")
	h.mu.Unlock()
	if err := e.worker.PushSelfCert(t.Context()); err == nil {
		t.Fatal("a refused push gave no error")
	}
}

func TestCertPushWithoutSelfDoesNothing(t *testing.T) {
	dir := t.TempDir()
	certPair(t, dir)
	e := newEnv(t, options{selfCertDir: dir})
	if err := e.worker.PushSelfCert(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCertPushNeedsCertDir(t *testing.T) {
	var logs syncBuffer
	h := newHostSelf(t)
	e := newEnv(t, options{providers: []provider.Provider{h}, log: &logs})
	// A pair in the working directory is never the one an empty cert_dir sends
	dir := t.TempDir()
	certPair(t, dir)
	t.Chdir(dir)
	if err := e.worker.PushSelfCert(t.Context()); err != nil {
		t.Fatal(err)
	}
	eq(t, len(h.pushed()), 0)
	if !strings.Contains(logs.String(), "cert_dir") {
		t.Errorf("the log does not say cert_dir is empty:\n%s", logs.String())
	}
}

// paidOn records a ready paid placement of payer on a sandbox of prov, its 600 s bought
func (e *env) paidOn(t *testing.T, prov provider.Provider, payer string) store.Placement {
	t.Helper()
	ctx := t.Context()
	sha := make([]byte, 32)
	if _, err := rand.Read(sha); err != nil {
		t.Fatal(err)
	}
	p, _, err := e.store.CreatePlacement(ctx, store.NewPlacement{
		HandleSHA256: sha, OrderID: uuid.NewString(), PackageID: smallPkg, Payer: payer,
		FeePayer: facilitator, AmountMicros: smallPrice, SecondsBought: 600,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := e.sandbox(t, prov, e.labelsFor(p.ID))
	now := time.Now()
	if err := e.store.MarkPlacementReady(ctx, p.ID, ref, small.Name, now.Add(-time.Second),
		now.Add(10*time.Minute), nil); err != nil {
		t.Fatal(err)
	}
	return e.reload(t, p.ID)
}

func TestWindowEndsLiveSelf(t *testing.T) {
	h := newHostSelf(t)
	other := newLocal(t, "local")
	e := newEnv(t, options{providers: []provider.Provider{h, other}})
	ctx := t.Context()
	var live []store.Placement
	for range 3 {
		live = append(live, e.paidOn(t, h, payerA))
	}
	kept := e.paidOn(t, other, payerA)

	// A cordon for another reason ends nothing
	cordoned := good(time.Now())
	cordoned.Cordoned, cordoned.CordonReason = true, "memory"
	h.set(cordoned, true)
	if err := e.worker.SelfWindow(ctx); err != nil {
		t.Fatal(err)
	}
	for _, p := range append(live, kept) {
		eq(t, e.reload(t, p.ID).State, store.PlacementReady)
	}

	// A report that did not reach the daemon ends nothing, even one that last read a window
	cordoned.At, cordoned.CordonReason = time.Now(), "window"
	h.set(cordoned, false)
	if err := e.worker.SelfWindow(ctx); err != nil {
		t.Fatal(err)
	}
	eq(t, e.reload(t, live[0].ID).State, store.PlacementReady)

	cordoned.At = time.Now()
	h.set(cordoned, true)
	if err := e.worker.SelfWindow(ctx); err != nil {
		t.Fatal(err)
	}
	for _, p := range live {
		got := e.reload(t, p.ID)
		eq(t, got.State, store.PlacementTerminated)
		eq(t, got.TerminationReason, saga.ReasonOperator)
		eq(t, got.Refundable, true)
		eq(t, got.EndActor, "router")
		var ev map[string]string
		if err := json.Unmarshal(got.EndEvidence, &ev); err != nil {
			t.Fatal(err)
		}
		eq(t, ev["source"], "self_window")
		eq(t, ev["provider"], "self")
		if exists(t, h, *got.ProviderRef) {
			t.Errorf("placement %s's sandbox is still there", p.ID)
		}
	}
	eq(t, e.reload(t, kept.ID).State, store.PlacementReady)
	evs := e.pendingEvents(t, saga.EventTerminated)
	eq(t, len(evs), 3)
	for _, ev := range evs {
		if ev.UnusedSeconds == nil || *ev.UnusedSeconds < 500 || *ev.UnusedSeconds > 600 {
			t.Errorf("terminated event %+v, want about 600 unused seconds", ev)
		}
		if len(ev.Refunds) != 1 || ev.Refunds[0].RefundMicros <= 0 {
			t.Errorf("refunds %+v, want one priced entry", ev.Refunds)
		}
	}

	// The next run finds nothing left to end
	if err := e.worker.SelfWindow(ctx); err != nil {
		t.Fatal(err)
	}
	eq(t, len(e.pendingEvents(t, saga.EventTerminated)), 3)
}

func TestSelfWindowJobRunsOnRiver(t *testing.T) {
	h := newHostSelf(t)
	e := newEnv(t, options{providers: []provider.Provider{h}})
	p := e.paidOn(t, h, payerA)
	r := good(time.Now())
	r.Cordoned, r.CordonReason = true, "window"
	h.set(r, true)
	e.start(t)
	e.run(t, jobargs.SelfWindow{})
	eq(t, e.reload(t, p.ID).TerminationReason, saga.ReasonOperator)
}

func TestHeartbeatAfterGoodReading(t *testing.T) {
	b := newBeats(t)
	c := stillClock()
	h := newHostSelf(t)
	e := newEnv(t, options{
		providers: []provider.Provider{h}, heartbeatURL: b.url(), workerClock: c,
	})
	ctx := t.Context()
	run := func() {
		t.Helper()
		if err := e.worker.SelfWindow(ctx); err != nil {
			t.Fatal(err)
		}
	}
	h.set(good(c.Now()), true)
	run()
	eq(t, b.count(), 1)
	eq(t, b.method.Load(), any(http.MethodGet))
	// A second run inside the minute sends nothing more
	c.Advance(20 * time.Second)
	h.set(good(c.Now()), true)
	run()
	eq(t, b.count(), 1)
	// A run a minute after the beat, even a little early, sends the next
	c.Advance(35 * time.Second)
	h.set(good(c.Now()), true)
	run()
	eq(t, b.count(), 2)
	c.Advance(time.Minute)
	h.set(good(c.Now()), true)
	run()
	eq(t, b.count(), 3)

	// A failed reading sends nothing, and neither does a stale one
	c.Advance(time.Minute)
	h.set(good(c.Now()), false)
	run()
	eq(t, b.count(), 3)
	c.Advance(time.Minute)
	h.set(good(c.Now().Add(-31*time.Second)), true)
	run()
	eq(t, b.count(), 3)
	// Nor does a report stamped after now, the router's clock having stepped back
	h.set(good(c.Now().Add(time.Minute)), true)
	run()
	eq(t, b.count(), 3)

	// A good reading again beats at once
	h.set(good(c.Now()), true)
	run()
	eq(t, b.count(), 4)
}

func TestHeartbeatNeverLogsItsAddress(t *testing.T) {
	var logs syncBuffer
	c := stillClock()
	h := newHostSelf(t)
	// Nothing listens on port 1, so the GET fails and its error is logged
	e := newEnv(t, options{
		providers: []provider.Provider{h}, heartbeatURL: "http://127.0.0.1:1/ping/secret-uuid",
		workerClock: c, log: &logs,
	})
	h.set(good(c.Now()), true)
	if err := e.worker.SelfWindow(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "heartbeat") {
		t.Fatalf("no heartbeat failure was logged:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "secret-uuid") {
		t.Fatalf("the log names the heartbeat address:\n%s", logs.String())
	}
}

func TestNoHeartbeatOnSkew(t *testing.T) {
	b := newBeats(t)
	c := stillClock()
	h := newHostSelf(t)
	e := newEnv(t, options{
		providers: []provider.Provider{h}, heartbeatURL: b.url(), workerClock: c,
	})
	// Admission adds half the round trip to the skew, so a slow read in step sends no GET either
	for _, s := range [][2]time.Duration{
		{3 * time.Second, 0}, {2*time.Second + time.Millisecond, 0},
		{0, 2100 * time.Millisecond}, {100 * time.Millisecond, 2100 * time.Millisecond},
		{time.Second, time.Second + 1},
	} {
		r := good(c.Now())
		r.Skew, r.Slack = s[0], s[1]
		h.set(r, true)
		if err := e.worker.SelfWindow(t.Context()); err != nil {
			t.Fatal(err)
		}
		if b.count() != 0 {
			t.Fatalf("skew %s slack %s sent a GET", s[0], s[1])
		}
		c.Advance(time.Minute)
	}
	// A skew and slack of MaxSkew together still beat, as admission still starts sandboxes
	for i, s := range [][2]time.Duration{{2 * time.Second, 0}, {time.Second, time.Second}} {
		r := good(c.Now())
		r.Skew, r.Slack = s[0], s[1]
		h.set(r, true)
		if err := e.worker.SelfWindow(t.Context()); err != nil {
			t.Fatal(err)
		}
		eq(t, b.count(), i+1)
		c.Advance(time.Minute)
	}
}

func TestNoHeartbeatWhileCordoned(t *testing.T) {
	b := newBeats(t)
	c := stillClock()
	h := newHostSelf(t)
	e := newEnv(t, options{
		providers: []provider.Provider{h}, heartbeatURL: b.url(), workerClock: c,
	})
	for _, reason := range []string{"memory", "escape", ""} {
		r := good(c.Now())
		r.Cordoned, r.CordonReason = true, reason
		h.set(r, true)
		if err := e.worker.SelfWindow(t.Context()); err != nil {
			t.Fatal(err)
		}
		eq(t, b.count(), 0)
		c.Advance(time.Minute)
	}
	r := good(c.Now())
	r.Cordoned, r.CordonReason = true, "window"
	h.set(r, true)
	if err := e.worker.SelfWindow(t.Context()); err != nil {
		t.Fatal(err)
	}
	eq(t, b.count(), 1)
}
