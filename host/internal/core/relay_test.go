package core

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/relay"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// coreRoutes is the route socket's two calls answered by the core itself
type coreRoutes struct{ c *Core }

func (r coreRoutes) Lookup(id string) (routes.Route, bool, error) {
	rt, ok := r.c.Route(id)
	return rt, ok, nil
}

func (r coreRoutes) Wake(id string) error { return r.c.Wake(context.Background(), id) }

// slotGate is whatever gate answers at one G(N), counting the requests that reach it
type slotGate struct {
	mu   sync.Mutex
	hits []string
	srv  *httptest.Server
}

func (g *slotGate) reached() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.hits...)
}

func TestRelayNeverRoutesAReusedSlot(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a := r.create(r.prod(), "a", "canary", time.Hour)
	tokA, err := r.core.OpenGate(ctx, r.prod(), a.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	g := &slotGate{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		g.mu.Lock()
		g.hits = append(g.hits, q.Header.Get(relay.HeaderVM))
		g.mu.Unlock()
		w.Header().Set("Bugnet-Gate-Response", "1")
		_, _ = io.WriteString(w, "gate")
	}))
	defer g.srv.Close()
	slotG := netslotG(a.Slot)
	var dialed []netip.Addr
	var dmu sync.Mutex
	dial := func(ctx context.Context, addr netip.Addr) (net.Conn, error) {
		dmu.Lock()
		dialed = append(dialed, addr)
		dmu.Unlock()
		var d net.Dialer
		return d.DialContext(ctx, "tcp", g.srv.Listener.Addr().String())
	}
	front := httptest.NewServer(relay.Handler(coreRoutes{r.core}, dial))
	defer front.Close()
	send := func(id, tok string) int {
		t.Helper()
		q, _ := http.NewRequest(http.MethodGet, front.URL+"/", nil)
		q.Header.Set(relay.HeaderVM, id)
		q.Header.Set(relay.HeaderToken, tok)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if got := send(a.ID, tokA); got != http.StatusOK || len(g.reached()) != 1 {
		t.Fatalf("a's own route gave %d and reached the gate %d times", got, len(g.reached()))
	}
	r.advance(time.Minute)
	if err := r.core.Destroy(ctx, r.prod(), a.ID, records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	if got := send(a.ID, tokA); got != http.StatusBadGateway {
		t.Errorf("a's id and token after its end gave %d, want 502", got)
	}
	r.advance(time.Minute)
	b := r.create(r.prod(), "b", "canary", time.Hour)
	if b.Slot != a.Slot {
		t.Fatalf("b took slot %d, not a's freed %d", b.Slot, a.Slot)
	}
	tokB, err := r.core.OpenGate(ctx, r.prod(), b.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	if got := send(a.ID, tokA); got != http.StatusBadGateway {
		t.Errorf("a's id and token with b in its slot gave %d, want 502", got)
	}
	// a has no route, so b's token on a's id never reaches the token check
	if got := send(a.ID, tokB); got != http.StatusBadGateway {
		t.Errorf("b's token on a's id gave %d, want 502", got)
	}
	if got := send(b.ID, tokA); got != http.StatusForbidden {
		t.Errorf("a's token on b's id gave %d, want 403", got)
	}
	if hits := g.reached(); len(hits) != 1 {
		t.Fatalf("after a's end the slot's gate was reached by %v", hits[1:])
	}
	if got := send(b.ID, tokB); got != http.StatusOK {
		t.Errorf("b's own route gave %d", got)
	}
	if hits := g.reached(); len(hits) != 2 || hits[1] != b.ID {
		t.Errorf("the slot's gate saw %v, want a's request then b's", hits)
	}
	dmu.Lock()
	defer dmu.Unlock()
	for _, addr := range dialed {
		if addr != slotG {
			t.Errorf("the relay dialed %s, not the slot's %s", addr, slotG)
		}
	}
	if len(dialed) != 2 {
		t.Errorf("the relay dialed %d times, want a's request and b's alone", len(dialed))
	}
}

func TestRelayRechecksTheRouteAfterItsDial(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a := r.create(r.prod(), "a", "canary", time.Hour)
	tokA, err := r.core.OpenGate(ctx, r.prod(), a.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	g := &slotGate{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		g.mu.Lock()
		g.hits = append(g.hits, q.Header.Get(relay.HeaderVM))
		g.mu.Unlock()
		w.Header().Set("Bugnet-Gate-Response", "1")
	}))
	defer g.srv.Close()
	// the relay's first dial waits while a ends and b takes its slot
	dialing, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var dialed netip.Addr
	dial := func(ctx context.Context, addr netip.Addr) (net.Conn, error) {
		once.Do(func() {
			dialed = addr
			close(dialing)
			<-proceed
		})
		var d net.Dialer
		return d.DialContext(ctx, "tcp", g.srv.Listener.Addr().String())
	}
	front := httptest.NewServer(relay.Handler(coreRoutes{r.core}, dial))
	defer front.Close()
	var released sync.Once
	release := func() { released.Do(func() { close(proceed) }) }
	defer release()
	status := make(chan int, 1)
	go func() {
		q, _ := http.NewRequest(http.MethodGet, front.URL+"/", nil)
		q.Header.Set(relay.HeaderVM, a.ID)
		q.Header.Set(relay.HeaderToken, tokA)
		resp, err := front.Client().Do(q)
		if err != nil {
			status <- 0
			return
		}
		_ = resp.Body.Close()
		status <- resp.StatusCode
	}()
	select {
	case <-dialing:
	case <-time.After(10 * time.Second):
		t.Fatal("the relay never dialed a's gate")
	}
	r.advance(time.Minute)
	if err := r.core.Destroy(ctx, r.prod(), a.ID, records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Minute)
	b := r.create(r.prod(), "b", "canary", time.Hour)
	if b.Slot != a.Slot || dialed != netslotG(a.Slot) {
		t.Fatalf("b took slot %d, the relay dialed %s, want a's slot %d at %s", b.Slot, dialed,
			a.Slot, netslotG(a.Slot))
	}
	if _, err := r.core.OpenGate(ctx, r.prod(), b.ID, 29417); err != nil {
		t.Fatal(err)
	}
	release()
	if got := <-status; got != http.StatusBadGateway {
		t.Errorf("a's request whose slot passed to b mid dial gave %d, want 502", got)
	}
	if hits := g.reached(); len(hits) != 0 {
		t.Errorf("a's request reached slot %d's gate after b took it: %v", a.Slot, hits)
	}
}

// TestAWrongTokenNeverWakesAPausedVM resumes and counts as activity only a request with the token
func TestAWrongTokenNeverWakesAPausedVM(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a := r.create(r.prod(), "a", "canary", time.Hour)
	tok, err := r.core.OpenGate(ctx, r.prod(), a.ID, 29417)
	if err != nil {
		t.Fatal(err)
	}
	g := &slotGate{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Bugnet-Gate-Response", "1")
	}))
	defer g.srv.Close()
	dial := func(ctx context.Context, _ netip.Addr) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", g.srv.Listener.Addr().String())
	}
	front := httptest.NewServer(relay.Handler(coreRoutes{r.core}, dial))
	defer front.Close()
	send := func(tok string) int {
		t.Helper()
		q, _ := http.NewRequest(http.MethodGet, front.URL+"/", nil)
		q.Header.Set(relay.HeaderVM, a.ID)
		q.Header.Set(relay.HeaderToken, tok)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	active := func() time.Time {
		r.core.mu.Lock()
		defer r.core.mu.Unlock()
		return r.core.vms[a.ID].active
	}
	wrong := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	// a running VM's idle time goes on through a wrong token
	before := active()
	r.advance(time.Second)
	if got := send(wrong); got != http.StatusForbidden || !active().Equal(before) {
		t.Errorf("a wrong token gave %d and moved the VM's activity to %v", got, active())
	}
	r.core.Sweep()
	r.advance(61 * time.Second)
	r.core.Sweep()
	if !r.core.paused(a.ID) {
		t.Fatalf("the idle VM did not pause: %v", r.steps())
	}
	r.clearLog()
	if got := send(wrong); got != http.StatusForbidden || slices.Contains(r.steps(), "resume") ||
		!r.core.paused(a.ID) {
		t.Errorf("a wrong token gave %d, did %v, paused %v", got, r.steps(), r.core.paused(a.ID))
	}
	if got := send(tok); got != http.StatusOK || r.core.paused(a.ID) ||
		!slices.Contains(r.steps(), "resume") {
		t.Errorf("the token gave %d, did %v, paused %v", got, r.steps(), r.core.paused(a.ID))
	}
}
