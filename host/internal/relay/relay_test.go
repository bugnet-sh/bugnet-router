package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/netip"
	"net/textproto"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
	"weak"

	"golang.org/x/net/websocket"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

const (
	vmA = "vm-0123456789abcdef0123"
	vmB = "vm-fedcba9876543210fedc"
)

var gA = netip.MustParseAddr("10.12.0.7")

func TestMain(m *testing.M) {
	setLog(quiet)
	// a wait that outlived its test would write into another test's lines
	endWait = func(time.Duration, func()) {}
	os.Exit(m.Run())
}

// quiet drops the relay's lines
func quiet(string, ...any) {}

// logTo sends the relay's lines to f until the test ends, and drops those a timer writes later
func logTo(t *testing.T, f func(string, ...any)) {
	var mu sync.Mutex
	ended := false
	setLog(func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		if !ended {
			f(format, args...)
		}
	})
	t.Cleanup(func() {
		setLog(quiet)
		mu.Lock()
		ended = true
		mu.Unlock()
	})
}

// mint answers a route token as the core sends it and the hex hash its record keeps (S25)
func mint(t testing.TB) (string, string) {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(raw), hex.EncodeToString(sum[:])
}

// book logs, in order, what the relay asked of the core and where it dialed
type book struct {
	mu    sync.Mutex
	steps []string
}

func (b *book) add(s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.steps = append(b.steps, s)
}

func (b *book) all() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.steps)
}

func (b *book) count(prefix string) int {
	n := 0
	for _, s := range b.all() {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}
	return n
}

// fakeRoutes is the core's route socket as the relay sees it
type fakeRoutes struct {
	b         *book
	mu        sync.Mutex
	routes    map[string]routes.Route
	lookupErr error
	wakeErr   error
}

func (f *fakeRoutes) Lookup(id string) (routes.Route, bool, error) {
	f.b.add("lookup " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return routes.Route{}, false, f.lookupErr
	}
	r, ok := f.routes[id]
	return r, ok, nil
}

func (f *fakeRoutes) Wake(id string) error {
	f.b.add("wake " + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wakeErr
}

// rig is a relay in front of one fake gate, with VM vmA's route and token
type rig struct {
	b      *book
	rc     *fakeRoutes
	gate   *httptest.Server
	relay  *httptest.Server
	token  string
	hits   int
	hitsMu sync.Mutex
	seen   http.Header
	uri    string
	// beforeDial runs as the relay dials, before the connect
	beforeDial func()
}

func newRig(t *testing.T, gate http.Handler) *rig {
	t.Helper()
	r := &rig{b: &book{}}
	tok, hash := mint(t)
	r.token = tok
	r.rc = &fakeRoutes{b: r.b, routes: map[string]routes.Route{
		vmA: {ID: vmA, Slot: 3, Addr: gA, Port: 29417, TokenHash: hash},
	}}
	r.gate = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		r.hitsMu.Lock()
		r.hits++
		r.seen = q.Header.Clone()
		r.uri = q.RequestURI
		r.hitsMu.Unlock()
		gate.ServeHTTP(w, q)
	}))
	t.Cleanup(r.gate.Close)
	r.relay = httptest.NewServer(newHandler(r.rc, r.dial, newBudget(heldBudget, vmBudget)))
	t.Cleanup(r.relay.Close)
	return r
}

// dial reaches the fake gate for G(N) of slot 3 alone
func (r *rig) dial(ctx context.Context, a netip.Addr) (net.Conn, error) {
	r.b.add("dial " + a.String())
	if r.beforeDial != nil {
		r.beforeDial()
	}
	if a != gA {
		return nil, fmt.Errorf("no gate at %s", a)
	}
	var d net.Dialer
	return d.DialContext(ctx, "tcp", r.gate.Listener.Addr().String())
}

func (r *rig) seenHeader() http.Header {
	r.hitsMu.Lock()
	defer r.hitsMu.Unlock()
	return r.seen.Clone()
}

func (r *rig) seenURI() string {
	r.hitsMu.Lock()
	defer r.hitsMu.Unlock()
	return r.uri
}

func (r *rig) gateHits() int {
	r.hitsMu.Lock()
	defer r.hitsMu.Unlock()
	return r.hits
}

// get sends a request to the relay with the given header lines
func (r *rig) get(t *testing.T, h http.Header) *http.Response {
	t.Helper()
	q, err := http.NewRequest(http.MethodGet, r.relay.URL+"/x?y=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	q.Header = h
	resp, err := r.relay.Client().Do(q)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func (r *rig) routed() http.Header {
	h := http.Header{}
	h.Set(HeaderVM, vmA)
	h.Set(HeaderToken, r.token)
	return h
}

var okGate = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Bugnet-Gate-Response", "1")
	_, _ = io.WriteString(w, "from the gate")
})

func TestRelayHeaders(t *testing.T) {
	answer := http.Header{
		"Bugnet-Gate-Response": {"1"},
		"Bugnet-Gate-Version":  {"1"},
		"Bugnet-Cache-Control": {"no-store"},
		"Bugnet-Server":        {"app/2"},
		"Bugnet-Multi":         {"one", "two, three"},
	}
	r := newRig(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, vs := range answer {
			w.Header()[k] = vs
		}
		w.WriteHeader(http.StatusTeapot)
	}))
	sent := r.routed()
	sent["Bugnet-Gate"] = []string{"gate-key-fixture"}
	sent["Bugnet-Port"] = []string{"8080"}
	sent["Bugnet-Host"] = []string{"8080-abc.preview.bugnet.sh"}
	sent["Bugnet-Client-Ip"] = []string{"203.0.113.9"}
	sent["Bugnet-Origin"] = []string{"https://8080-abc.preview.bugnet.sh"}
	sent["Bugnet-Extra"] = []string{"a", "b,c"}
	resp := r.get(t, sent.Clone())
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status %d", resp.StatusCode)
	}
	seen := r.seenHeader()
	for k, vs := range sent {
		if !slices.Equal(seen[k], vs) {
			t.Errorf("the gate got %s %q, want %q", k, seen[k], vs)
		}
	}
	for k := range seen {
		if strings.HasPrefix(k, "Bugnet-") && sent[k] == nil {
			t.Errorf("the relay added %s %q toward the gate", k, seen[k])
		}
	}
	for k, vs := range answer {
		if !slices.Equal(resp.Header[k], vs) {
			t.Errorf("the client got %s %q, want %q", k, resp.Header[k], vs)
		}
	}
	for k := range resp.Header {
		if strings.HasPrefix(k, "Bugnet-") && answer[k] == nil {
			t.Errorf("the relay added %s %q toward the client", k, resp.Header[k])
		}
	}

	quiet := newRig(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "no gate header")
	}))
	if got := quiet.get(t, quiet.routed()); got.StatusCode != http.StatusOK ||
		got.Header.Get("Bugnet-Gate-Response") != "" {
		t.Errorf("a gate answer without Bugnet-Gate-Response reached the client as %d %q",
			got.StatusCode, got.Header.Get("Bugnet-Gate-Response"))
	}
}

func TestRelayKeepsTheVisitorsBytes(t *testing.T) {
	r := newRig(t, okGate)
	// ReverseProxy alone would drop every parameter here but d, the edge and the gate keep them
	const uri = "/a%2Fb//c?a=1;b=2&q=100%&x=%zz&d=1"
	q, err := http.NewRequest(http.MethodGet, r.relay.URL+uri, nil)
	if err != nil {
		t.Fatal(err)
	}
	q.Header = r.routed()
	resp, err := r.relay.Client().Do(q)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || r.seenURI() != uri {
		t.Errorf("the gate got %q and the client %d, the edge sent %q", r.seenURI(),
			resp.StatusCode, uri)
	}
}

func TestBadToken403(t *testing.T) {
	r := newRig(t, okGate)
	other, _ := mint(t)
	raw, _ := base64.RawURLEncoding.DecodeString(r.token)
	for name, tokens := range map[string][]string{
		"wrong":       {other},
		"missing":     nil,
		"empty":       {""},
		"not base64":  {"!!" + r.token[2:]},
		"padded":      {base64.URLEncoding.EncodeToString(raw)},
		"std base64":  {base64.StdEncoding.EncodeToString(raw)},
		"short":       {base64.RawURLEncoding.EncodeToString(raw[:31])},
		"long":        {base64.RawURLEncoding.EncodeToString(append(raw, 0))},
		"the hash":    {hex.EncodeToString(raw)},
		"two headers": {r.token, r.token},
	} {
		t.Run(name, func(t *testing.T) {
			h := http.Header{}
			h.Set(HeaderVM, vmA)
			if tokens != nil {
				h[HeaderToken] = tokens
			}
			resp := r.get(t, h)
			if resp.StatusCode != http.StatusForbidden {
				t.Errorf("status %d, want 403", resp.StatusCode)
			}
			if resp.Header.Get("Bugnet-Gate-Response") != "" {
				t.Error("the relay's 403 carries Bugnet-Gate-Response")
			}
		})
	}
	if n := r.b.count("dial ") + r.b.count("wake "); n != 0 || r.gateHits() != 0 {
		t.Errorf("a bad token dialed or woke %d times and reached the gate %d times: %v", n,
			r.gateHits(), r.b.all())
	}
	if got := r.get(t, r.routed()); got.StatusCode != http.StatusOK {
		t.Errorf("the right token gave %d", got.StatusCode)
	}
}

func TestGoneVM502(t *testing.T) {
	cases := map[string]struct {
		vm  []string
		set func(r *rig)
	}{
		"unknown VM":     {vm: []string{vmB}},
		"no VM header":   {},
		"bad VM id":      {vm: []string{"../" + vmA}},
		"two VM headers": {vm: []string{vmA, vmA}},
		"core down": {vm: []string{vmA}, set: func(r *rig) {
			r.rc.lookupErr = errors.New("dial unix routes.sock: connection refused")
		}},
		"route of another VM": {vm: []string{vmA}, set: func(r *rig) {
			rt := r.rc.routes[vmA]
			rt.ID = vmB
			r.rc.routes[vmA] = rt
		}},
		"no IPv4 address": {vm: []string{vmA}, set: func(r *rig) {
			rt := r.rc.routes[vmA]
			rt.Addr = netip.MustParseAddr("fd00::7")
			r.rc.routes[vmA] = rt
		}},
		"gate down": {vm: []string{vmA}, set: func(r *rig) { r.gate.Close() }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, okGate)
			if tc.set != nil {
				tc.set(r)
			}
			h := r.routed()
			h.Del(HeaderVM)
			if tc.vm != nil {
				h[HeaderVM] = tc.vm
			}
			resp := r.get(t, h)
			if resp.StatusCode != http.StatusBadGateway {
				t.Errorf("status %d, want 502", resp.StatusCode)
			}
			if resp.Header.Get("Bugnet-Gate-Response") != "" {
				t.Error("the relay's 502 carries Bugnet-Gate-Response")
			}
			if r.gateHits() != 0 {
				t.Errorf("the gate was reached %d times", r.gateHits())
			}
		})
	}
}

func TestWakesPausedVM(t *testing.T) {
	r := newRig(t, okGate)
	rt := r.rc.routes[vmA]
	rt.Paused = true
	r.rc.routes[vmA] = rt
	if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	want := []string{"lookup " + vmA, "wake " + vmA, "dial " + gA.String(), "lookup " + vmA}
	if got := r.b.all(); !slices.Equal(got, want) {
		t.Errorf("the relay did %v, want %v", got, want)
	}

	r.rc.wakeErr = errors.New("VM is not live")
	r.b = &book{}
	r.rc.b = r.b
	if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusBadGateway {
		t.Errorf("a failed wake gave %d, want 502", resp.StatusCode)
	}
	if n := r.b.count("dial "); n != 0 {
		t.Errorf("the relay dialed after a failed wake: %v", r.b.all())
	}

	// a running VM's request with its token counts as its use, through the same wake
	r.rc.wakeErr = nil
	rt.Paused = false
	r.rc.routes[vmA] = rt
	r.b = &book{}
	r.rc.b = r.b
	if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := r.b.all(); !slices.Equal(got, want) {
		t.Errorf("the relay did %v for a running VM, want %v", got, want)
	}
}

func TestRelayRechecksTheRouteAfterTheDial(t *testing.T) {
	for name, change := range map[string]func(rc *fakeRoutes){
		"the VM ended": func(rc *fakeRoutes) { delete(rc.routes, vmA) },
		"the VM moved": func(rc *fakeRoutes) {
			rt := rc.routes[vmA]
			rt.Slot, rt.Addr = 4, netip.MustParseAddr("10.12.0.9")
			rc.routes[vmA] = rt
		},
		"another VM's route": func(rc *fakeRoutes) {
			rt := rc.routes[vmA]
			rt.ID = vmB
			rc.routes[vmA] = rt
		},
		"the core is down": func(rc *fakeRoutes) {
			rc.lookupErr = errors.New("dial unix routes.sock: connection refused")
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, okGate)
			r.beforeDial = func() {
				r.rc.mu.Lock()
				defer r.rc.mu.Unlock()
				change(r.rc)
			}
			resp := r.get(t, r.routed())
			if resp.StatusCode != http.StatusBadGateway ||
				resp.Header.Get("Bugnet-Gate-Response") != "" {
				t.Errorf("status %d %v, want the relay's own 502", resp.StatusCode, resp.Header)
			}
			if r.gateHits() != 0 {
				t.Error("the request reached the slot's gate after its VM left the slot")
			}
		})
	}
	r := newRig(t, okGate)
	if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	want := []string{"lookup " + vmA, "wake " + vmA, "dial " + gA.String(), "lookup " + vmA}
	if got := r.b.all(); !slices.Equal(got, want) {
		t.Errorf("the relay did %v, want %v", got, want)
	}
}

func TestWebSocketEcho(t *testing.T) {
	r := newRig(t, websocket.Handler(func(c *websocket.Conn) {
		for {
			var msg string
			if websocket.Message.Receive(c, &msg) != nil || websocket.Message.Send(c, msg) != nil {
				return
			}
		}
	}))
	u := "ws" + strings.TrimPrefix(r.relay.URL, "http") + "/echo"
	cfg, err := websocket.NewConfig(u, "https://8080-abc.preview.bugnet.sh")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Header = r.routed()
	ws, err := websocket.DialConfig(cfg)
	if err != nil {
		t.Fatalf("the upgrade through the relay failed: %v", err)
	}
	defer func() { _ = ws.Close() }()
	_ = ws.SetDeadline(time.Now().Add(10 * time.Second))
	for _, msg := range []string{"hello", strings.Repeat("x", 70000), "bye"} {
		if err := websocket.Message.Send(ws, msg); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := websocket.Message.Receive(ws, &got); err != nil || got != msg {
			t.Fatalf("echo of %d bytes gave %d bytes, %v", len(msg), len(got), err)
		}
	}

	cfg.Header.Set(HeaderToken, "wrong")
	if _, err := websocket.DialConfig(cfg); err == nil {
		t.Error("an upgrade with a wrong token went through")
	}
}

func TestSSENotBuffered(t *testing.T) {
	// the proxy flushes event streams by its own rule, a sized body by FlushInterval -1 alone
	for name, kind := range map[string]string{
		"event stream": "text/event-stream",
		"sized body":   "application/octet-stream",
	} {
		t.Run(name, func(t *testing.T) {
			sseInOrder(t, kind)
		})
	}
}

// sseInOrder has the gate hold its second event until the client read the first
func sseInOrder(t *testing.T, kind string) {
	const one, two = "data: 1\n\n", "data: 2\n\n"
	got1 := make(chan struct{})
	waited := make(chan bool, 1)
	r := newRig(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", kind)
		if kind != "text/event-stream" {
			w.Header().Set("Content-Length", fmt.Sprint(len(one)+len(two)))
		}
		_, _ = io.WriteString(w, one)
		w.(http.Flusher).Flush()
		select {
		case <-got1:
			waited <- true
		case <-time.After(5 * time.Second):
			waited <- false
		}
		_, _ = io.WriteString(w, two)
	}))
	resp := r.get(t, r.routed())
	br := bufio.NewReader(resp.Body)
	var events []string
	for len(events) < 2 {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("after %v: %v", events, err)
		}
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "data: "); ok {
			events = append(events, v)
			if v == "1" {
				close(got1)
			}
		}
	}
	if !slices.Equal(events, []string{"1", "2"}) || !<-waited {
		t.Errorf("events %v, the first did not reach the client before the second was written",
			events)
	}
}

// testPair is a certificate for the relay's name and its key, as PEM
func testPair(t *testing.T, serial int64) ([]byte, []byte, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "h1.hosts.bugnet.sh"},
		DNSNames:              []string{"h1.hosts.bugnet.sh"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}), leaf
}

// writePair writes the one gate file as the core does, the chain then the key
func writePair(t *testing.T, dir string, chain, key []byte) {
	t.Helper()
	tmp := filepath.Join(dir, ".gate-test")
	if err := os.WriteFile(tmp, append(slices.Clone(chain), key...), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, hostcfg.GateCertFile)); err != nil {
		t.Fatal(err)
	}
}

// clock is a time a test moves by hand
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func serial(t *testing.T, get func(*tls.ClientHelloInfo) (*tls.Certificate, error)) int64 {
	t.Helper()
	c, err := get(&tls.ClientHelloInfo{ServerName: "h1.hosts.bugnet.sh"})
	if err != nil {
		return -1
	}
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	return leaf.SerialNumber.Int64()
}

func TestCertSourceRereadsEveryTenSeconds(t *testing.T) {
	dir := t.TempDir()
	clk := &clock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	get := certSource(dir, clk.Now)
	if got := serial(t, get); got != -1 {
		t.Fatalf("with no pair the relay served serial %d", got)
	}
	a, ak, _ := testPair(t, 1)
	writePair(t, dir, a, ak)
	clk.add(9 * time.Second)
	if got := serial(t, get); got != -1 {
		t.Errorf("the pair was read again %v after the last read", 9*time.Second)
	}
	clk.add(time.Second)
	if got := serial(t, get); got != 1 {
		t.Fatalf("10 s on the relay served %d, want the first pair", got)
	}
	b, bk, _ := testPair(t, 2)
	writePair(t, dir, b, bk)
	clk.add(5 * time.Second)
	if got := serial(t, get); got != 1 {
		t.Errorf("5 s after the last read the relay served %d, want the pair it read", got)
	}
	clk.add(5 * time.Second)
	if got := serial(t, get); got != 2 {
		t.Errorf("10 s after the last read the relay served %d, want the new pair", got)
	}
}

func TestCertSourceKeepsTheLastGoodPair(t *testing.T) {
	var lines []string
	logTo(t, func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	dir := t.TempDir()
	clk := &clock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	a, ak, _ := testPair(t, 1)
	writePair(t, dir, a, ak)
	get := certSource(dir, clk.Now)
	if got := serial(t, get); got != 1 {
		t.Fatalf("served %d", got)
	}
	b, _, _ := testPair(t, 2)
	_, ck, _ := testPair(t, 3)
	for name, body := range map[string][]byte{
		"garbage":           []byte("not a pair"),
		"mismatched key":    append(slices.Clone(b), ck...),
		"a chain alone":     b,
		"over the size cap": append(slices.Clone(a), make([]byte, maxCertFile)...),
	} {
		writePair(t, dir, body, nil)
		clk.add(10 * time.Second)
		if got := serial(t, get); got != 1 {
			t.Errorf("after %s the relay served %d, want the last good pair", name, got)
		}
	}
	if err := os.Remove(filepath.Join(dir, hostcfg.GateCertFile)); err != nil {
		t.Fatal(err)
	}
	clk.add(10 * time.Second)
	if got := serial(t, get); got != 1 {
		t.Errorf("with the file gone the relay served %d, want the last good pair", got)
	}
	// one line per bad content, read again or not, and never a byte of the pair
	clk.add(10 * time.Second)
	serial(t, get)
	if len(lines) != 4 {
		t.Errorf("the relay logged %d lines for 4 bad pairs: %q", len(lines), lines)
	}
	for _, l := range lines {
		if strings.Contains(l, "BEGIN") || strings.Contains(l, "MII") {
			t.Errorf("a log line holds PEM: %q", l)
		}
	}
}

func TestServerHasNoWriteTimeout(t *testing.T) {
	srv := Server(http.NotFoundHandler(), CertSource(t.TempDir()))
	if srv.WriteTimeout != 0 || srv.ReadTimeout != 0 {
		t.Errorf("the server cuts a stream at write %v, read %v", srv.WriteTimeout,
			srv.ReadTimeout)
	}
	if srv.ReadHeaderTimeout == 0 || srv.TLSConfig == nil ||
		srv.TLSConfig.MinVersion != tls.VersionTLS13 {
		t.Errorf("header wait %v, TLS %+v", srv.ReadHeaderTimeout, srv.TLSConfig)
	}
}

// streamFor is how long TestNoWriteTimeout's body streams
const streamFor = 2 * time.Minute

func TestNoWriteTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("streams for two minutes")
	}
	t.Parallel()
	const every = 10 * time.Second
	r := newRig(t, http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		end := time.Now().Add(streamFor)
		for n := 0; ; n++ {
			if _, err := fmt.Fprintf(w, "chunk %d\n", n); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			if time.Now().After(end) {
				return
			}
			select {
			case <-time.After(every):
			case <-q.Context().Done():
				return
			}
		}
	}))
	addr, client := tlsRelay(t, newHandler(r.rc, r.dial, newBudget(heldBudget, vmBudget)))
	q, _ := http.NewRequest(http.MethodGet, "https://"+addr+"/stream", nil)
	q.Header = r.routed()
	start := time.Now()
	resp, err := client.Do(q)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	took := time.Since(start)
	lines := strings.Count(string(b), "\n")
	if err != nil || took < streamFor || lines < int(streamFor/every) {
		t.Errorf("the stream ended after %v with %d chunks: %v", took, lines, err)
	}
}

// tlsRelay serves h through Server on a loopback port, and a client set as the edge's transport
func tlsRelay(t *testing.T, h http.Handler) (string, *http.Client) {
	t.Helper()
	dir := t.TempDir()
	chain, key, leaf := testPair(t, 7)
	writePair(t, dir, chain, key)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := Server(h, CertSource(dir))
	go func() { _ = Serve(srv, ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	// the edge's preview transport takes HTTP/2 wherever the relay offers it
	tr := &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: pool, ServerName: "h1.hosts.bugnet.sh"},
		ForceAttemptHTTP2:   true,
		DisableCompression:  true,
		MaxIdleConnsPerHost: 64,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return ln.Addr().String(), &http.Client{Transport: tr}
}

// endless is an upload that never ends, counting what the client has read of it
type endless struct{ n atomic.Int64 }

func (e *endless) Read(p []byte) (int, error) {
	clear(p)
	e.n.Add(int64(len(p)))
	return len(p), nil
}

// stalled waits until n holds still for half a second
func stalled(t *testing.T, n *atomic.Int64) {
	t.Helper()
	last, since := int64(-1), time.Now()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); {
		if v := n.Load(); v != last {
			last, since = v, time.Now()
		} else if v > 0 && time.Since(since) >= 500*time.Millisecond {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the upload never stalled, %d bytes read", n.Load())
}

func TestOneStalledUploadHoldsNoOtherVM(t *testing.T) {
	gB := netip.MustParseAddr("10.12.0.9")
	tokA, hashA := mint(t)
	tokB, hashB := mint(t)
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{
		vmA: {ID: vmA, Slot: 3, Addr: gA, Port: GatePort, TokenHash: hashA},
		vmB: {ID: vmB, Slot: 4, Addr: gB, Port: GatePort, TokenHash: hashB},
	}}
	gateB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		_, _ = io.Copy(io.Discard, q.Body)
		w.Header().Set("Bugnet-Gate-Response", "1")
	}))
	t.Cleanup(gateB.Close)
	// a's gate takes the connection and reads nothing, as an app that takes no upload
	var mu sync.Mutex
	var held []net.Conn
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	dial := func(ctx context.Context, a netip.Addr) (net.Conn, error) {
		if a == gA {
			relaySide, gateSide := net.Pipe()
			mu.Lock()
			held = append(held, gateSide)
			mu.Unlock()
			return relaySide, nil
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", gateB.Listener.Addr().String())
	}
	addr, client := tlsRelay(t, newHandler(rc, dial, newBudget(heldBudget, vmBudget)))
	post := func(ctx context.Context, id, tok string, body io.Reader) (*http.Response, error) {
		q, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/up", body)
		if err != nil {
			return nil, err
		}
		q.Header.Set(HeaderVM, id)
		q.Header.Set(HeaderToken, tok)
		return client.Do(q)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := post(ctx, vmB, tokB, strings.NewReader("ten bytes!"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Proto != "HTTP/1.1" {
		t.Errorf("b's POST gave %d over %s, want 200 over HTTP/1.1 alone", resp.StatusCode,
			resp.Proto)
	}
	actx, acancel := context.WithCancel(context.Background())
	t.Cleanup(acancel)
	up := &endless{}
	go func() {
		if r, err := post(actx, vmA, tokA, up); err == nil {
			_ = r.Body.Close()
		}
	}()
	stalled(t, &up.n)
	start := time.Now()
	resp, err = post(ctx, vmB, tokB, strings.NewReader("ten bytes!"))
	if err != nil {
		t.Fatalf("b's POST while a's upload of %d bytes stalls failed after %v: %v",
			up.n.Load(), time.Since(start), err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("b's POST while a's upload stalls gave %d", resp.StatusCode)
	}
}

func TestRelayTakesTheEdgesHeaderSize(t *testing.T) {
	r := newRig(t, okGate)
	addr, client := tlsRelay(t, newHandler(r.rc, r.dial, newBudget(heldBudget, vmBudget)))
	// the edge takes a request header of 1 MiB, a full cookie jar among them
	cookie := "jar=" + strings.Repeat("c", 900<<10)
	for _, conn := range []string{"a new connection", "a warm connection"} {
		q, _ := http.NewRequest(http.MethodGet, "https://"+addr+"/", nil)
		q.Header = r.routed()
		q.Header.Set("Cookie", cookie)
		resp, err := client.Do(q)
		if err != nil {
			t.Fatalf("on %s: %v", conn, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || r.seenHeader().Get("Cookie") != cookie {
			t.Errorf("on %s 900 KiB of cookies gave %d and reached the gate as %d bytes", conn,
				resp.StatusCode, len(r.seenHeader().Get("Cookie")))
		}
	}
}

func TestLineLimit(t *testing.T) {
	var lines []string
	logTo(t, func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	clk := &clock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	l := newLineLimit(clk.Now, "requests")
	var flushes []func()
	l.after = func(d time.Duration, f func()) {
		if d != lineWindow {
			t.Errorf("the count waits %v, want the window's %v", d, lineWindow)
		}
		flushes = append(flushes, f)
	}
	for i := range 3 * lineBurst {
		l.logf("line %d", i)
	}
	clk.add(lineWindow - time.Second)
	l.logf("late")
	if len(lines) != lineBurst || lines[0] != "line 0" {
		t.Fatalf("a window passed %d lines, want the first %d: %q", len(lines), lineBurst, lines)
	}
	clk.add(time.Second)
	l.logf("next")
	want := []string{"relay: 21 lines about requests were dropped", "next"}
	if got := lines[lineBurst:]; !slices.Equal(got, want) {
		t.Errorf("the next window wrote %q, want %q", got, want)
	}
	if len(flushes) != 1 {
		t.Fatalf("a window with drops set %d flushes, want 1", len(flushes))
	}
	// the first window's count is written, so its flush finds nothing more
	flushes[0]()
	if len(lines) != lineBurst+2 {
		t.Errorf("a late flush wrote %q", lines[lineBurst+2:])
	}
	// a flood that ends with its window is counted when the window closes, with no later line
	for i := range 2 * lineBurst {
		l.logf("flood %d", i)
	}
	if len(flushes) != 2 {
		t.Fatalf("the second window with drops set %d flushes in all, want 2", len(flushes))
	}
	clk.add(lineWindow)
	flushes[1]()
	want = []string{"relay: 11 lines about requests were dropped"}
	if got := lines[2*lineBurst+1:]; !slices.Equal(got, want) {
		t.Errorf("the closed window wrote %q, want %q", got, want)
	}
	clk.add(time.Second)
	l.logf("after")
	if got := lines[2*lineBurst+2:]; !slices.Equal(got, []string{"after"}) {
		t.Errorf("the line after a flush came as %q", got)
	}
}

func TestRelayBoundsItsLines(t *testing.T) {
	var mu sync.Mutex
	n := 0
	logTo(t, func(string, ...any) {
		mu.Lock()
		defer mu.Unlock()
		n++
	})
	r := newRig(t, okGate)
	r.gate.Close()
	for range 3 * lineBurst {
		if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("a gate that is down gave %d", resp.StatusCode)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if n != lineBurst {
		t.Errorf("%d failed requests wrote %d lines, want %d", 3*lineBurst, n, lineBurst)
	}
}

func TestLimitTimersWriteWhereTheyWereArmed(t *testing.T) {
	t.Cleanup(func() { setLog(quiet) })
	collect := func() (func(string, ...any), func() []string) {
		var mu sync.Mutex
		var lines []string
		return func(format string, args ...any) {
				mu.Lock()
				defer mu.Unlock()
				lines = append(lines, fmt.Sprintf(format, args...))
			}, func() []string {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(lines)
			}
	}
	first, firstLines := collect()
	setLog(first)
	clk := &clock{now: time.Unix(1000, 0)}
	var fires []func()
	l := newCloseLines()
	l.now = clk.Now
	l.after = func(_ time.Duration, f func()) { fires = append(fires, f) }
	for i := range lineBurst + 3 {
		l.logf("line %d", i)
	}
	b := newBudget(12, 12)
	b.now = clk.Now
	b.after = func(_ time.Duration, f func()) { fires = append(fires, f) }
	// b's charge ends a's request twice within the minute, which arms the budget's timer
	for range 2 {
		a := charged(t, b, vmA, 12)
		v := charged(t, b, vmB, 6)
		a.end()
		v.end()
	}
	// the writer changes before the timers fire, as a later test's would
	second, secondLines := collect()
	setLog(second)
	clk.add(time.Minute)
	if len(fires) != 2 {
		t.Fatalf("the limits set %d timers, want 2", len(fires))
	}
	for _, f := range fires {
		f()
	}
	if got := secondLines(); len(got) != 0 {
		t.Errorf("timers armed under the first writer wrote %q to the second", got)
	}
	got := firstLines()
	want := []string{"relay: 3 lines about gate sockets were dropped",
		"relay: ended 1 requests of " + vmA + " to make room for sandboxes under their fair share"}
	if len(got) != lineBurst+3 || !slices.Equal(got[lineBurst+1:], want) {
		t.Errorf("the first writer got %q, want %d lines ending %q", got, lineBurst+3, want)
	}
	// lines written while the writer changes are no race
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range 200 {
				logf("line %d", i)
			}
		})
	}
	for range 200 {
		setLog(quiet)
	}
	wg.Wait()
}

func TestBudget(t *testing.T) {
	b := newBudget(10, 6)
	ta, tb := &target{id: vmA, held: b}, &target{id: vmB, held: b}
	for _, step := range []struct {
		t    *target
		n    int64
		want error
	}{
		// b past its fair share of 5 with the charge ends none of a's, though a holds past its own
		{ta, 4, nil}, {ta, 3, errVMFull}, {ta, 2, nil}, {tb, 4, nil}, {tb, 2, errRelayFull},
	} {
		if err := b.take(step.t, step.n); err != step.want {
			t.Fatalf("taking %d for %s gave %v, want %v", step.n, step.t.id, err, step.want)
		}
	}
	b.give(ta, 6)
	b.give(tb, 4)
	if b.used != 0 || len(b.byVM) != 0 || ta.charged != 0 || tb.charged != 0 {
		t.Errorf("after every give the budget holds %d bytes for %v", b.used, b.byVM)
	}
}

// heldGate holds each request until release closes, counting the requests of each VM
type heldGate struct {
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	hits    map[string]int
}

// open lets every held request and every later one through
func (g *heldGate) open() {
	g.once.Do(func() { close(g.release) })
}

func newHeldGate() *heldGate {
	return &heldGate{release: make(chan struct{}), hits: map[string]int{}}
}

func (g *heldGate) ServeHTTP(w http.ResponseWriter, q *http.Request) {
	g.mu.Lock()
	g.hits[q.Header.Get(HeaderVM)]++
	g.mu.Unlock()
	<-g.release
	w.Header().Set("Bugnet-Gate-Response", "1")
}

func (g *heldGate) count(id string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hits[id]
}

// waitFor polls ok for up to 10 s
func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("waited 10 s for %s", what)
		}
	}
}

// twoVMs is a route book with vmA in slot 3 and vmB in slot 4, and their tokens
func twoVMs(t *testing.T) (*fakeRoutes, string, string) {
	t.Helper()
	tokA, hashA := mint(t)
	tokB, hashB := mint(t)
	return &fakeRoutes{b: &book{}, routes: map[string]routes.Route{
		vmA: {ID: vmA, Slot: 3, Addr: gA, Port: GatePort, TokenHash: hashA},
		vmB: {ID: vmB, Slot: 4, Addr: netip.MustParseAddr("10.12.0.9"), Port: GatePort,
			TokenHash: hashB},
	}}, tokA, tokB
}

// toGate dials every slot's gate at one test server
func toGate(gate *httptest.Server) Dialer {
	return func(ctx context.Context, _ netip.Addr) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", gate.Listener.Addr().String())
	}
}

func TestRelayRefusesPastItsShare(t *testing.T) {
	rc, tokA, tokB := twoVMs(t)
	g := newHeldGate()
	gate := httptest.NewServer(g)
	t.Cleanup(gate.Close)
	t.Cleanup(g.open)
	// each request carries a 100 KiB cookie, so a VM's share holds three and the relay five
	cookie := "jar=" + strings.Repeat("c", 100<<10)
	one := int64(requestCost + downloadCost + len(cookie) + 8*fieldCost)
	held := newBudget(5*one+one/2, 3*one+one/2)
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	send := func(ctx context.Context, id, tok string) (*http.Response, string) {
		q, _ := http.NewRequestWithContext(ctx, http.MethodGet, front.URL+"/x", nil)
		q.Header.Set(HeaderVM, id)
		q.Header.Set(HeaderToken, tok)
		q.Header.Set("Cookie", cookie)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Error(err)
			return nil, ""
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(b)
	}
	codes := make(chan int, 8)
	hold := func(id, tok string, n int) {
		for range n {
			go func() {
				if resp, _ := send(context.Background(), id, tok); resp != nil {
					codes <- resp.StatusCode
				}
			}()
		}
		waitFor(t, fmt.Sprintf("%d of %s's requests at the gate", n, id),
			func() bool { return g.count(id) == n })
	}
	refused := func(id, tok string, want error) {
		t.Helper()
		lookups := rc.b.count("lookup " + id)
		// a request the budget let through would wait at the gate, so it waits 5 s at most
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, body := send(ctx, id, tok)
		if resp == nil {
			return
		}
		if resp.StatusCode != http.StatusServiceUnavailable || body != want.Error()+"\n" ||
			resp.Header.Get("Bugnet-Gate-Response") != "" {
			t.Errorf("%s's request past the budget gave %d %q %v, want 503 %q", id,
				resp.StatusCode, body, resp.Header, want)
		}
		if n := rc.b.count("lookup " + id); n != lookups {
			t.Errorf("a refused request still asked the core %d times", n-lookups)
		}
	}
	hold(vmA, tokA, 3)
	refused(vmA, tokA, errVMFull)
	hold(vmB, tokB, 2)
	refused(vmB, tokB, errRelayFull)
	if g.count(vmA) != 3 || g.count(vmB) != 2 {
		t.Errorf("the gate saw %v, want three of a's and two of b's", g.hits)
	}
	g.open()
	for range 5 {
		if code := <-codes; code != http.StatusOK {
			t.Errorf("a held request ended with %d", code)
		}
	}
	waitFor(t, "the budget to empty", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return held.used == 0 && len(held.byVM) == 0
	})
	if resp, _ := send(context.Background(), vmA, tokA); resp == nil ||
		resp.StatusCode != http.StatusOK {
		t.Error("a request once the held ones ended was refused")
	}
}

func TestGateAnswerJoinsTheCharge(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path == "/big" {
			w.Header().Set("Set-Cookie", "jar="+strings.Repeat("h", 200<<10))
		}
		w.Header().Set("Bugnet-Gate-Response", "1")
		_, _ = io.WriteString(w, "from the gate")
	}))
	t.Cleanup(gate.Close)
	// the share takes a request and a small answer, not an answer of 200 KiB
	held := newBudget(1<<30, requestCost+downloadCost+64<<10)
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	for path, want := range map[string]int{"/small": 200, "/big": 503} {
		q, _ := http.NewRequest(http.MethodGet, front.URL+path, nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		marked := resp.Header.Get("Bugnet-Gate-Response") != ""
		if resp.StatusCode != want || marked != (want == 200) {
			t.Errorf("%s gave %d with the gate's mark %v, want %d", path, resp.StatusCode,
				marked, want)
		}
	}
	waitFor(t, "the budget to empty", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return held.used == 0
	})
}

// scriptGate is the gate behind every slot, it reads a request's header and then writes its parts
type scriptGate struct {
	parts []string
	// release, when set, holds the answer until it closes
	release chan struct{}
	heads   atomic.Int64
	mu      sync.Mutex
	conns   []net.Conn
}

func newScriptGate(t *testing.T, parts ...string) *scriptGate {
	g := &scriptGate{parts: parts}
	t.Cleanup(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		for _, c := range g.conns {
			_ = c.Close()
		}
	})
	return g
}

func (g *scriptGate) dial(context.Context, netip.Addr) (net.Conn, error) {
	relaySide, gateSide := net.Pipe()
	g.mu.Lock()
	g.conns = append(g.conns, gateSide)
	g.mu.Unlock()
	go func() {
		br := bufio.NewReader(gateSide)
		for {
			l, err := br.ReadSlice('\n')
			if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
				return
			}
			if string(l) == "\r\n" {
				break
			}
		}
		g.heads.Add(1)
		go func() { _, _ = io.Copy(io.Discard, br) }()
		if g.release != nil {
			<-g.release
		}
		for _, p := range g.parts {
			if _, err := io.WriteString(gateSide, p); err != nil {
				return
			}
		}
	}()
	return relaySide, nil
}

// usedNow is what a budget holds now
func (b *budget) usedNow() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// emptyNow says a budget holds no charge and no answer's idle slot
func (b *budget) emptyNow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used == 0 && b.promised == 0
}

// shortLines is n header lines of 65 bytes each, every one a field of its own
func shortLines(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "X-%059d: \r\n", i)
	}
	return b.String()
}

func TestHeaderScanEndsWhereGoDoes(t *testing.T) {
	for _, s := range scanSeeds {
		checkScan(t, []byte(s))
	}
	// the body after the last answer's blank line is not header, and the 1xx before it is
	final := "HTTP/1.1 200 OK\r\nX: a\r\n\r\n"
	head := "HTTP/1.1 103 Early Hints\r\nLink: </a>, </b>\r\n\r\n" + final
	var s headerScan
	n, lines, commas := s.feed([]byte(head + "body\n\n,,\n"))
	if !s.done || n != len(head) || lines != 6 || commas != 1 || s.last != len(final) {
		t.Errorf("the scan took %d bytes, %d lines and %d commas, the last answer %d bytes "+
			"(done %v), want %d, 6, 1 and %d", n, lines, commas, s.last, s.done, len(head),
			len(final))
	}
}

func TestGateAnswerLinesJoinTheCharge(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// answers of many lines or commas, which a charge by the bytes alone lets through the share
	for name, answer := range map[string]string{
		"lines": "HTTP/1.1 200 OK\r\n" + shortLines(1000) + "Content-Length: 0\r\n\r\n",
		"informational answers": strings.Repeat("HTTP/1.1 103 Early Hints\r\n"+shortLines(300)+
			"\r\n", 3) + "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Length: 0\r\n\r\n",
		"commas": "HTTP/1.1 200 OK\r\nX: " + strings.Repeat(",", 1000) +
			"\r\nContent-Length: 0\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			g := newScriptGate(t, answer)
			held := newBudget(1<<30, requestCost+downloadCost+256<<10)
			front := httptest.NewServer(newHandler(rc, g.dial, held))
			t.Cleanup(front.Close)
			q, _ := http.NewRequest(http.MethodGet, front.URL+"/x", nil)
			q.Header.Set(HeaderVM, vmA)
			q.Header.Set(HeaderToken, tokA)
			resp, err := front.Client().Do(q)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusServiceUnavailable ||
				string(body) != errVMFull.Error()+"\n" ||
				resp.Header.Get("Bugnet-Gate-Response") != "" {
				t.Errorf("an answer past the share gave %d %q with the gate's mark %q, want 503 %q",
					resp.StatusCode, body, resp.Header.Get("Bugnet-Gate-Response"), errVMFull)
			}
			waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
		})
	}
}

func TestGateAnswerKeepsItsBytesAndLinesOnceParsed(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// three commas and two trailer keys, so the keys and their joined value stay and commas go
	head := "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nSet-Cookie: jar=" +
		strings.Repeat("h", 20<<10) + "\r\nContent-Type: text/event-stream\r\n" +
		"Cache-Control: no-cache, no-store, must-revalidate\r\n" +
		"Trailer: Grpc-Status, Grpc-Message\r\nTransfer-Encoding: chunked\r\n\r\n"
	// a 103's bytes go once it is forwarded, and its lines stay for the map they grew
	hints := "HTTP/1.1 103 Early Hints\r\nLink: </" + strings.Repeat("l", 200<<10) + ">\r\n" +
		shortLines(10) + "\r\n"
	for name, before := range map[string]string{"final alone": "", "after a 103": hints} {
		t.Run(name, func(t *testing.T) {
			g := newScriptGate(t, before+head, "5\r\nhello\r\n")
			g.release = make(chan struct{})
			held := newBudget(1<<30, 1<<30)
			front := httptest.NewServer(newHandler(rc, g.dial, held))
			t.Cleanup(front.Close)
			q, _ := http.NewRequest(http.MethodGet, front.URL+"/x", nil)
			q.Header.Set(HeaderVM, vmA)
			q.Header.Set(HeaderToken, tokA)
			answered := make(chan *http.Response, 1)
			go func() {
				resp, err := front.Client().Do(q)
				if err != nil {
					t.Error(err)
					close(answered)
					return
				}
				answered <- resp
			}()
			waitFor(t, "the request at the gate", func() bool { return g.heads.Load() == 1 })
			charged := held.usedNow()
			close(g.release)
			resp, ok := <-answered
			if !ok {
				return
			}
			defer func() { _ = resp.Body.Close() }()
			first := make([]byte, 5)
			if _, err := io.ReadFull(resp.Body, first); err != nil || string(first) != "hello" {
				t.Fatalf("the stream gave %q, %v", first, err)
			}
			// the final header's bytes, a field cost a line and a key, and the joined keys stay
			want := int64(len(head) + (strings.Count(before+head, "\n")+2)*fieldCost +
				len("Grpc-Status, Grpc-Message"))
			if got := held.usedNow() - charged; got != want {
				t.Errorf("the streaming answer holds %d bytes of the budget, want %d", got, want)
			}
			_ = resp.Body.Close()
			waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
		})
	}
}

func TestBodyReadWithTheHeaderHoldsNothing(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// the gate writes the header and 4,001 body newlines at once, so one read takes both
	head := "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Type: text/plain\r\n" +
		"Content-Length: 1000000\r\n\r\n"
	body := strings.Repeat("\n", 4001)
	g := newScriptGate(t, head+body)
	g.release = make(chan struct{})
	held := newBudget(1<<30, 1<<30)
	front := httptest.NewServer(newHandler(rc, g.dial, held))
	t.Cleanup(front.Close)
	q, _ := http.NewRequest(http.MethodGet, front.URL+"/x", nil)
	q.Header.Set(HeaderVM, vmA)
	q.Header.Set(HeaderToken, tokA)
	answered := make(chan *http.Response, 1)
	go func() {
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Error(err)
			close(answered)
			return
		}
		answered <- resp
	}()
	waitFor(t, "the request at the gate", func() bool { return g.heads.Load() == 1 })
	before := held.usedNow()
	close(g.release)
	resp, ok := <-answered
	if !ok {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.ReadFull(resp.Body, make([]byte, len(body))); err != nil {
		t.Fatal(err)
	}
	headCharge := int64(len(head) + strings.Count(head, "\n")*fieldCost)
	if got := held.usedNow() - before; got > headCharge+1<<10 {
		t.Errorf("the answer holds %d bytes of the budget, want its header's %d", got,
			headCharge)
	}
	_ = resp.Body.Close()
	waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
}

func TestGateAnswerTrailerKeys(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	release := make(chan struct{})
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		grpc := q.URL.Path == "/grpc"
		keys := []string{"Grpc-Status", "Grpc-Message"}
		if n, err := strconv.Atoi(q.FormValue("keys")); err == nil {
			keys = strings.Split(trailerKeys(n), ", ")
		}
		if n, err := strconv.Atoi(q.FormValue("bytes")); err == nil {
			keys = twoKeys(n)
		}
		if q.FormValue("hints") != "" {
			w.Header().Set("Link", "</a>")
			w.WriteHeader(http.StatusEarlyHints)
		}
		w.Header().Set("Bugnet-Gate-Response", "1")
		w.Header().Set("Trailer", strings.Join(keys, ", "))
		_, _ = io.WriteString(w, "hello")
		w.(http.Flusher).Flush()
		if grpc {
			<-release
		}
		for _, k := range keys {
			w.Header().Set(k, "v-"+k)
		}
	}))
	t.Cleanup(gate.Close)
	held := newBudget(1<<30, 1<<30)
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	var hints atomic.Int64
	trace := &httptrace.ClientTrace{Got1xxResponse: func(int, textproto.MIMEHeader) error {
		hints.Add(1)
		return nil
	}}
	get := func(path string) *http.Response {
		t.Helper()
		q, _ := http.NewRequestWithContext(httptrace.WithClientTrace(context.Background(), trace),
			http.MethodGet, front.URL+path, nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	// a gRPC answer's two keys stream through and its trailers reach the client
	resp := get("/grpc")
	first := make([]byte, 5)
	if _, err := io.ReadFull(resp.Body, first); err != nil || string(first) != "hello" ||
		resp.StatusCode != http.StatusOK || resp.Header.Get("Bugnet-Gate-Response") != "1" {
		t.Fatalf("the gRPC answer gave %d %v and %q, %v", resp.StatusCode, resp.Header, first, err)
	}
	close(release)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.Trailer.Get("Grpc-Status") != "v-Grpc-Status" ||
		resp.Trailer.Get("Grpc-Message") != "v-Grpc-Message" {
		t.Errorf("the gRPC answer's trailers reached the client as %v", resp.Trailer)
	}
	// 16 keys of 1 KiB pass, and more keys or bytes are a bad answer that never reaches the client
	for _, c := range []struct {
		path       string
		keys, want int
	}{
		{"/x?keys=16", 16, http.StatusOK},
		{"/x?keys=17", 17, http.StatusBadGateway},
		{"/x?bytes=" + strconv.Itoa(maxTrailerKeyBytes), 2, http.StatusOK},
		{"/x?bytes=" + strconv.Itoa(maxTrailerKeyBytes+1), 2, http.StatusBadGateway},
		{"/x?hints=1&keys=3", 3, http.StatusOK},
		{"/x?hints=1&keys=17", 17, http.StatusBadGateway},
		{"/x?hints=1&bytes=" + strconv.Itoa(maxTrailerKeyBytes+1), 2, http.StatusBadGateway},
	} {
		before := hints.Load()
		resp := get(c.path)
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if hinted := hints.Load() > before; hinted != strings.Contains(c.path, "hints") {
			t.Errorf("%s reached the client with a 103 %v", c.path, hinted)
		}
		marked := resp.Header.Get("Bugnet-Gate-Response") != ""
		if resp.StatusCode != c.want || marked != (c.want == http.StatusOK) ||
			c.want == http.StatusOK && len(resp.Trailer) != c.keys ||
			c.want != http.StatusOK && string(body) != errTrailers.Error()+"\n" {
			t.Errorf("%s gave %d %q with the gate's mark %v and %d trailers, want %d", c.path,
				resp.StatusCode, body, marked, len(resp.Trailer), c.want)
		}
	}
	waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
}

func TestParsedChargesTheKeysItKeeps(t *testing.T) {
	// a short header whose 16 keys cost more than its bytes and lines took while it was read
	var b strings.Builder
	b.WriteString("HTTP/1.1 200 OK\r\n")
	size := 0
	for i := range maxTrailerKeys {
		fmt.Fprintf(&b, "Trailer: K%d\r\n", i)
		size += len("K" + strconv.Itoa(i))
	}
	b.WriteString("Transfer-Encoding: chunked\r\n\r\n")
	head := []byte(b.String())
	lines := int64(bytes.Count(head, []byte{'\n'}))
	took := answerParse*int64(len(head)) + fieldCost*lines
	// the proxy's Trailer value joins the keys with a comma and a space
	keep := int64(len(head)) + fieldCost*(lines+maxTrailerKeys) + int64(size+2*(maxTrailerKeys-1))
	roomy := newBudget(1<<30, 1<<30)
	tg := &target{id: vmA, held: roomy}
	if err := tg.read(head); err != nil {
		t.Fatal(err)
	}
	if err := tg.parsed(maxTrailerKeys, size); err != nil || roomy.usedNow() != keep {
		t.Errorf("the parsed answer holds %d bytes (%v), want %d", roomy.usedNow(), err, keep)
	}
	// a share with room for the read but not the keys refuses the answer, and it stays refused
	tight := newBudget(1<<30, took+(keep-took)/2)
	tt := &target{id: vmA, held: tight}
	if err := tt.read(head); err != nil {
		t.Fatal(err)
	}
	if err := tt.parsed(maxTrailerKeys, size); !errors.Is(err, errVMFull) ||
		!errors.Is(tt.readFailed(), errVMFull) || tight.usedNow() != took {
		t.Errorf("past the share the keys gave %v, later reads %v, and the answer holds %d, "+
			"want %v for both and %d", err, tt.readFailed(), tight.usedNow(), errVMFull, took)
	}
	tg.end()
	tt.end()
	if roomy.usedNow() != 0 || tight.usedNow() != 0 {
		t.Error("the budgets hold bytes after both requests ended")
	}
}

func TestRefusedAnswerLetsGoOfItsMaps(t *testing.T) {
	rc, _, _ := twoVMs(t)
	h := newHandler(rc, nil, newBudget(1<<30, 1<<30)).(*handler)
	q := httptest.NewRequest(http.MethodGet, "/", nil)
	q = q.WithContext(context.WithValue(q.Context(), targetKey{}, &target{id: vmA, held: h.held}))
	keys := http.Header{}
	for _, k := range strings.Split(trailerKeys(maxTrailerKeys+1), ", ") {
		keys[k] = nil
	}
	alone := q.WithContext(context.Background())
	// the transport keeps a refused answer while it drains, which must not keep its maps
	for name, res := range map[string]*http.Response{
		"status 42": {StatusCode: 42, Header: http.Header{"X": {"y"}}, Request: q},
		"17 keys":   {StatusCode: 200, Header: http.Header{"X": {"y"}}, Trailer: keys, Request: q},
		"no target": {StatusCode: 200, Header: http.Header{"X": {"y"}}, Request: alone},
	} {
		if err := h.proxy.ModifyResponse(res); err == nil || res.Header != nil ||
			res.Trailer != nil {
			t.Errorf("%s: the refused answer (%v) kept %d fields and %d trailer keys", name, err,
				len(res.Header), len(res.Trailer))
		}
	}
}

func TestRelayClosesTheGateAsTheRequestEnds(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// the gate's answer is refused for its keys, and then the gate holds its stream open
	answer := "HTTP/1.1 200 OK\r\nTrailer: " + trailerKeys(maxTrailerKeys+1) + "\r\n" +
		"Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
	gates := make(chan net.Conn, 1)
	dial := func(context.Context, netip.Addr) (net.Conn, error) {
		relaySide, gateSide := net.Pipe()
		t.Cleanup(func() { _ = gateSide.Close() })
		go func() {
			br := bufio.NewReader(gateSide)
			for {
				l, err := br.ReadString('\n')
				if err != nil {
					return
				}
				if l == "\r\n" {
					break
				}
			}
			gates <- gateSide
			_, _ = io.WriteString(gateSide, answer)
		}()
		return relaySide, nil
	}
	held := newBudget(1<<30, 1<<30)
	h := newHandler(rc, dial, held)
	returned := make(chan struct{}, 1)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		defer func() { returned <- struct{}{} }()
		h.ServeHTTP(w, q)
	}))
	t.Cleanup(front.Close)
	q, _ := http.NewRequest(http.MethodGet, front.URL+"/x", nil)
	q.Header.Set(HeaderVM, vmA)
	q.Header.Set(HeaderToken, tokA)
	resp, err := front.Client().Do(q)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("the answer of 17 keys gave %d, want 502", resp.StatusCode)
	}
	<-returned
	gateSide := <-gates
	// without the close the transport would drain the gate for 50 ms past the request's end
	_ = gateSide.SetReadDeadline(time.Now())
	if _, err := gateSide.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("once the request ended its gate connection read %v, want it closed", err)
	}
	if n := held.usedNow(); n != 0 {
		t.Errorf("the budget holds %d bytes after the request ended", n)
	}
}

func TestRefusalNeverWaitsForTheBody(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// the gate answers before it reads the body, with an answer the relay refuses
	g := newScriptGate(t, "HTTP/1.1 200 OK\r\nTrailer: "+trailerKeys(17)+"\r\n"+
		"Transfer-Encoding: chunked\r\n\r\n")
	open := httptest.NewServer(newHandler(rc, g.dial, newBudget(1<<30, 1<<30)))
	t.Cleanup(open.Close)
	full := httptest.NewServer(newHandler(rc, g.dial, newBudget(1<<30, 0)))
	t.Cleanup(full.Close)
	chunked := "Transfer-Encoding: chunked\r\n"
	for _, c := range []struct {
		name, method, tok, extra string
		front                    *httptest.Server
		want                     int
	}{
		{"trailer keys", "POST", tokA, chunked + "Trailer: " + trailerKeys(17) + "\r\n", open,
			http.StatusRequestHeaderFieldsTooLarge},
		{"full share", "POST", tokA, chunked, full, http.StatusServiceUnavailable},
		{"bad token", "POST", "x", chunked, open, http.StatusForbidden},
		{"refused answer", "POST", tokA, chunked, open, http.StatusBadGateway},
		{"no body", "GET", "x", "", open, http.StatusForbidden},
	} {
		t.Run(c.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", c.front.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			// the body is announced and never sent, as a visitor who withholds it
			_, _ = io.WriteString(conn, c.method+" /x HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
				"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+c.tok+"\r\n"+c.extra+"\r\n")
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("the refusal never came while the body was withheld: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != c.want || resp.Close != (c.method == "POST") {
				t.Errorf("the refusal gave %d with the connection closing %v, want %d and %v",
					resp.StatusCode, resp.Close, c.want, c.method == "POST")
			}
		})
	}
}

func TestRequestLetsGoOfItsHeaderAsItEnds(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	// the gate answers at once and closes, so the upload is cut short and Go waits 500 ms
	g := newScriptGate(t, "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Length: 2\r\n"+
		"Connection: close\r\n\r\nok")
	held := newBudget(1<<30, 1<<30)
	h := newHandler(rc, g.dial, held)
	lines := make(chan weak.Pointer[byte], 1)
	kept := make(chan string, 1)
	addr, cfg := relayConfig(t, http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		// the method opens the request line, one string Go keeps with its connection
		lines <- weak.Make(unsafe.StringData(q.Method))
		h.ServeHTTP(w, q)
		kept <- fmt.Sprintf("%d fields, %d trailer keys, host %q, target of %d bytes, URL %q, "+
			"method %q, proto %q", len(q.Header), len(q.Trailer), q.Host, len(q.RequestURI),
			q.URL, q.Method, q.Proto)
	}))
	query := strings.Repeat("q", 100<<10)
	for _, c := range []struct {
		name, extra string
		chunked     bool
		want        int
	}{
		{"relayed", "Content-Length: 1048576\r\n", false, http.StatusOK},
		{"refused", "Transfer-Encoding: chunked\r\nTrailer: " + trailerKeys(17) + "\r\n", true,
			http.StatusRequestHeaderFieldsTooLarge},
	} {
		t.Run(c.name, func(t *testing.T) {
			req := []byte("POST /x?q=" + query + " HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n" +
				"Bugnet-Vm: " + vmA + "\r\nBugnet-Route-Token: " + tokA + "\r\nCookie: " +
				strings.Repeat("c", 100<<10) + "\r\n" + c.extra + "\r\n")
			code, err := cutUpload(addr, cfg, req, c.chunked, 10*time.Millisecond)
			if err != nil || code != c.want {
				t.Fatalf("the request gave %d (%v), want %d", code, err, c.want)
			}
			line := <-lines
			waits := inCloseWait()
			if got, want := <-kept, "0 fields, 0 trailer keys, host \"\", target of 0 bytes, "+
				"URL \"\", method \"POST\", proto \"HTTP/1.1\""; got != want {
				t.Errorf("the ended request keeps %s, want %s", got, want)
			}
			// Go's server keeps the line while it holds the connection, and so the charge stays
			var uncharged time.Time
			for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				charged := held.usedNow() >= int64(len(query))
				runtime.GC()
				if line.Value() == nil {
					break
				}
				if !charged && uncharged.IsZero() {
					uncharged = time.Now()
				}
				if !uncharged.IsZero() && time.Since(uncharged) > 100*time.Millisecond {
					t.Fatalf("Go kept the request line %v past its charge",
						time.Since(uncharged).Round(time.Millisecond))
				}
				if time.Now().After(end) {
					t.Fatal("Go kept the request line for 5 s")
				}
			}
			if c.name == "relayed" && waits == 0 {
				t.Error("the relayed request never reached Go's close wait, so nothing was shown")
			}
			waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
		})
	}
}

func TestRequestTrailerKeys(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	var announced atomic.Int64
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		announced.Store(int64(len(q.Trailer)))
		_, _ = io.Copy(io.Discard, q.Body)
		w.Header().Set("Bugnet-Gate-Response", "1")
	}))
	t.Cleanup(gate.Close)
	held := newBudget(1<<30, 1<<30)
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	for _, c := range []struct {
		name string
		keys []string
		want int
	}{
		{"3 keys", strings.Split(trailerKeys(3), ", "), http.StatusOK},
		{"17 keys", strings.Split(trailerKeys(17), ", "), http.StatusRequestHeaderFieldsTooLarge},
		{"1 KiB of keys", twoKeys(maxTrailerKeyBytes), http.StatusOK},
		{"a byte more", twoKeys(maxTrailerKeyBytes + 1), http.StatusRequestHeaderFieldsTooLarge},
	} {
		announced.Store(0)
		lookups := rc.b.count("lookup " + vmA)
		// a body of unknown length goes chunked, so the client announces the trailer keys
		q, _ := http.NewRequest(http.MethodPost, front.URL+"/x",
			struct{ io.Reader }{strings.NewReader("body")})
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		q.Trailer = http.Header{}
		for _, k := range c.keys {
			q.Trailer[k] = nil
		}
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		asked := rc.b.count("lookup "+vmA) - lookups
		marked := resp.Header.Get("Bugnet-Gate-Response") != ""
		if resp.StatusCode != c.want || marked != (c.want == http.StatusOK) {
			t.Errorf("a request of %s gave %d with the gate's mark %v, want %d", c.name,
				resp.StatusCode, marked, c.want)
		}
		switch {
		case c.want == http.StatusOK && announced.Load() != int64(len(c.keys)):
			t.Errorf("the gate saw %d of the request's %d trailer keys", announced.Load(),
				len(c.keys))
		case c.want != http.StatusOK && (asked != 0 || announced.Load() != 0):
			t.Errorf("a request of %s asked the core %d times and reached the gate", c.name, asked)
		}
	}
	waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
	// each trailer key is charged twice beside its field, as the transport writes it again
	q := &http.Request{Method: http.MethodPost, RequestURI: "/x", Header: http.Header{}}
	bare := requestBytes(q)
	q.Trailer = http.Header{"Grpc-Status": nil, "Grpc-Message": nil}
	if got, want := requestBytes(q)-bare, int64(2*(len("Grpc-Status")+len("Grpc-Message"))+
		2*fieldCost); got != want {
		t.Errorf("two trailer keys cost %d bytes of the charge, want %d", got, want)
	}
}

func TestRefusedGateAnswerStaysRefused(t *testing.T) {
	held := newBudget(1<<30, 64<<10)
	other := &target{id: vmA, held: held}
	if err := other.charge(32 << 10); err != nil {
		t.Fatal(err)
	}
	tg := &target{id: vmA, held: held}
	relaySide, gateSide := net.Pipe()
	t.Cleanup(func() { _ = gateSide.Close() })
	c := &gateConn{Conn: relaySide, t: tg}
	go func() { _, _ = io.WriteString(gateSide, strings.Repeat("a: b\r\n", 2<<10)) }()
	// 12 KiB of answer at three times its bytes passes the 32 KiB left of the share
	if _, err := c.Read(make([]byte, 16<<10)); !errors.Is(err, errVMFull) {
		t.Fatalf("an answer past the share read with %v, want %v", err, errVMFull)
	}
	// once the share has room the cut answer still fails, without reading the gate again
	other.end()
	_ = relaySide.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(make([]byte, 16<<10)); !errors.Is(err, errVMFull) {
		t.Errorf("the refused answer read on with %v, want %v", err, errVMFull)
	}
	tg.end()
	late := &target{id: vmA, held: held}
	late.end()
	if err := late.read([]byte("a: b\r\n")); !errors.Is(err, net.ErrClosed) {
		t.Errorf("a read after the request ended gave %v, want %v", err, net.ErrClosed)
	}
	if n := held.usedNow(); n != 0 {
		t.Errorf("the budget holds %d bytes after every request ended", n)
	}
}

func TestRequestFieldsJoinTheCharge(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	gate := httptest.NewServer(okGate)
	t.Cleanup(gate.Close)
	// 300 short fields are 3 KiB on the wire, which a charge by the bytes alone lets through
	held := newBudget(1<<30, requestCost+downloadCost+100<<10)
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	for fields, want := range map[int]int{20: http.StatusOK, 300: http.StatusServiceUnavailable} {
		q, _ := http.NewRequest(http.MethodGet, front.URL+"/x", nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		for i := range fields {
			q.Header.Set(fmt.Sprintf("K%d", i), "v")
		}
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("a request of %d fields gave %d, want %d", fields, resp.StatusCode, want)
		}
	}
	waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
}

func TestShareHoldsTheEdgesRequests(t *testing.T) {
	// the edge's 64 requests in flight, each a 64 KiB header of 20 lines, its answer 2 KiB of 20
	h := http.Header{}
	for i := range 20 {
		h.Set(fmt.Sprintf("K%d", i), strings.Repeat("v", 64<<10/20))
	}
	q := &http.Request{Method: http.MethodGet, RequestURI: "/", Proto: "HTTP/1.1",
		Host: "h1.hosts.bugnet.sh", Header: h}
	// an answer holds its parse's share until Go has its header, here with 10 commas in it
	answer := int64(answerParse*2<<10 + (20+10)*fieldCost)
	one := requestCost + downloadCost + requestBytes(q) + answer
	// beside them two WebSockets of a dev server, each with a 4 KiB header
	ws := &http.Request{Method: http.MethodGet, RequestURI: "/hmr", Proto: "HTTP/1.1",
		Host: "h1.hosts.bugnet.sh", Header: http.Header{"Cookie": {strings.Repeat("c", 4<<10)}}}
	sock := requestCost + downloadCost + uploadCost + requestBytes(ws) + answer
	if 64*one+2*sock > vmBudget {
		t.Errorf("64 requests of %d bytes and 2 WebSockets of %d pass a VM's share of %d", one,
			sock, vmBudget)
	}
}

// answerShape is a gate's answer header of one kind, at most size bytes
func answerShape(kind string, size int) string {
	var b strings.Builder
	switch kind {
	case "one long line":
		return "Set-Cookie: jar=" + strings.Repeat("h", size) + "\r\n"
	case "folded lines":
		b.WriteString("Set-Cookie: jar=h\r\n")
	case "trailer keys":
		// the 246,027 bytes the guest's gate writes for an app that announces 41,225 keys
		b.WriteString("Trailer: A0")
		for i := 1; i < 41225; i++ {
			b.WriteString(", A")
			b.WriteString(strconv.FormatInt(int64(i), 36))
		}
		return b.String() + "\r\n"
	case "long keys", "two long keys", "one long key":
		// a few keys of about size bytes together, which a cap on their count lets through
		k := map[string]int{"long keys": maxTrailerKeys, "two long keys": 2,
			"one long key": 1}[kind]
		each := (size - len("Trailer: \r\n") - 2*(k-1)) / k
		keys := make([]string, k)
		for i := range keys {
			n := strconv.Itoa(i)
			keys[i] = "X-" + n + strings.Repeat("a", each-2-len(n))
		}
		return "Trailer: " + strings.Join(keys, ", ") + "\r\n"
	}
	for i := 0; b.Len() < size-4<<10; i++ {
		switch kind {
		case "distinct fields":
			b.WriteString("K" + strconv.FormatInt(int64(i), 36) + ": \r\n")
		case "one name":
			b.WriteString("A: \r\n")
		case "folded lines":
			b.WriteString(" " + strings.Repeat("g", 4000) + "\r\n")
		}
	}
	return b.String()
}

func TestGateAnswersStayInTheShare(t *testing.T) {
	if testing.Short() {
		t.Skip("holds 64 streams for each of nine answer shapes")
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(MemoryLimit))
	const n = 64
	stream := "Bugnet-Gate-Response: 1\r\nContent-Type: text/event-stream\r\n" +
		"Transfer-Encoding: chunked\r\n\r\n"
	shapes := map[string]string{
		"informational answers": strings.Repeat("HTTP/1.1 103 Early Hints\r\n"+
			answerShape("distinct fields", 80<<10)+"\r\n", 3) + "HTTP/1.1 200 OK\r\n" + stream,
	}
	// an answer whose trailer keys do not fit is refused, as many keys or as few long ones
	badKeys := map[string]bool{"trailer keys": true, "long keys": true, "two long keys": true,
		"one long key": true}
	for _, kind := range []string{"distinct fields", "one name", "one long line", "folded lines",
		"trailer keys", "long keys", "two long keys", "one long key"} {
		shapes[kind] = "HTTP/1.1 200 OK\r\n" + answerShape(kind, maxGateHeader-1<<10) + stream
	}
	for kind, answer := range shapes {
		t.Run(kind, func(t *testing.T) {
			rc, tokA, _ := twoVMs(t)
			g := newScriptGate(t, answer, "5\r\nhello\r\n")
			held := newBudget(heldBudget, vmBudget)
			addr, client := tlsRelay(t, newHandler(rc, g.dial, held))
			cfg := client.Transport.(*http.Transport).TLSClientConfig.Clone()
			req := []byte("GET /x HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + vmA +
				"\r\nBugnet-Route-Token: " + tokA + "\r\n\r\n")
			var peak atomic.Int64
			stop := make(chan struct{})
			sampled := make(chan struct{})
			go func() {
				defer close(sampled)
				for {
					select {
					case <-stop:
						return
					case <-time.After(time.Millisecond):
					}
					if v := goMemory(); v > peak.Load() {
						peak.Store(v)
					}
				}
			}()
			base := settled()
			streaming, refused, badGate := 0, 0, 0
			var conns []net.Conn
			for range n {
				c, err := tls.Dial("tcp", addr, cfg)
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, c)
				_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
				if _, err := c.Write(req); err != nil {
					t.Fatal(err)
				}
				switch line := readAnswer(t, bufio.NewReader(c)); {
				case line == "streaming":
					streaming++
				case line == "HTTP/1.1 503 Service Unavailable\r\n":
					refused++
				case line == "HTTP/1.1 502 Bad Gateway\r\n" && badKeys[kind]:
					badGate++
				default:
					t.Fatalf("a request got %q, want its stream or a 503", line)
				}
			}
			live := settled() - base
			close(stop)
			<-sampled
			t.Logf("%s: %d streaming, %d refused, %d bad answers, %.1f MiB live, "+
				"peak %.1f MiB of Go memory", kind, streaming, refused, badGate,
				float64(live)/(1<<20), float64(peak.Load())/(1<<20))
			switch {
			case badKeys[kind]:
				// past the key caps an answer is refused, and while one is read the share is full
				if streaming > 0 || badGate == 0 {
					t.Errorf("%d answers of %s streamed and %d were refused for their keys, "+
						"want none and some", streaming, kind, badGate)
				}
			case kind == "one long line" || kind == "folded lines":
				// these shapes hold few lines, so the share keeps many of them
				if streaming < n/2 {
					t.Errorf("%d of %d streams were admitted, want at least %d", streaming, n,
						n/2)
				}
			}
			// beside one share the process keeps this test's ends of its 64 connections
			if live > vmBudget+n*128<<10 {
				t.Errorf("one VM's streams keep %.1f MiB, past its share",
					float64(live)/(1<<20))
			}
			if p := peak.Load(); p > MemoryLimit {
				t.Errorf("the process peaked at %.1f MiB", float64(p)/(1<<20))
			}
			for _, c := range conns {
				_ = c.Close()
			}
			waitFor(t, "the budget to empty", func() bool { return held.emptyNow() })
		})
	}
}

// readAnswer reads past any 1xx answer, and says "streaming" for a 200 whose first chunk came
func readAnswer(t *testing.T, br *bufio.Reader) string {
	t.Helper()
	for {
		status, err := br.ReadString('\n')
		if err != nil {
			return fmt.Sprintf("%s (%v)", status, err)
		}
		for {
			l, err := br.ReadString('\n')
			if err != nil {
				return fmt.Sprintf("%s (%v)", status, err)
			}
			if l == "\r\n" {
				break
			}
		}
		switch {
		case strings.HasPrefix(status, "HTTP/1.1 1"):
			continue
		case status != "HTTP/1.1 200 OK\r\n":
			return status
		}
		if l, err := br.ReadString('\n'); err != nil || l != "5\r\n" {
			return fmt.Sprintf("a 200 with a first chunk of %q (%v)", l, err)
		}
		return "streaming"
	}
}

// rawRelay serves h through Server with so many big reads and waits, and the given header wait
func rawRelay(t *testing.T, h http.Handler, reads, waits int, wait time.Duration) (*gatedListener,
	func(t *testing.T) *tls.Conn) {
	t.Helper()
	dir := t.TempDir()
	chain, key, leaf := testPair(t, 7)
	writePair(t, dir, chain, key)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gl := listen(ln, reads, waits).(*gatedListener)
	srv := Server(h, CertSource(dir))
	srv.ReadHeaderTimeout = wait
	go func() { _ = srv.ServeTLS(gl, "", "") }()
	t.Cleanup(func() { _ = srv.Close() })
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	cfg := &tls.Config{RootCAs: pool, ServerName: "h1.hosts.bugnet.sh"}
	return gl, func(t *testing.T) *tls.Conn {
		t.Helper()
		c, err := tls.Dial("tcp", ln.Addr().String(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
}

// bigStart writes a request line and 100 KiB of a header, short of its end
func bigStart(t *testing.T, c net.Conn, path string) {
	t.Helper()
	_, err := io.WriteString(c, "GET "+path+" HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\nCookie: jar="+
		strings.Repeat("c", 100<<10))
	if err != nil {
		t.Fatal(err)
	}
}

func bigEnd(t *testing.T, c net.Conn) {
	t.Helper()
	if _, err := io.WriteString(c, "\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
}

func TestBigHeadersReadFewAtATime(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	saw := func(path string) bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(seen, path)
	}
	gl, dial := rawRelay(t, http.HandlerFunc(func(_ http.ResponseWriter, q *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, q.URL.Path)
	}), 2, 1, 30*time.Second)
	c1, c2, c3, c4, c5 := dial(t), dial(t), dial(t), dial(t), dial(t)
	bigStart(t, c1, "/1")
	bigStart(t, c2, "/2")
	waitFor(t, "two big reads", func() bool { return len(gl.slots) == 2 })
	// a third big header waits for a slot, while a small one passes at once
	bigStart(t, c3, "/3")
	bigEnd(t, c3)
	_, err := io.WriteString(c4, "GET /4 HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the small header", func() bool { return saw("/4") })
	waitFor(t, "the one wait", func() bool { return len(gl.waits) == 1 })
	// with every read and wait taken a fourth big header ends its connection at once
	bigStart(t, c5, "/5")
	_ = c5.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, err := c5.Read(make([]byte, 1)); n != 0 || err == nil ||
		errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("a big header past every read and wait read %d bytes, %v, want it closed", n,
			err)
	}
	if saw("/3") || len(gl.slots) != 2 {
		t.Fatalf("a third big header was read while two held the slots: %q", seen)
	}
	bigEnd(t, c1)
	waitFor(t, "the first big header and then the third", func() bool {
		return saw("/1") && saw("/3")
	})
	bigEnd(t, c2)
	waitFor(t, "the second big header", func() bool { return saw("/2") })
	waitFor(t, "every slot and wait back", func() bool {
		return len(gl.slots) == 0 && len(gl.waits) == 0
	})
	if saw("/5") {
		t.Error("the connection ended for a full wait was served")
	}
}

func TestBigReadWaitsNoLongerThanTheHeader(t *testing.T) {
	gl, dial := rawRelay(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("a header was served")
	}), 1, 1, time.Second)
	// the waiter's header wait starts first, so it ends while the other still holds the slot
	waiter := dial(t)
	time.Sleep(300 * time.Millisecond)
	holder := dial(t)
	bigStart(t, holder, "/1")
	waitFor(t, "the one big read", func() bool { return len(gl.slots) == 1 })
	bigStart(t, waiter, "/2")
	bigEnd(t, waiter)
	_ = waiter.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := waiter.Read(make([]byte, 1))
	if n != 0 || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("the waiting connection read %d bytes, %v, want it closed", n, err)
	}
	waitFor(t, "the slot and the wait back once the holder's wait passed", func() bool {
		return len(gl.slots) == 0 && len(gl.waits) == 0
	})
}

func TestRefusedBigReadSendsNoAnswer(t *testing.T) {
	// the server parses the line cut at the refusal, which is malformed while it has no colon
	for name, head := range map[string]string{
		"long target": "GET /" + strings.Repeat("p", 100<<10) + " HTTP/1.1\r\nHost: h\r\n\r\n",
		"long name": "GET / HTTP/1.1\r\nHost: h\r\nX" + strings.Repeat("n", 100<<10) +
			": v\r\n\r\n",
		"long cookie": "GET / HTTP/1.1\r\nHost: h\r\nCookie: " + strings.Repeat("c", 100<<10) +
			"\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			gl, dial := rawRelay(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("a header was served")
			}), 1, 1, 30*time.Second)
			holder, refused, waiter := dial(t), dial(t), dial(t)
			bigStart(t, holder, "/1")
			waitFor(t, "the one big read", func() bool { return len(gl.slots) == 1 })
			bigStart(t, waiter, "/3")
			waitFor(t, "the one wait", func() bool { return len(gl.waits) == 1 })
			if _, err := io.WriteString(refused, head); err != nil {
				t.Fatal(err)
			}
			_ = refused.SetReadDeadline(time.Now().Add(5 * time.Second))
			line, err := bufio.NewReader(refused).ReadString('\n')
			if line != "" || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("a refused big read gave %q, %v, want its connection ended", line, err)
			}
		})
	}
}

func TestServerServesNoListenerServeDidNotWrap(t *testing.T) {
	dir := t.TempDir()
	chain, key, _ := testPair(t, 7)
	writePair(t, dir, chain, key)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := Server(okGate, CertSource(dir))
	go func() { _ = srv.ServeTLS(ln, "", "") }()
	t.Cleanup(func() { _ = srv.Close() })
	c, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	if err == nil {
		_ = c.Close()
		t.Error("a listener Serve did not wrap finished a handshake")
	}
}

// settled is the Go memory the process holds after a collection
func settled() int64 {
	runtime.GC()
	debug.FreeOSMemory()
	return goMemory()
}

func TestBigHeadersStayInTheBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("sends 192 headers of 1 MiB for each of two shapes")
	}
	half := strings.Repeat("a", 500<<10)
	for _, c := range []struct{ name, request string }{
		// the edge's 1 MiB header, as a cookie that a gate reads and holds
		{"cookie", "GET /x HTTP/1.1\r\nCookie: jar=" + strings.Repeat("c", 1000<<10) + "\r\n"},
		// the same bytes as two trailer keys, to a gate that never reads
		{"trailer keys", "POST /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\nTrailer: Xa" + half +
			", Xb" + half + "\r\n"},
	} {
		t.Run(c.name, func(t *testing.T) { bigHeadersStayInTheBudget(t, c.name, c.request) })
	}
}

// bigHeadersStayInTheBudget sends each of two VMs 96 requests that start with head at once
func bigHeadersStayInTheBudget(t *testing.T, kind, head string) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(MemoryLimit))
	rc, tokA, tokB := twoVMs(t)
	keys := kind == "trailer keys"
	var heads atomic.Int64
	var mu sync.Mutex
	var gates []net.Conn
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range gates {
			_ = c.Close()
		}
	})
	// each gate reads a request's header and holds it, as an app that never answers
	dial := func(context.Context, netip.Addr) (net.Conn, error) {
		relaySide, gateSide := net.Pipe()
		mu.Lock()
		gates = append(gates, gateSide)
		mu.Unlock()
		if keys {
			// this gate reads nothing, so the transport's write of the header never ends
			heads.Add(1)
			return relaySide, nil
		}
		go func() {
			br := bufio.NewReader(gateSide)
			for {
				l, err := br.ReadSlice('\n')
				if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
					return
				}
				if string(l) == "\r\n" {
					heads.Add(1)
					_, _ = io.Copy(io.Discard, br)
					return
				}
			}
		}()
		return relaySide, nil
	}
	addr, client := tlsRelay(t, newHandler(rc, dial, newBudget(heldBudget, vmBudget)))
	cfg := client.Transport.(*http.Transport).TLSClientConfig.Clone()
	const perVM = 96
	base := settled()
	var peak atomic.Int64
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			if v := goMemory(); v > peak.Load() {
				peak.Store(v)
			}
		}
	}()
	var refused, ended atomic.Int64
	var closing atomic.Bool
	var wg sync.WaitGroup
	var conns []net.Conn
	for _, vm := range []struct{ id, tok string }{{vmA, tokA}, {vmB, tokB}} {
		req := []byte(head + "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + vm.id +
			"\r\nBugnet-Route-Token: " + vm.tok + "\r\n\r\n")
		for range perVM {
			wg.Go(func() {
				c, err := tls.Dial("tcp", addr, cfg)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				conns = append(conns, c)
				mu.Unlock()
				// a request the relay refused is answered 503 or, past every read and wait, ended
				_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
				if _, err := c.Write(req); err != nil {
					ended.Add(1)
					return
				}
				line, err := bufio.NewReader(c).ReadString('\n')
				switch {
				case closing.Load():
					// a client's close_notify ends its held request, whose 502 may beat the close
				case strings.HasPrefix(line, "HTTP/1.1 503 ") ||
					keys && strings.HasPrefix(line, "HTTP/1.1 431 "):
					// the edge closes a connection whose upload a refusal cut short
					_ = c.Close()
					refused.Add(1)
				case err != nil && !errors.Is(err, os.ErrDeadlineExceeded):
					ended.Add(1)
				case err == nil:
					t.Errorf("a request got %q, want a refusal or its connection ended", line)
				}
			})
		}
	}
	waitFor(t, "every request held or refused", func() bool {
		return t.Failed() || heads.Load()+refused.Load()+ended.Load() == 2*perVM
	})
	close(stop)
	held := settled() - base
	// a VM's share holds about vmBudget over 1 MiB of these, and the rest are refused
	most := int64(2 * vmBudget / (1000 << 10))
	t.Logf("%s: %d held, %d refused, %d ended, %.1f MiB held, peak %.1f MiB of Go memory", kind,
		heads.Load(), refused.Load(), ended.Load(), float64(held)/(1<<20),
		float64(peak.Load())/(1<<20))
	switch h := heads.Load(); {
	case keys && (h != 0 || refused.Load() == 0):
		t.Errorf("%d requests of 1 MiB of trailer keys reached the gates and %d were refused, "+
			"want none and some", h, refused.Load())
	case !keys && (h == 0 || h > most):
		t.Errorf("%d requests of 1 MiB reached the gates, want 1 to %d", h, most)
	}
	// beside two shares the process keeps this test's 192 connections at both ends
	if held > 2*vmBudget+24<<20 {
		t.Errorf("the held requests keep %.1f MiB, past two shares", float64(held)/(1<<20))
	}
	// the collector keeps the process near MemoryLimit, under the unit's MemoryMax of 256 MiB
	if p := peak.Load(); p > MemoryLimit+64<<20 {
		t.Errorf("the process peaked at %.1f MiB while reading", float64(p)/(1<<20))
	}
	closing.Store(true)
	mu.Lock()
	for _, c := range conns {
		_ = c.Close()
	}
	mu.Unlock()
	wg.Wait()
}

func TestDialGateDialsTheGatePort(t *testing.T) {
	ln, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", GatePort))
	if err != nil {
		t.Skipf("port %d is taken here: %v", GatePort, err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		if c, err := ln.Accept(); err == nil {
			_ = c.Close()
		}
	}()
	c, err := DialGate(context.Background(), netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.RemoteAddr().String(); got != fmt.Sprintf("127.0.0.1:%d", GatePort) {
		t.Errorf("dialed %s", got)
	}
	_ = c.Close()
	if _, err := DialGate(context.Background(), netip.MustParseAddr("::1")); err == nil {
		t.Error("DialGate dialed an IPv6 address")
	}
}
