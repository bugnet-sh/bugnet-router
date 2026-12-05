package relay

import (
	"bufio"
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
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	logf = func(string, ...any) {}
	os.Exit(m.Run())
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
	r.relay = httptest.NewServer(Handler(r.rc, r.dial))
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

	rt.Paused = false
	r.rc.routes[vmA] = rt
	r.b = &book{}
	r.rc.b = r.b
	if resp := r.get(t, r.routed()); resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if n := r.b.count("wake "); n != 0 {
		t.Errorf("the relay woke a running VM: %v", r.b.all())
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
	want := []string{"lookup " + vmA, "dial " + gA.String(), "lookup " + vmA}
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
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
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
	addr, client := tlsRelay(t, Handler(r.rc, r.dial))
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
	go func() { _ = srv.ServeTLS(ln, "", "") }()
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
	addr, client := tlsRelay(t, Handler(rc, dial))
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
	addr, client := tlsRelay(t, Handler(r.rc, r.dial))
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
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	clk := &clock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	l := newLineLimit(clk.Now)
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
}

func TestRelayBoundsItsLines(t *testing.T) {
	var mu sync.Mutex
	n := 0
	logf = func(string, ...any) {
		mu.Lock()
		defer mu.Unlock()
		n++
	}
	t.Cleanup(func() { logf = func(string, ...any) {} })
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
