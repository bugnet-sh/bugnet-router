// Package relay is bugnet-host relay, the gate relay on 443 that runs as bnrelay (spec 5.2, 7.5)
// It reads the answers a guest's gate writes, so it holds no right but its certificate's key
package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// The headers the edge adds from the route, passed to the gate untouched
const (
	HeaderVM    = "Bugnet-Vm"
	HeaderToken = "Bugnet-Route-Token"
)

// GatePort is where the slot DNATs G(N) to the guest's gate
const GatePort = netslot.GatePort

// tokenBytes is a route token's length before its base64url text (S25)
const tokenBytes = 32

// Waits and caps of the relay's server and toward a gate
const (
	headerWait = 30 * time.Second
	idleWait   = 2 * time.Minute
	// maxHeader is the edge's and the gate's cap, so the relay refuses no header both take
	maxHeader = 1 << 20
	dialWait  = 5 * time.Second
	// maxGateHeader bounds a gate's response header, which a hostile guest writes
	maxGateHeader = 256 << 10
	copyBuffer    = 32 << 10
)

// The relay's lines about requests, which a gate can cause on each one, pass this many a window
const (
	lineBurst  = 10
	lineWindow = 10 * time.Second
)

// logf writes the relay's lines, never a token or a key, a test silences it
var logf = log.Printf

// RouteClient is the core's route socket as the relay calls it
type RouteClient interface {
	Lookup(id string) (routes.Route, bool, error)
	Wake(id string) error
}

// Dialer connects to the gate behind G(N), its slot's address
type Dialer func(ctx context.Context, a netip.Addr) (net.Conn, error)

// DialGate dials G(N) on the gate port over IPv4, with no TCP keepalive to hold a VM awake
func DialGate(ctx context.Context, a netip.Addr) (net.Conn, error) {
	if !a.Is4() {
		return nil, fmt.Errorf("relay: gate address %s is not IPv4", a)
	}
	d := net.Dialer{Timeout: dialWait, KeepAlive: -1}
	return d.DialContext(ctx, "tcp4", netip.AddrPortFrom(a, GatePort).String())
}

// Handler relays a request to its Bugnet-Vm's gate once the token matches, else answers 403 or 502
func Handler(rc RouteClient, dial Dialer) http.Handler {
	lines := newLineLimit(time.Now)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			t, _ := ctx.Value(targetKey{}).(*target)
			if t == nil || addr != t.hostPort() {
				return nil, fmt.Errorf("relay: %q is no gate address", addr)
			}
			c, err := dial(ctx, t.rt.Addr)
			if err != nil {
				return nil, err
			}
			// another VM may hold the slot by the time the connect lands, so the route is read anew
			if err := t.recheck(rc); err != nil {
				_ = c.Close()
				return nil, err
			}
			return c, nil
		},
		// each request dials the slot afresh, so no idle connection waits for the slot's next VM
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxGateHeader,
		ExpectContinueTimeout:  time.Second,
	}
	return &handler{rc: rc, lines: lines, proxy: &httputil.ReverseProxy{
		Rewrite:   rewrite,
		Transport: tr,
		// a gate's status of 0 to 99 would make WriteHeader panic, so it is no answer
		ModifyResponse: func(res *http.Response) error {
			if res.StatusCode < 100 || res.StatusCode > 999 {
				return fmt.Errorf("relay: the gate answered status %d", res.StatusCode)
			}
			return nil
		},
		FlushInterval: -1,
		BufferPool:    &buffers{},
		ErrorLog:      log.New(logWriter{lines}, "", 0),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				lines.logf("relay: %s: %v", r.Header.Get(HeaderVM), err)
			}
			refuse(w, http.StatusBadGateway, "the sandbox's gate does not answer")
		},
	}}
}

type handler struct {
	rc    RouteClient
	lines *lineLimit
	proxy *httputil.ReverseProxy
}

// targetKey carries the request's target from the check to the rewrite and the dial
type targetKey struct{}

// target is the route a request's token matched
type target struct {
	id string
	rt routes.Route
}

// hostPort is the gate address the rewrite names and the dial accepts
func (t *target) hostPort() string {
	return netip.AddrPortFrom(t.rt.Addr, GatePort).String()
}

// recheck answers nil while the VM still holds the slot the request was dialed to
func (t *target) recheck(rc RouteClient) error {
	rt, found, err := rc.Lookup(t.id)
	if err != nil {
		return fmt.Errorf("relay: the second lookup: %w", err)
	}
	if !found || rt.ID != t.id || rt.Slot != t.rt.Slot || rt.Addr != t.rt.Addr {
		return fmt.Errorf("relay: %s left slot %d before its request was sent", t.id, t.rt.Slot)
	}
	return nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, ok := only(r.Header, HeaderVM)
	if !ok || !records.ValidID(id) {
		refuse(w, http.StatusBadGateway, "no such sandbox")
		return
	}
	rt, found, err := h.rc.Lookup(id)
	if err != nil {
		h.lines.logf("relay: lookup %s: %v", id, err)
		refuse(w, http.StatusBadGateway, "no such sandbox")
		return
	}
	if !found || rt.ID != id || !rt.Addr.Is4() {
		refuse(w, http.StatusBadGateway, "no such sandbox")
		return
	}
	if !tokenMatches(r.Header, rt.TokenHash) {
		refuse(w, http.StatusForbidden, "the route token does not match")
		return
	}
	if rt.Paused {
		if err := h.rc.Wake(id); err != nil {
			h.lines.logf("relay: wake %s: %v", id, err)
			refuse(w, http.StatusBadGateway, "no such sandbox")
			return
		}
	}
	t := &target{id: id, rt: rt}
	h.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), targetKey{}, t)))
}

// rewrite sends the request to G(N) as the edge sent it, keeping the edge's Host and query bytes
func rewrite(pr *httputil.ProxyRequest) {
	host := ""
	if t, ok := pr.In.Context().Value(targetKey{}).(*target); ok {
		host = t.hostPort()
	}
	pr.Out.URL.Scheme = "http"
	pr.Out.URL.Host = host
	pr.Out.Host = pr.In.Host
	// ReverseProxy drops query parameters it cannot parse, and the app must see the visitor's
	pr.Out.URL.RawQuery = pr.In.URL.RawQuery
}

// only answers a header's value when it is given exactly once
func only(h http.Header, key string) (string, bool) {
	vs := h.Values(key)
	if len(vs) != 1 {
		return "", false
	}
	return vs[0], true
}

// tokenMatches compares the SHA-256 of the decoded token with the route's in constant time
func tokenMatches(h http.Header, hexHash string) bool {
	want, err := hex.DecodeString(hexHash)
	if err != nil || len(want) != sha256.Size {
		return false
	}
	tok, ok := only(h, HeaderToken)
	if !ok {
		return false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(tok)
	if err != nil || len(raw) != tokenBytes {
		return false
	}
	sum := sha256.Sum256(raw)
	return subtle.ConstantTimeCompare(sum[:], want) == 1
}

// refuse answers the relay's own refusal, which carries no Bugnet header
func refuse(w http.ResponseWriter, code int, msg string) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Length", strconv.Itoa(len(msg)+1))
	w.WriteHeader(code)
	_, _ = io.WriteString(w, msg+"\n")
}

// buffers reuses the proxy's copy buffers
type buffers struct{ p sync.Pool }

func (b *buffers) Get() []byte {
	if v, ok := b.p.Get().(*[]byte); ok {
		return *v
	}
	return make([]byte, copyBuffer)
}

func (b *buffers) Put(buf []byte) {
	if cap(buf) == copyBuffer {
		buf = buf[:copyBuffer]
		b.p.Put(&buf)
	}
}

// lineLimit passes lineBurst lines a window and counts the rest, so no gate floods the journal
type lineLimit struct {
	now     func() time.Time
	mu      sync.Mutex
	start   time.Time
	n       int
	dropped int
}

func newLineLimit(now func() time.Time) *lineLimit {
	return &lineLimit{now: now}
}

// logf writes a line while the window has room, and a past window's dropped count before it
func (l *lineLimit) logf(format string, args ...any) {
	l.mu.Lock()
	t := l.now()
	dropped := 0
	if l.start.IsZero() || !t.Before(l.start.Add(lineWindow)) {
		dropped = l.dropped
		l.start, l.n, l.dropped = t, 0, 0
	}
	pass := l.n < lineBurst
	if pass {
		l.n++
	} else {
		l.dropped++
	}
	l.mu.Unlock()
	if dropped > 0 {
		logf("relay: %d lines about requests were dropped", dropped)
	}
	if pass {
		logf(format, args...)
	}
}

// logWriter hands the proxy's and the server's own lines to a limit
type logWriter struct{ l *lineLimit }

func (w logWriter) Write(p []byte) (int, error) {
	w.l.logf("%s", p)
	return len(p), nil
}

// Server serves h over TLS 1.3 with the core's certificate, never cutting a stream by time
func Server(h http.Handler, cert func(*tls.ClientHelloInfo) (*tls.Certificate, error),
) *http.Server {
	// HTTP/1.1 alone, as one HTTP/2 window would let a VM that reads no upload stall every VM
	var protos http.Protocols
	protos.SetHTTP1(true)
	return &http.Server{
		Handler:           h,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS13, GetCertificate: cert},
		ReadHeaderTimeout: headerWait,
		IdleTimeout:       idleWait,
		MaxHeaderBytes:    maxHeader,
		Protocols:         &protos,
		ErrorLog:          log.New(logWriter{newLineLimit(time.Now)}, "", 0),
	}
}
