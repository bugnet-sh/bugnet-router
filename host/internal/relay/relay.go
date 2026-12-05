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
	maxHeader  = 64 << 10
	dialWait   = 5 * time.Second
	// maxGateHeader bounds a gate's response header, which a hostile guest writes
	maxGateHeader = 256 << 10
	copyBuffer    = 32 << 10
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
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			ap, err := netip.ParseAddrPort(addr)
			if err != nil || ap.Port() != GatePort {
				return nil, fmt.Errorf("relay: %q is no gate address", addr)
			}
			return dial(ctx, ap.Addr())
		},
		// each request dials the slot afresh, so no connection outlives the VM it reached
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxGateHeader,
		ExpectContinueTimeout:  time.Second,
	}
	return &handler{rc: rc, proxy: &httputil.ReverseProxy{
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
		ErrorLog:      log.New(logWriter{}, "", 0),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				logf("relay: %s: %v", r.Header.Get(HeaderVM), err)
			}
			refuse(w, http.StatusBadGateway, "the sandbox's gate does not answer")
		},
	}}
}

type handler struct {
	rc    RouteClient
	proxy *httputil.ReverseProxy
}

// gateKey carries the route's address from the check to the rewrite
type gateKey struct{}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, ok := only(r.Header, HeaderVM)
	if !ok || !records.ValidID(id) {
		refuse(w, http.StatusBadGateway, "no such sandbox")
		return
	}
	rt, found, err := h.rc.Lookup(id)
	if err != nil {
		logf("relay: lookup %s: %v", id, err)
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
			logf("relay: wake %s: %v", id, err)
			refuse(w, http.StatusBadGateway, "no such sandbox")
			return
		}
	}
	h.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), gateKey{}, rt.Addr)))
}

// rewrite sends the request to G(N) as the edge sent it, keeping the edge's Host
func rewrite(pr *httputil.ProxyRequest) {
	a, _ := pr.In.Context().Value(gateKey{}).(netip.Addr)
	pr.Out.URL.Scheme = "http"
	pr.Out.URL.Host = netip.AddrPortFrom(a, GatePort).String()
	pr.Out.Host = pr.In.Host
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

// logWriter hands the proxy's own lines to logf
type logWriter struct{}

func (logWriter) Write(p []byte) (int, error) {
	logf("%s", p)
	return len(p), nil
}

// Server serves h over TLS 1.3 with the core's certificate, never cutting a stream by time
func Server(h http.Handler, cert func(*tls.ClientHelloInfo) (*tls.Certificate, error),
) *http.Server {
	return &http.Server{
		Handler:           h,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS13, GetCertificate: cert},
		ReadHeaderTimeout: headerWait,
		IdleTimeout:       idleWait,
		MaxHeaderBytes:    maxHeader,
		ErrorLog:          log.New(logWriter{}, "", 0),
	}
}
