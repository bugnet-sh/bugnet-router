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
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	// maxTrailerKeys bounds the trailer keys a request or an answer announces, as Go copies each
	maxTrailerKeys = 16
	// maxTrailerKeyBytes bounds those keys' bytes together, as Go writes them again in one line
	maxTrailerKeyBytes = 1 << 10
)

// What requests in flight may hold, sized under the relay unit's MemoryMax of 256 MiB
const (
	// MemoryLimit is the relay's soft memory limit, 64 MiB under MemoryMax for code and the kernel
	MemoryLimit = 192 << 20
	// heldBudget bounds the bytes all requests in flight hold, past it a request gets 503
	heldBudget = 128 << 20
	// vmBudget bounds a VM's share, 64 requests with 64 KiB headers of 20 lines and two WebSockets
	vmBudget = 32 << 20
	// requestCost and the header charges cover a held request, measured at 105 to 163 KiB
	requestCost = 160 << 10
	// connCost covers a connection between requests, measured at 45 to 85 KiB, and its last line
	connCost = 96 << 10
	// longLine is the longest request line an idle connection keeps, as Go keeps the last one
	longLine = 8 << 10
	// lingerWait bounds how long a connection the relay closed itself waits for its peer to close
	lingerWait = 500 * time.Millisecond
	// fieldCost is a header line's memory beside its bytes, in the maps the relay keeps of it
	fieldCost = 512
	// answerParse is what a gate's answer bytes hold while parsed, a long line's buffer and copy
	answerParse = 3
	// bigHeader is how much of a header a connection reads before it needs a big read
	bigHeader = 64 << 10
	// bigReads bounds the headers past bigHeader read at once, each up to 3 MiB while parsed
	bigReads = 8
	// bigWaits bounds the connections that wait for a big read, each holding about 200 KiB
	bigWaits = 64
)

// The relay's lines about requests, which a gate can cause on each one, pass this many a window
const (
	lineBurst  = 10
	lineWindow = 10 * time.Second
)

// The refusals of a request whose memory the relay will not take
var (
	errVMFull    = errors.New("the sandbox has too many requests in flight")
	errRelayFull = errors.New("the relay has too many requests in flight")
	// errTrailers and errRequestTrailers refuse an answer or a request whose keys do not fit
	errTrailers = errors.New(
		"the sandbox's gate announced too many or too long trailer keys")
	errRequestTrailers = errors.New("the request announces too many or too long trailer keys")
)

// readsFull ends a connection whose big header finds every read and every wait taken
type readsFull struct{}

func (readsFull) Error() string { return "every big header read and wait is taken" }

// Timeout makes the server end the connection without an answer, as for a header's timeout
func (readsFull) Timeout() bool { return true }

// Temporary completes net.Error, so crypto/tls keeps Timeout as it passes the error on
func (readsFull) Temporary() bool { return true }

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
		return nil, fmt.Errorf("gate address %s is not IPv4", a)
	}
	d := net.Dialer{Timeout: dialWait, KeepAlive: -1,
		// the buffers are set before the connect, so the window the relay offers fits them
		Control: func(_, _ string, raw syscall.RawConn) error {
			return setBuffers(raw, gateBuffer, gateBuffer)
		}}
	return d.DialContext(ctx, "tcp4", netip.AddrPortFrom(a, GatePort).String())
}

// Handler relays a request to its Bugnet-Vm's gate once the token matches, else refuses it
func Handler(rc RouteClient, dial Dialer) http.Handler {
	held := newBudget(heldBudget, vmBudget)
	src := newMemorySource(selfCgroup, cgroupRoot)
	held.mem = newBackstop(src.read, time.Now, debug.FreeOSMemory)
	_, line, from := src.read()
	logf("relay: new requests get 503 while %s is past %d MiB", from, line>>20)
	return newHandler(rc, dial, held)
}

func newHandler(rc RouteClient, dial Dialer, held *budget) http.Handler {
	lines := newLineLimit(time.Now)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			t, _ := ctx.Value(targetKey{}).(*target)
			if t == nil || addr != t.hostPort() {
				return nil, fmt.Errorf("%q is no gate address", addr)
			}
			c, err := dial(ctx, t.rt.Addr)
			if err != nil {
				return nil, err
			}
			// the request's charge covers this connection's kernel buffers, so they are fixed first
			err = capGate(c)
			// another VM may hold the slot by the time the connect lands, so the route is read anew
			if err == nil {
				err = t.recheck(rc)
			}
			if err == nil {
				err = t.dialed(c)
			}
			if err != nil {
				_ = c.Close()
				return nil, err
			}
			return &gateConn{Conn: c, t: t}, nil
		},
		// each request dials the slot afresh, so no idle connection waits for the slot's next VM
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxGateHeader,
		ExpectContinueTimeout:  time.Second,
	}
	return &handler{rc: rc, lines: lines, held: held, proxy: &httputil.ReverseProxy{
		Rewrite:   rewrite,
		Transport: tr,
		ModifyResponse: func(res *http.Response) error {
			err := pass(res)
			if err != nil {
				// the transport keeps a refused answer while it drains, so its maps are let go now
				res.Header, res.Trailer = nil, nil
			}
			return err
		},
		FlushInterval: -1,
		BufferPool:    &buffers{},
		ErrorLog:      log.New(logWriter{lines}, "", 0),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// a gate read the budget refused can reach the proxy as the parse error of a cut line
			if t, _ := r.Context().Value(targetKey{}).(*target); t != nil {
				if ferr := t.readFailed(); ferr != nil {
					err = ferr
				}
			}
			if r.Context().Err() == nil {
				lines.logf("relay: %s: %v", r.Header.Get(HeaderVM), err)
			}
			switch {
			case errors.Is(err, errVMFull) || errors.Is(err, errRelayFull) ||
				errors.Is(err, errMemoryFull):
				refuse(w, r, http.StatusServiceUnavailable, err.Error())
			case errors.Is(err, errTrailers):
				refuse(w, r, http.StatusBadGateway, errTrailers.Error())
			default:
				refuse(w, r, http.StatusBadGateway, "the sandbox's gate does not answer")
			}
		},
	}}
}

// pass readies a gate's answer to stream to the edge, or answers why the relay refuses it
func pass(res *http.Response) error {
	// a gate's status of 0 to 99 would make WriteHeader panic, so it is no answer
	if res.StatusCode < 100 || res.StatusCode > 999 {
		return fmt.Errorf("the gate answered status %d", res.StatusCode)
	}
	t, _ := res.Request.Context().Value(targetKey{}).(*target)
	if t == nil {
		return errors.New("an answer with no target")
	}
	// the proxy holds each announced trailer key while the answer streams and joins them anew
	keys, size := len(res.Trailer), keyBytes(res.Trailer)
	if !trailersFit(keys, size) {
		return fmt.Errorf("%w (%d keys of %d bytes)", errTrailers, keys, size)
	}
	// Go keeps a long request line with its connection, so that connection ends with its answer
	if t.long && res.StatusCode != http.StatusSwitchingProtocols {
		res.Header.Set("Connection", "close")
	}
	// an upgraded connection carries the visitor's bytes to the gate, which may not take them
	if res.StatusCode == http.StatusSwitchingProtocols {
		if err := t.upgraded(); err != nil {
			return err
		}
	}
	// Go holds the gate's header now, which stays in memory while the answer streams
	return t.parsed(keys, size)
}

// keyBytes is the bytes of the trailer keys a request or an answer announces, together
func keyBytes(keys http.Header) int {
	n := 0
	for k := range keys {
		n += len(k)
	}
	return n
}

// trailersFit answers whether announced trailer keys are few and short enough to relay
func trailersFit(keys, size int) bool {
	return keys <= maxTrailerKeys && size <= maxTrailerKeyBytes
}

type handler struct {
	rc    RouteClient
	lines *lineLimit
	held  *budget
	proxy *httputil.ReverseProxy
}

// targetKey carries the request's target from the check to the rewrite and the dial
type targetKey struct{}

// target is the route a request's token matched and the bytes the request holds of the budget
type target struct {
	id   string
	rt   routes.Route
	held *budget
	mu   sync.Mutex
	// charged is what the request holds of the budget, given back at end
	charged int64
	ended   bool
	// gate is the request's connection to its gate, closed at end
	gate net.Conn
	// scan finds the end of the gate's answer header, whose bytes, lines and commas are counted
	scan     headerScan
	answer   int64
	lines    int64
	commas   int64
	answered bool
	failed   error
	// long is set for a request line past longLine, which ends its connection with its answer
	long bool
	// upload is what the charge holds for the kernel's buffers of the request's upload
	upload int64
}

// charge takes n bytes of the budget for the request, unless it has ended
func (t *target) charge(n int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.chargeLocked(n)
}

func (t *target) chargeLocked(n int64) error {
	if t.ended {
		return net.ErrClosed
	}
	if err := t.held.take(t.id, n); err != nil {
		return err
	}
	t.charged += n
	return nil
}

// upgraded charges the kernel's buffers of an upload with no end, unless the request holds them
func (t *target) upgraded() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.chargeLocked(uploadCost - t.upload); err != nil {
		return err
	}
	t.upload = uploadCost
	return nil
}

// end finishes the request and gives back what it holds at once
func (t *target) end() {
	t.finish()
	t.free()
}

// finish closes the request's gate as its handler returns, and a late read of it is refused
func (t *target) finish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ended = true
	// the transport drains a body closed early for up to 50 ms, holding its answer meanwhile
	if t.gate != nil {
		_ = t.gate.Close()
	}
}

// free gives back what the request holds, once Go's server has let go of it
func (t *target) free() {
	t.idle(0)
}

// idle gives back what the request holds but up to k, which stays charged to the relay alone
func (t *target) idle(k int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	k = min(k, t.charged)
	t.held.keep(t.id, t.charged, k)
	t.charged = 0
	return k
}

// dialed keeps the gate connection for end to close, unless the request has already ended
func (t *target) dialed(c net.Conn) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended {
		return net.ErrClosed
	}
	t.gate = c
	return nil
}

// read charges bytes of the gate's answer header as they arrive, before Go parses any of them
func (t *target) read(p []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failed != nil || t.answered {
		return t.failed
	}
	// body bytes read with the header wait in the transport's own buffer, so they cost nothing
	n, lines, commas := t.scan.feed(p)
	if n == 0 {
		return nil
	}
	// Go keeps a field for each line and splits a Trailer value into a key at each comma
	cost := answerParse*int64(n) + fieldCost*int64(lines+commas)
	if err := t.chargeLocked(cost); err != nil {
		// bufio hides an error that comes with buffered bytes, so the answer stays failed
		t.failed = err
		return err
	}
	t.answer += int64(n)
	t.lines += int64(lines)
	t.commas += int64(commas)
	return nil
}

// readFailed answers the error that ended the gate's answer, before the gate is read again
func (t *target) readFailed() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failed
}

// parsed keeps the final header's bytes, every line and the trailer keys while the answer streams
func (t *target) parsed(keys, size int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.answered || t.ended {
		return nil
	}
	took := answerParse*t.answer + fieldCost*(t.lines+t.commas)
	// a 1xx answer's bytes go once forwarded, its lines stay in the header map clear never shrinks
	keep := min(int64(t.scan.last), t.answer) + fieldCost*(t.lines+int64(keys))
	if keys > 1 {
		// the proxy joins two keys or more into a new Trailer value, held while the answer streams
		keep += int64(size + 2*(keys-1))
	}
	if keep > took {
		// a key in a short header can cost more than its comma took, so the rest is taken now
		if err := t.chargeLocked(keep - took); err != nil {
			t.failed = err
			return err
		}
	} else {
		t.held.give(t.id, took-keep)
		t.charged -= took - keep
	}
	t.answered = true
	return nil
}

// headerScan finds where a gate's answer header ends as Go's transport reads it, past every 1xx
type headerScan struct {
	// done is set at the blank line that ends the last answer's header, where the body begins
	done bool
	// fields is set past an answer's status line, final when that answer is the last Go reads
	fields bool
	final  bool
	// last is the bytes of the answer being read, which a 1xx before it does not count in
	last int
	// the line being read, its length up to 2 and its first byte
	lineLen   int
	lineFirst byte
	// the status code as Go cuts it, at most one byte past the three it must have
	phase int
	code  [4]byte
	codeN int
}

// feed answers how many bytes of p belong to the header, and the newlines and commas among them
func (s *headerScan) feed(p []byte) (n, lines, commas int) {
	for i, c := range p {
		if s.done {
			return i, lines, commas
		}
		s.last++
		switch c {
		case '\n':
			lines++
			s.endLine()
			continue
		case ',':
			commas++
		}
		if s.lineLen == 0 {
			s.lineFirst = c
		}
		if s.lineLen < 2 {
			s.lineLen++
		}
		if !s.fields {
			s.statusByte(c)
		}
	}
	return len(p), lines, commas
}

// endLine ends the header at a blank line after the last answer's fields, as textproto does
func (s *headerScan) endLine() {
	blank := s.lineLen == 0 || s.lineLen == 1 && s.lineFirst == '\r'
	switch {
	case !s.fields:
		s.final = s.finalCode()
		s.fields = true
	case blank && s.final:
		s.done = true
	case blank:
		// a 1xx answer ended, and the next one starts at the following byte
		s.fields, s.last = false, 0
	}
	s.lineLen, s.phase, s.codeN = 0, 0, 0
}

// statusByte cuts the code from a status line, after the proto's first space and the spaces after
func (s *headerScan) statusByte(c byte) {
	switch {
	case s.phase == 0:
		if c == ' ' {
			s.phase = 1
		}
	case s.phase > 2:
		// the reason phrase after the code changes nothing
	case c == ' ':
		// spaces before the code are trimmed, and the first one after it ends the code
		if s.phase == 2 {
			s.phase = 3
		}
	default:
		s.phase = 2
		if s.codeN < len(s.code) {
			s.code[s.codeN] = c
		}
		if s.codeN <= len(s.code) {
			s.codeN++
		}
	}
}

// finalCode answers whether Go reads no further answer after this one, which is not a 1xx or a 101
func (s *headerScan) finalCode() bool {
	n := s.codeN
	// a code that runs to the line's end loses the carriage return bufio drops before a newline
	if s.phase == 2 && n >= 1 && n <= len(s.code) && s.code[n-1] == '\r' {
		n--
	}
	if n != 3 {
		return false
	}
	code, err := strconv.Atoi(string(s.code[:3]))
	if err != nil || code < 0 {
		return false
	}
	return code < 100 || code > 199 || code == http.StatusSwitchingProtocols
}

// gateConn charges what the transport reads of a gate's answer header to its request
type gateConn struct {
	net.Conn
	t *target
}

func (c *gateConn) Read(p []byte) (int, error) {
	if err := c.t.readFailed(); err != nil {
		return 0, err
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		if cerr := c.t.read(p[:n]); cerr != nil {
			return 0, cerr
		}
	}
	return n, err
}

// hostPort is the gate address the rewrite names and the dial accepts
func (t *target) hostPort() string {
	return netip.AddrPortFrom(t.rt.Addr, GatePort).String()
}

// recheck answers nil while the VM still holds the slot the request was dialed to
func (t *target) recheck(rc RouteClient) error {
	rt, found, err := rc.Lookup(t.id)
	if err != nil {
		return fmt.Errorf("the second lookup: %w", err)
	}
	if !found || rt.ID != t.id || rt.Slot != t.rt.Slot || rt.Addr != t.rt.Addr {
		return fmt.Errorf("left slot %d before its request was sent", t.rt.Slot)
	}
	return nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Go's server keeps a request whose upload it cut short for 500 ms past its handler
	defer dropRequest(r)
	// the gate's answer reaches the edge while the upload waits, as no write takes the body's lock
	_ = http.NewResponseController(w).EnableFullDuplex()
	if err := h.held.mem.full(0); err != nil {
		h.shut(w, r, http.StatusServiceUnavailable, err.Error())
		return
	}
	id, ok := only(r.Header, HeaderVM)
	if !ok || !records.ValidID(id) {
		h.shut(w, r, http.StatusBadGateway, "no such sandbox")
		return
	}
	// the request holds each announced trailer key and the transport writes them again, so few fit
	if !trailersFit(len(r.Trailer), keyBytes(r.Trailer)) {
		h.shut(w, r, http.StatusRequestHeaderFieldsTooLarge, errRequestTrailers.Error())
		return
	}
	// the header is in memory until Go lets go of it, so it is charged before the core is asked
	t := &target{id: id, held: h.held, long: lineBytes(r) > longLine,
		upload: uploadHeld(r.ContentLength)}
	// the kernel's buffers of both connections hold an answer, and an upload, while an end waits
	if err := t.charge(requestCost + downloadCost + t.upload + requestBytes(r)); err != nil {
		h.lines.logf("relay: %s: %v", id, err)
		h.shut(w, r, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer hold(r, t)
	rt, found, err := h.rc.Lookup(id)
	if err != nil {
		h.lines.logf("relay: lookup %s: %v", id, err)
		refuse(w, r, http.StatusBadGateway, "no such sandbox")
		return
	}
	if !found || rt.ID != id || !rt.Addr.Is4() {
		refuse(w, r, http.StatusBadGateway, "no such sandbox")
		return
	}
	if !tokenMatches(r.Header, rt.TokenHash) {
		refuse(w, r, http.StatusForbidden, "the route token does not match")
		return
	}
	if rt.Paused {
		if err := h.rc.Wake(id); err != nil {
			h.lines.logf("relay: wake %s: %v", id, err)
			refuse(w, r, http.StatusBadGateway, "no such sandbox")
			return
		}
	}
	t.rt = rt
	h.proxy.ServeHTTP(flushed{w}, r.WithContext(context.WithValue(r.Context(), targetKey{}, t)))
}

// flushed sends a final answer's header at once, as the proxy flushes only after a body write
type flushed struct{ http.ResponseWriter }

func (f flushed) WriteHeader(code int) {
	f.ResponseWriter.WriteHeader(code)
	// an empty body never flushes, and the proxy's close of an idle upload holds its handler
	if code >= http.StatusOK {
		_ = http.NewResponseController(f.ResponseWriter).Flush()
	}
}

// Unwrap lets the proxy flush and take the connection through a ResponseController
func (f flushed) Unwrap() http.ResponseWriter { return f.ResponseWriter }

// hold keeps a request's charge until Go's server lets go of its connection
func hold(r *http.Request, t *target) {
	t.finish()
	if g, _ := r.Context().Value(connKey{}).(*gatedConn); g != nil {
		g.hold(t)
		return
	}
	// a server that Server did not make says nothing of its connection, so the charge goes now
	t.free()
}

// dropRequest lets go of a request's header and URL as its handler returns
func dropRequest(r *http.Request) {
	r.Header, r.Trailer, r.Host = nil, nil, ""
	// the method stays a cut of the line Go keeps anyway, while the URL may hold copies of it
	r.RequestURI, r.URL = "", &url.URL{}
}

// lineBytes is the length of a request's line, which Go keeps with its connection
func lineBytes(r *http.Request) int {
	return len(r.Method) + len(r.RequestURI) + len(r.Proto) + 2
}

// shut answers a refusal the relay holds no charge for and ends the connection, so Go keeps none
func (h *handler) shut(w http.ResponseWriter, r *http.Request, code int, msg string) {
	if r.ContentLength != 0 {
		// Go would read the unsent upload or wait 500 ms past the handler, keeping the request
		if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
			go answerAndClose(c, h.held, code, msg)
			return
		}
	}
	w.Header().Set("Connection", "close")
	refuse(w, r, code, msg)
}

// answerAndClose writes a refusal on a connection taken from Go and closes it once its peer does
func answerAndClose(c net.Conn, held *budget, code int, msg string) {
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(lingerWait))
	h := http.Header{}
	refusalHeader(h, msg)
	h.Set("Connection", "close")
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", code, http.StatusText(code))
	_ = h.Write(&b)
	b.WriteString("\r\n" + msg + "\n")
	_, err := io.WriteString(c, b.String())
	// the wait holds the connection alone, and only while the relay can hold it
	if err != nil || held.take("", connCost) != nil {
		return
	}
	defer held.give("", connCost)
	raw := c
	if tc, ok := c.(*tls.Conn); ok {
		_ = tc.CloseWrite()
		raw = tc.NetConn()
	}
	// a peer that still sends gets the answer before any reset, as Go's own close wait intends
	_, _ = io.CopyN(io.Discard, raw, maxHeader)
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
	// ReverseProxy drops query parameters it cannot parse, and the app must see the visitor's bytes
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

// requestBytes is about what a request's line, header and trailer keys hold, its target twice
func requestBytes(r *http.Request) int64 {
	n := 2*len(r.RequestURI) + len(r.Method) + len(r.Proto) + len(r.Host)
	for k, vs := range r.Header {
		for _, v := range vs {
			n += len(k) + len(v) + fieldCost
		}
	}
	// Go splits the Trailer value into a map of keys, and the transport writes them in a new line
	for k := range r.Trailer {
		n += 2*len(k) + fieldCost
	}
	return int64(n)
}

// budget counts the bytes requests and their connections hold, relay-wide and for each VM
type budget struct {
	total int64
	perVM int64
	// mem refuses every charge while the relay's memory is past its line, nil for no backstop
	mem  *backstop
	mu   sync.Mutex
	used int64
	byVM map[string]int64
}

func newBudget(total, perVM int64) *budget {
	return &budget{total: total, perVM: perVM, byVM: map[string]int64{}}
}

// take charges n bytes to VM id, or to the relay alone for no id, or answers why it will not
func (b *budget) take(id string, n int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if id != "" && b.byVM[id]+n > b.perVM {
		return errVMFull
	}
	if b.used+n > b.total {
		return errRelayFull
	}
	// the backstop counts each charge since its last reading, so it sees only those the budget took
	if err := b.mem.full(n); err != nil {
		return err
	}
	b.used += n
	if id != "" {
		b.byVM[id] += n
	}
	return nil
}

// give returns n bytes VM id took, or the relay alone for no id
func (b *budget) give(id string, n int64) {
	b.keep(id, n, 0)
}

// keep returns n bytes VM id took but k, which stay charged to the relay alone
func (b *budget) keep(id string, n, k int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= n - k
	if id == "" {
		return
	}
	if left := b.byVM[id] - n; left > 0 {
		b.byVM[id] = left
	} else {
		delete(b.byVM, id)
	}
}

// refusalHeader is the header of each refusal the relay answers itself, which has no Bugnet header
func refusalHeader(h http.Header, msg string) {
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Length", strconv.Itoa(len(msg)+1))
}

// refuse answers the relay's own refusal, which carries no Bugnet header
func refuse(w http.ResponseWriter, r *http.Request, code int, msg string) {
	h := w.Header()
	refusalHeader(h, msg)
	// a body nobody reads ends the connection, as do a long line Go keeps and a refused upgrade
	if r.ContentLength != 0 || lineBytes(r) > longLine || r.Header.Get("Upgrade") != "" {
		h.Set("Connection", "close")
	}
	w.WriteHeader(code)
	_, _ = io.WriteString(w, msg+"\n")
	// the proxy may still wait on the body as it returns, so the edge has its answer now
	_ = http.NewResponseController(w).Flush()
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
	after   func(time.Duration, func())
	write   func(string, ...any)
	mu      sync.Mutex
	start   time.Time
	n       int
	dropped int
}

func newLineLimit(now func() time.Time) *lineLimit {
	return &lineLimit{now: now, write: logf,
		after: func(d time.Duration, f func()) { time.AfterFunc(d, f) }}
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
		if l.dropped == 0 {
			// the window's count is written when it closes, though no later line comes
			l.after(l.start.Add(lineWindow).Sub(t), l.flush)
		}
		l.dropped++
	}
	l.mu.Unlock()
	if dropped > 0 {
		l.write("relay: %d lines about requests were dropped", dropped)
	}
	if pass {
		l.write(format, args...)
	}
}

// flush writes a closed window's dropped count, unless a later line already wrote it
func (l *lineLimit) flush() {
	l.mu.Lock()
	dropped := 0
	if !l.now().Before(l.start.Add(lineWindow)) {
		dropped, l.dropped = l.dropped, 0
	}
	l.mu.Unlock()
	if dropped > 0 {
		l.write("relay: %d lines about requests were dropped", dropped)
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
		ConnState:         connState,
		ConnContext:       connContext,
		ErrorLog:          log.New(logWriter{newLineLimit(time.Now)}, "", 0),
	}
}

// connKey carries a request's connection from the server to its handler
type connKey struct{}

// connContext names the connection to its requests, which hand it their charges as they end
func connContext(ctx context.Context, c net.Conn) context.Context {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	if g, ok := c.(*gatedConn); ok {
		return context.WithValue(ctx, connKey{}, g)
	}
	return ctx
}

// Serve serves srv over TLS on ln, which it wraps so few large headers are read at once
func Serve(srv *http.Server, ln net.Listener) error {
	if err := capListener(ln); err != nil {
		return fmt.Errorf("the relay's listener: %w", err)
	}
	return srv.ServeTLS(listen(ln, bigReads, bigWaits), "", "")
}

// connState moves a connection between reading a header and serving its request
func connState(c net.Conn, s http.ConnState) {
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	g, ok := c.(*gatedConn)
	if !ok {
		// a listener Serve did not wrap would read every header unbounded, so it serves nothing
		if s == http.StateNew {
			_ = c.Close()
		}
		return
	}
	g.state(s)
	g.settle(s)
}

// gatedListener hands out connections that share its slots for big header reads and its waits
type gatedListener struct {
	net.Listener
	slots chan struct{}
	waits chan struct{}
	lines *lineLimit
}

func listen(ln net.Listener, reads, waits int) net.Listener {
	return &gatedListener{Listener: ln, slots: make(chan struct{}, reads),
		waits: make(chan struct{}, waits), lines: newLineLimit(time.Now)}
}

func (l *gatedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		// a request's charge covers its connection's kernel buffers, so one left unbounded is shut
		if err := capEdge(c); err != nil {
			l.lines.logf("relay: a connection from the edge: %v", err)
			_ = c.Close()
			continue
		}
		return &gatedConn{Conn: c, slots: l.slots, waits: l.waits, closed: make(chan struct{}),
			header: true}, nil
	}
}

// gatedConn counts what a header read takes and waits for a slot once it passes bigHeader
type gatedConn struct {
	net.Conn
	slots    chan struct{}
	waits    chan struct{}
	closed   chan struct{}
	once     sync.Once
	mu       sync.Mutex
	header   bool
	read     int
	held     bool
	gone     bool
	failed   error
	deadline time.Time
	// req is the request whose handler returned, charged until Go's server lets go of it
	req *target
	// idle is what the connection holds of budget between requests
	idle     int64
	budget   *budget
	hijacked bool
}

// hold takes a request as its handler returns, and gives its charge back once Go has let go
func (c *gatedConn) hold(t *target) {
	c.mu.Lock()
	if c.hijacked || c.gone {
		// Go keeps nothing of a taken or closed connection once the handler returns
		c.mu.Unlock()
		t.free()
		return
	}
	prev := c.req
	c.req, c.budget = t, t.held
	c.mu.Unlock()
	if prev != nil {
		prev.free()
	}
}

// settle gives back the charges the server no longer needs as the connection moves to s
func (c *gatedConn) settle(s http.ConnState) {
	if s == http.StateNew {
		return
	}
	c.mu.Lock()
	req, idle, held := c.req, c.idle, c.budget
	c.req, c.idle = nil, 0
	c.hijacked = c.hijacked || s == http.StateHijacked
	c.mu.Unlock()
	if idle > 0 {
		held.give("", idle)
	}
	if req == nil {
		return
	}
	if s != http.StateIdle {
		req.free()
		return
	}
	// Go keeps the connection and its last line while it idles, and the kernel its last answer
	k := req.idle(idleCost)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gone {
		held.give("", k)
		return
	}
	c.idle = k
}

func (c *gatedConn) Read(p []byte) (int, error) {
	if err := c.wait(); err != nil {
		return 0, err
	}
	n, err := c.Conn.Read(p)
	c.mu.Lock()
	if c.header {
		c.read += n
	}
	c.mu.Unlock()
	return n, err
}

// Write sends nothing once a header read failed, as the server would answer the cut line 400
func (c *gatedConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	failed := c.failed
	c.mu.Unlock()
	if failed != nil {
		return 0, failed
	}
	return c.Conn.Write(p)
}

// wait takes a slot for a header past bigHeader, and every read after a failed wait fails alike
func (c *gatedConn) wait() error {
	c.mu.Lock()
	need := c.failed == nil && c.header && !c.held && c.read > bigHeader
	deadline, failed := c.deadline, c.failed
	c.mu.Unlock()
	if !need {
		// bufio hides an error that comes with buffered bytes, so a failed header must stay failed
		return failed
	}
	err := c.take(deadline)
	if err != nil {
		c.mu.Lock()
		c.failed = err
		c.mu.Unlock()
	}
	return err
}

// take waits for a slot until the read deadline the server set, among few others that wait
func (c *gatedConn) take(deadline time.Time) error {
	select {
	case c.slots <- struct{}{}:
		return c.keep()
	default:
	}
	// a waiting connection holds its header so far, so few may wait and the rest end at once
	select {
	case c.waits <- struct{}{}:
		defer func() { <-c.waits }()
	default:
		return readsFull{}
	}
	var expired <-chan time.Time
	if !deadline.IsZero() {
		tm := time.NewTimer(time.Until(deadline))
		defer tm.Stop()
		expired = tm.C
	}
	select {
	case c.slots <- struct{}{}:
		return c.keep()
	case <-expired:
		return os.ErrDeadlineExceeded
	case <-c.closed:
		return net.ErrClosed
	}
}

// keep holds the slot take took, unless the connection closed meanwhile
func (c *gatedConn) keep() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gone {
		<-c.slots
		return net.ErrClosed
	}
	c.held = true
	return nil
}

// state starts a header read on a new or idle connection and ends it once the server has a request
func (c *gatedConn) state(s http.ConnState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.header = s == http.StateNew || s == http.StateIdle
	c.read = 0
	c.release()
}

// release gives back the connection's slot, with c.mu held
func (c *gatedConn) release() {
	if c.held {
		c.held = false
		<-c.slots
	}
}

func (c *gatedConn) SetDeadline(t time.Time) error {
	c.setDeadline(t)
	return c.Conn.SetDeadline(t)
}

func (c *gatedConn) SetReadDeadline(t time.Time) error {
	c.setDeadline(t)
	return c.Conn.SetReadDeadline(t)
}

func (c *gatedConn) setDeadline(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
}

func (c *gatedConn) Close() error {
	c.mu.Lock()
	c.gone = true
	c.release()
	req, idle, held := c.req, c.idle, c.budget
	c.req, c.idle = nil, 0
	c.mu.Unlock()
	if idle > 0 {
		held.give("", idle)
	}
	if req != nil {
		req.free()
	}
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}
