package relay

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// sockOpt reads one integer socket option of a socket
func sockOpt(t *testing.T, raw syscall.RawConn, level, opt int) int {
	t.Helper()
	var v int
	var gerr error
	if err := raw.Control(func(fd uintptr) {
		v, gerr = unix.GetsockoptInt(int(fd), level, opt)
	}); err != nil || gerr != nil {
		t.Fatalf("reading option %d: %v %v", opt, err, gerr)
	}
	return v
}

// buffer is what a socket reports for a buffer of n bytes, which Linux doubles
func buffer(n int) int {
	if runtime.GOOS == "linux" {
		return 2 * n
	}
	return n
}

// rawTCP is the TCP connection under a connection the relay served or dialed
func rawTCP(t *testing.T, c net.Conn) syscall.RawConn {
	t.Helper()
	if tc, ok := c.(*tls.Conn); ok {
		c = tc.NetConn()
	}
	if g, ok := c.(*gatedConn); ok {
		c = g.Conn
	}
	tc, ok := c.(*net.TCPConn)
	if !ok {
		t.Fatalf("%T is no TCP connection", c)
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// conns keeps the connections a test's relay accepted or dialed
type conns struct {
	mu   sync.Mutex
	list []net.Conn
}

func (k *conns) add(c net.Conn) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.list = append(k.list, c)
}

func (k *conns) all() []net.Conn {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]net.Conn(nil), k.list...)
}

// servedRelay serves h through Server and Serve on a loopback port, keeping what it accepts
func servedRelay(t *testing.T, h http.Handler) (net.Listener, *conns, *tls.Config) {
	t.Helper()
	dir := t.TempDir()
	chain, key, leaf := testPair(t, 7)
	writePair(t, dir, chain, key)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	edge := &conns{}
	srv := Server(h, CertSource(dir))
	named := srv.ConnContext
	srv.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		edge.add(c)
		return named(ctx, c)
	}
	go func() { _ = Serve(srv, ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return ln, edge, &tls.Config{RootCAs: pool, ServerName: "h1.hosts.bugnet.sh"}
}

// tcpGate dials every slot's gate at addr, keeping what it dials
func tcpGate(addr string, gate *conns) Dialer {
	return func(ctx context.Context, _ netip.Addr) (net.Conn, error) {
		var d net.Dialer
		c, err := d.DialContext(ctx, "tcp4", addr)
		if err == nil {
			gate.add(c)
		}
		return c, err
	}
}

func TestRelayFixesItsSocketBuffers(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	g := newHeldGate()
	gate := httptest.NewServer(g)
	t.Cleanup(gate.Close)
	t.Cleanup(g.open)
	dialed := &conns{}
	ln, edge, cfg := servedRelay(t, newHandler(rc, tcpGate(gate.Listener.Addr().String(), dialed),
		newBudget(1<<30, 1<<30)))
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	t.Cleanup(client.CloseIdleConnections)
	q, _ := http.NewRequest(http.MethodGet, "https://"+ln.Addr().String()+"/x", nil)
	q.Header.Set(HeaderVM, vmA)
	q.Header.Set(HeaderToken, tokA)
	done := make(chan int, 1)
	go func() {
		resp, err := client.Do(q)
		if err != nil {
			done <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		done <- resp.StatusCode
	}()
	// the gate connection lives as long as its request, so the gate holds the request meanwhile
	waitFor(t, "the request at the gate", func() bool { return g.count(vmA) == 1 })
	if len(edge.all()) != 1 || len(dialed.all()) != 1 {
		t.Fatalf("a request came over %d edge and %d gate connections", len(edge.all()),
			len(dialed.all()))
	}
	lraw, err := ln.(*net.TCPListener).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	e, gr := rawTCP(t, edge.all()[0]), rawTCP(t, dialed.all()[0])
	for _, c := range []struct {
		what      string
		raw       syscall.RawConn
		level, op int
		want      int
		// linux marks the rows macOS cannot show, as it grows a receive buffer it was given
		linux bool
	}{
		{"the listener's receive buffer", lraw, unix.SOL_SOCKET, unix.SO_RCVBUF,
			buffer(edgeReadBuffer), true},
		{"the edge connection's receive buffer", e, unix.SOL_SOCKET, unix.SO_RCVBUF,
			buffer(edgeReadBuffer), true},
		{"the edge connection's unsent bytes", e, unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT,
			edgeUnsent, false},
		{"the gate connection's receive buffer", gr, unix.SOL_SOCKET, unix.SO_RCVBUF,
			buffer(gateBuffer), true},
		{"the gate connection's send buffer", gr, unix.SOL_SOCKET, unix.SO_SNDBUF,
			buffer(gateBuffer), false},
	} {
		if c.linux && runtime.GOOS != "linux" {
			continue
		}
		if got := sockOpt(t, c.raw, c.level, c.op); got != c.want {
			t.Errorf("%s is %d, want %d", c.what, got, c.want)
		}
	}
	g.open()
	if code := <-done; code != http.StatusOK {
		t.Errorf("the request gave %d", code)
	}
}

// heldShare is what VM id holds of a budget now
func heldShare(b *budget, id string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.byVM[id]
}

func TestRequestChargesItsSockets(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	head := "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + vmA + "\r\nBugnet-Route-Token: " + tokA +
		"\r\n"
	ws := "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
	for _, c := range []struct {
		name, req, answer string
		// sockets is what the charge holds for the kernel's buffers
		sockets int64
	}{
		{name: "no body", req: "GET /x HTTP/1.1\r\n" + head + "\r\n", sockets: downloadCost},
		{name: "a short body", req: "POST /x HTTP/1.1\r\n" + head + "Content-Length: 100\r\n\r\n",
			sockets: downloadCost + 4*100 + 16<<10},
		{name: "a long body", req: "POST /x HTTP/1.1\r\n" + head +
			"Content-Length: 100000000\r\n\r\n", sockets: downloadCost + uploadCost},
		{name: "a body by chunks", req: "POST /x HTTP/1.1\r\n" + head +
			"Transfer-Encoding: chunked\r\n\r\n", sockets: downloadCost + uploadCost},
		{name: "an upgrade", req: "GET /ws HTTP/1.1\r\n" + head + "Connection: Upgrade\r\n" +
			"Upgrade: websocket\r\n\r\n", answer: ws, sockets: downloadCost + uploadCost},
	} {
		t.Run(c.name, func(t *testing.T) {
			parsed, err := http.ReadRequest(bufio.NewReader(strings.NewReader(c.req)))
			if err != nil {
				t.Fatal(err)
			}
			g := newScriptGate(t, c.answer)
			g.release = make(chan struct{})
			held := newBudget(1<<30, 1<<30)
			addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
			conn, err := tls.Dial("tcp", addr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			if _, err := io.WriteString(conn, c.req); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the request at the gate", func() bool { return g.heads.Load() == 1 })
			want := requestCost + requestBytes(parsed) + c.sockets
			if c.answer != "" {
				// the upload is charged with the answer that turns the connection into a stream
				want -= uploadCost
			}
			if got := heldShare(held, vmA); got != want {
				t.Errorf("a request at the gate holds %d, want %d", got, want)
			}
			if c.answer == "" {
				return
			}
			close(g.release)
			line, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil || line != "HTTP/1.1 101 Switching Protocols\r\n" {
				t.Fatalf("the upgrade gave %q (%v)", line, err)
			}
			kept := int64(len(c.answer) + fieldCost*strings.Count(c.answer, "\n"))
			if got := heldShare(held, vmA); got != want+uploadCost+kept {
				t.Errorf("an upgraded connection holds %d, want %d", got, want+uploadCost+kept)
			}
		})
	}
}

func TestRefusedUpgradeEndsItsConnection(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	g := newScriptGate(t, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n"+
		"Upgrade: websocket\r\n\r\n")
	// the share takes the request and its answer, not the upload an upgrade lets in
	held := newBudget(1<<30, requestCost+downloadCost+64<<10)
	addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
	conn, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
		"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+tokA+"\r\nConnection: Upgrade\r\n"+
		"Upgrade: websocket\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	// a client may write to a connection it asked to upgrade, which Go would read as a header
	if resp.StatusCode != http.StatusServiceUnavailable || string(b) != errVMFull.Error()+"\n" ||
		!resp.Close || resp.Header.Get("Bugnet-Gate-Response") != "" {
		t.Errorf("a refused upgrade gave %d %q, closing %v, %v", resp.StatusCode, b, resp.Close,
			resp.Header)
	}
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
}

func TestGateCloseOptionsThatFailWriteALine(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	t.Cleanup(func() { logf = func(string, ...any) {} })
	// a fresh limit, as earlier runs in the process may have taken its window's lines
	old := closeLines
	closeLines = newCloseLines()
	t.Cleanup(func() { closeLines = old })
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	shapes := []bool{false}
	// only Linux has the user timeout a stream's close sets
	if runtime.GOOS == "linux" {
		shapes = append(shapes, true)
	}
	for _, stream := range shapes {
		c, err := net.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		// a socket closed under the relay refuses every option, as a sandbox forbidding them would
		_ = c.Close()
		_ = endGate(c, stream)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(lines) != len(shapes) {
		t.Fatalf("%d closes whose options failed wrote %q, want a line each", len(shapes), lines)
	}
	for _, l := range lines {
		if !strings.HasPrefix(l, "relay: a gate socket's close options: ") {
			t.Errorf("a failed close option wrote %q", l)
		}
	}
}

func TestCloseLinesCountGateSockets(t *testing.T) {
	var lines []string
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	clk := &clock{now: time.Unix(1000, 0)}
	l := newCloseLines()
	l.now = clk.Now
	l.after = func(time.Duration, func()) {}
	for i := range lineBurst + 2 {
		l.logf("line %d", i)
	}
	clk.add(lineWindow)
	l.logf("next")
	want := []string{"relay: 2 lines about gate sockets were dropped", "next"}
	if len(lines) != lineBurst+2 || !slices.Equal(lines[lineBurst:], want) {
		t.Errorf("the next window wrote %q, want %q", lines[min(len(lines), lineBurst):], want)
	}
}
