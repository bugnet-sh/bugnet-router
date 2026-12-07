package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestGateCloseOptions(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	for _, stream := range []bool{false, true} {
		c, err := net.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		tc := c.(*net.TCPConn)
		if err := lingerGate(tc, stream); err != nil {
			t.Fatal(err)
		}
		raw := rawTCP(t, c)
		var l *unix.Linger
		var lerr error
		if err := raw.Control(func(fd uintptr) {
			l, lerr = unix.GetsockoptLinger(int(fd), unix.SOL_SOCKET, unix.SO_LINGER)
		}); err != nil || lerr != nil {
			t.Fatal(err, lerr)
		}
		wait := sockOpt(t, raw, unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
		if stream && (l.Onoff != 0 || wait != int(streamCloseWait.Milliseconds())) {
			t.Errorf("a stream's gate closes with linger %+v and a user timeout of %d ms, want "+
				"a graceful close bounded by %v", *l, wait, streamCloseWait)
		}
		if !stream && (l.Onoff != 1 || l.Linger != 0) {
			t.Errorf("a request's gate closes with linger %+v, want a reset", *l)
		}
	}
}

// finWait1 counts the sockets in FIN_WAIT1 whose far end is port, gate sockets the relay closed
func finWait1(t *testing.T, port int) int {
	t.Helper()
	n := 0
	for _, f := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(b), "\n")[1:] {
			fs := strings.Fields(line)
			if len(fs) < 4 {
				continue
			}
			_, rp, ok := strings.Cut(fs[2], ":")
			p, err := strconv.ParseUint(rp, 16, 16)
			if ok && err == nil && int(p) == port && fs[3] == "04" {
				n++
			}
		}
	}
	return n
}

// slowGate answers each request's header at once and reads nothing more until read closes
type slowGate struct {
	addr  string
	port  int
	read  chan struct{}
	conns *conns
	// got carries what each connection read once let read, and how its read ended
	got chan gateRead
}

type gateRead struct {
	n   int
	err error
}

func newSlowGate(t *testing.T, answer string) *slowGate {
	// a small receive buffer leaves what the relay sends past it queued at the relay
	lc := net.ListenConfig{Control: func(_, _ string, raw syscall.RawConn) error {
		return setBuffers(raw, 4<<10, 0)
	}}
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &slowGate{addr: ln.Addr().String(), port: ln.Addr().(*net.TCPAddr).Port,
		read: make(chan struct{}), conns: &conns{}, got: make(chan gateRead, 16)}
	t.Cleanup(func() {
		_ = ln.Close()
		for _, c := range g.conns.all() {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			g.conns.add(c)
			go func() {
				var head []byte
				b := make([]byte, 1)
				for !bytes.HasSuffix(head, []byte("\r\n\r\n")) {
					if _, err := c.Read(b); err != nil {
						return
					}
					head = append(head, b[0])
				}
				if _, err := io.WriteString(c, answer); err != nil {
					return
				}
				<-g.read
				_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
				n, err := io.Copy(io.Discard, c)
				g.got <- gateRead{int(n), err}
			}()
		}
	}()
	return g
}

// TestClosedGateKeepsNoUpload is the orphan shape, a gate that answers at once and reads nothing
func TestClosedGateKeepsNoUpload(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	g := newSlowGate(t, "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Length: 0\r\n\r\n")
	dialed := &conns{}
	held := newBudget(heldBudget, vmBudget)
	addr, cfg := relayConfig(t, newHandler(rc, tcpGate(g.addr, dialed), held))
	const n = 8
	for range n {
		c, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if _, err := io.WriteString(c, "POST /up HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
			"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+tokA+
			"\r\nContent-Length: 100000000\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		go func() {
			buf := make([]byte, 64<<10)
			for {
				if _, err := c.Write(buf); err != nil {
					return
				}
			}
		}()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("the gate's early answer gave %v (%v)", resp, err)
		}
	}
	waitFor(t, "the requests to end", func() bool { return held.usedNow() == 0 })
	if len(dialed.all()) != n {
		t.Fatalf("%d requests dialed %d gate connections", n, len(dialed.all()))
	}
	// a graceful close would leave each socket queuing its upload behind a zero window for minutes
	start := time.Now()
	for finWait1(t, g.port) > 0 {
		if time.Since(start) > 2*time.Second {
			t.Fatalf("%d gate sockets the relay closed still queue their uploads after %v",
				finWait1(t, g.port), time.Since(start))
		}
		time.Sleep(10 * time.Millisecond)
	}
	// the gate learns of the end as a reset, once it reads what it took before it
	close(g.read)
	for range n {
		if r := <-g.got; !errors.Is(r.err, syscall.ECONNRESET) {
			t.Errorf("the gate read %d bytes and then %v, want a reset", r.n, r.err)
		}
	}
}

// TestStreamCloseDeliversItsLastFrame closes a WebSocket from the edge while its gate reads nothing
func TestStreamCloseDeliversItsLastFrame(t *testing.T) {
	ws := "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
	// the frame fits the relay's send buffer, so the relay closes with most of it queued
	frame := bytes.Repeat([]byte("f"), 32<<10)
	closeWS := func(t *testing.T) (*slowGate, time.Time) {
		rc, tokA, _ := twoVMs(t)
		g := newSlowGate(t, ws)
		held := newBudget(heldBudget, vmBudget)
		addr, cfg := relayConfig(t, newHandler(rc, tcpGate(g.addr, &conns{}), held))
		c, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if _, err := io.WriteString(c, "GET /ws HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
			"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+tokA+"\r\nConnection: Upgrade\r\n"+
			"Upgrade: websocket\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("the upgrade gave %v (%v)", resp, err)
		}
		if _, err := c.Write(frame); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		// the request lets go of its charge once the relay closed both sides
		waitFor(t, "the stream to end", func() bool { return held.usedNow() == 0 })
		closed := time.Now()
		if n := finWait1(t, g.port); n != 1 {
			t.Fatalf("%d closed gate sockets queue the last frame, want 1", n)
		}
		return g, closed
	}
	t.Run("a gate that reads gets it", func(t *testing.T) {
		g, _ := closeWS(t)
		time.Sleep(200 * time.Millisecond)
		close(g.read)
		if r := <-g.got; r.n != len(frame) || r.err != nil {
			t.Errorf("the gate read %d bytes and then %v, want %d and the end", r.n, r.err,
				len(frame))
		}
	})
	t.Run("a gate that never reads lets go", func(t *testing.T) {
		if testing.Short() {
			t.Skip("waits the 10 s a closed stream's gate socket may keep its last bytes")
		}
		g, closed := closeWS(t)
		for finWait1(t, g.port) > 0 {
			if time.Since(closed) > streamCloseWait+5*time.Second {
				t.Fatalf("the closed gate socket still queues the last frame after %v",
					time.Since(closed))
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Logf("the closed gate socket let go after %v", time.Since(closed).Round(time.Millisecond))
	})
}

// TestStreamCloseResetsATricklingGate closes a WebSocket whose gate takes 2 KiB every 3 s
func TestStreamCloseResetsATricklingGate(t *testing.T) {
	if testing.Short() {
		t.Skip("waits the 10 s a closed stream's gate socket may keep its last bytes")
	}
	// each window the gate opens would restart the user timeout, so the drain alone bounds it
	lc := net.ListenConfig{Control: func(_, _ string, raw syscall.RawConn) error {
		return setBuffers(raw, 2<<10, 0)
	}}
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := ln.Addr().(*net.TCPAddr).Port
	got := make(chan gateRead, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		head := bufio.NewReader(c)
		for {
			l, err := head.ReadString('\n')
			if err != nil {
				return
			}
			if l == "\r\n" {
				break
			}
		}
		if _, err := io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\n"+
			"Connection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
			return
		}
		n := 0
		buf := make([]byte, 2<<10)
		for {
			time.Sleep(3 * time.Second)
			k, err := io.ReadFull(head, buf)
			n += k
			if err != nil {
				got <- gateRead{n, err}
				return
			}
		}
	}()
	rc, tokA, _ := twoVMs(t)
	held := newBudget(heldBudget, vmBudget)
	addr, cfg := relayConfig(t, newHandler(rc, tcpGate(ln.Addr().String(), &conns{}), held))
	c, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := io.WriteString(c, "GET /ws HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
		"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+tokA+"\r\nConnection: Upgrade\r\n"+
		"Upgrade: websocket\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the upgrade gave %v (%v)", resp, err)
	}
	frame := bytes.Repeat([]byte("f"), 32<<10)
	if _, err := c.Write(frame); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	waitFor(t, "the stream to end", func() bool { return held.usedNow() == 0 })
	closed := time.Now()
	if n := finWait1(t, port); n != 1 {
		t.Fatalf("%d closed gate sockets queue the last frame, want 1", n)
	}
	for finWait1(t, port) > 0 {
		if time.Since(closed) > streamCloseWait+2*time.Second {
			t.Fatalf("the closed gate socket still queues the last frame after %v",
				time.Since(closed))
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("the closed gate socket let go after %v", time.Since(closed).Round(time.Millisecond))
	select {
	case r := <-got:
		if !errors.Is(r.err, syscall.ECONNRESET) || r.n >= len(frame) {
			t.Errorf("the trickling gate read %d bytes and then %v, want part and a reset", r.n,
				r.err)
		}
	case <-time.After(10 * time.Second):
		t.Error("the trickling gate never learned of the end")
	}
}
