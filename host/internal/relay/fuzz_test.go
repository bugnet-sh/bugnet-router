package relay

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// pipeGate answers each dial with the bytes the fuzzer chose, once the request has arrived
type pipeGate struct {
	mu     sync.Mutex
	answer []byte
}

func (g *pipeGate) set(b []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.answer = b
}

func (g *pipeGate) dial(_ context.Context, _ netip.Addr) (net.Conn, error) {
	g.mu.Lock()
	answer := g.answer
	g.mu.Unlock()
	relaySide, gateSide := net.Pipe()
	go func() {
		defer func() { _ = gateSide.Close() }()
		_ = gateSide.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(gateSide)
		for {
			line, err := br.ReadString('\n')
			if err != nil || line == "\r\n" {
				break
			}
		}
		_, _ = gateSide.Write(answer)
	}()
	return relaySide, nil
}

func FuzzGateAnswer(f *testing.F) {
	big := strings.Repeat("a", 300<<10)
	for _, s := range []string{
		"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
		"HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nTransfer-Encoding: chunked\r\n\r\n" +
			"5\r\nhello\r\n0\r\n\r\n",
		"",
		"\r\n",
		"garbage\r\n\r\n",
		"HTTP/1.1 999999999999 X\r\n\r\n",
		"HTTP/1.1 -1 X\r\n\r\n",
		"HTTP/1.1 20 OK\r\n\r\n",
		"HTTP/1.1 000 X\r\n\r\n",
		"HTTP/1.0 099 X\r\nContent-Length: 0\r\n\r\n",
		"HTTP/9.9 200 OK\r\n\r\n",
		"HTTP/1.1 200\r\n\r\n",
		"HTTP/1.1 200 OK\r\nX: " + big + "\r\n\r\n",
		"HTTP/1.1 200 OK\r\n" + strings.Repeat("Bugnet-H: v\r\n", 30000) + "\r\n",
		"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc",
		"HTTP/1.1 200 OK\r\nContent-Length: -5\r\n\r\n",
		"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab",
		"HTTP/1.1 200 OK\r\nContent-Length: 99999999999999999999\r\n\r\n",
		"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
		"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\n",
		"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
		"HTTP/1.1 200 OK\r\nTrailer: X\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX: " + big +
			"\r\n\r\n",
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
		strings.Repeat("HTTP/1.1 100 Continue\r\n\r\n", 10) + "HTTP/1.1 200 OK\r\n\r\n",
		"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n",
		"HTTP/1.1 200 OK\r\nBad Header Line\r\n\r\n",
		"HTTP/1.1 200 OK\r\n\x00: \x00\r\n\r\n",
		"HTTP/1.1 200 OK\r\n: empty name\r\n\r\n",
		"HTTP/1.1 200 OK\r\nX: a\r\n folded\r\n\r\n",
		"HTTP/1.1 204 No Content\r\nContent-Length: 5\r\n\r\nhello",
		"HTTP/1.1 304 Not Modified\r\nTransfer-Encoding: chunked\r\n\r\n",
		"HTTP/1.1 200 OK\n\nbare newlines",
		"HTTP/1.1 200 OK\r\nConnection: Bugnet-Gate-Response, close\r\n" +
			"Bugnet-Gate-Response: 1\r\n\r\n",
	} {
		f.Add([]byte(s))
	}
	gate := &pipeGate{}
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	tok, hash := mint(f)
	rc.routes[vmA] = routes.Route{ID: vmA, Slot: 3, Addr: gA, Port: 29417, TokenHash: hash}
	h := Handler(rc, gate.dial)

	// the handler runs in process, so no input costs a port, and each panic is its own input's
	f.Fuzz(func(t *testing.T, answer []byte) {
		gate.set(answer)
		q := httptest.NewRequest(http.MethodGet, "https://h1.hosts.bugnet.sh/", nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tok)
		rec := httptest.NewRecorder()
		finished := make(chan any, 1)
		go func() {
			defer func() { finished <- recover() }()
			h.ServeHTTP(rec, q)
		}()
		var p any
		select {
		case p = <-finished:
		case <-time.After(10 * time.Second):
			t.Fatalf("the relay hung on the answer %q", answer)
		}
		// net/http ends a response the gate cut short with this abort, and lives on
		if p != nil && p != http.ErrAbortHandler {
			t.Fatalf("the relay panicked on %q: %v", answer, p)
		}
		if _, perr := http.ReadResponse(bufio.NewReader(bytes.NewReader(answer)), q); perr != nil {
			if p != nil || rec.Code != http.StatusBadGateway ||
				rec.Header().Get("Bugnet-Gate-Response") != "" {
				t.Errorf("an answer the parser refuses (%v) reached the client as %d %v", perr,
					rec.Code, rec.Header())
			}
		}
	})
}
