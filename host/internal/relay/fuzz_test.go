package relay

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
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

// goHeaderEnd is where the last answer Go's transport reads starts, and where its header ends
func goHeaderEnd(data []byte) (start, end int, err error) {
	r := bytes.NewReader(data)
	br := bufio.NewReader(r)
	for {
		start = len(data) - r.Len() - br.Buffered()
		res, err := http.ReadResponse(br, nil)
		if err != nil {
			return 0, 0, err
		}
		if res.StatusCode < 100 || res.StatusCode > 199 ||
			res.StatusCode == http.StatusSwitchingProtocols {
			return start, len(data) - r.Len() - br.Buffered(), nil
		}
	}
}

// checkScan feeds data to a headerScan in pieces of each size and holds it to Go's own parse
func checkScan(t *testing.T, data []byte) {
	t.Helper()
	goStart, goEnd, goErr := goHeaderEnd(data)
	for _, step := range []int{1, 2, 3, 7, 4096, len(data) + 1} {
		var s headerScan
		end, lines, commas := 0, 0, 0
		for rest := data; len(rest) > 0 && !s.done; {
			k := min(step, len(rest))
			n, l, c := s.feed(rest[:k])
			end, lines, commas = end+n, lines+l, commas+c
			rest = rest[k:]
		}
		// where Go parses the header the scan ends with it, so no line of it goes uncharged
		if goErr == nil && (!s.done || end != goEnd) {
			t.Fatalf("in pieces of %d the scan ended at %d (done %v), Go's header at %d: %q",
				step, end, s.done, goEnd, data)
		}
		// the final answer's bytes are those Go reads after its last 1xx, which it lets go
		if goErr == nil && s.last != goEnd-goStart {
			t.Fatalf("in pieces of %d the scan's last answer is %d bytes, Go's %d: %q", step,
				s.last, goEnd-goStart, data)
		}
		// where the scan ends, Go reads no further header, though it may refuse what it read
		if _, _, err := goHeaderEnd(data[:end]); s.done &&
			(errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
			t.Fatalf("in pieces of %d the scan ended at %d, where Go reads on: %q", step, end,
				data)
		}
		if n := bytes.Count(data[:end], []byte{'\n'}); lines != n {
			t.Fatalf("in pieces of %d the scan counted %d lines of %d: %q", step, lines, n, data)
		}
		if n := bytes.Count(data[:end], []byte{','}); commas != n {
			t.Fatalf("in pieces of %d the scan counted %d commas of %d: %q", step, commas, n, data)
		}
	}
}

// scanSeeds are answers whose header ends where only a parse of each status line can tell
var scanSeeds = []string{
	"HTTP/1.1 200 OK\r\nA: b, c\r\n\r\nbody\n\n\n,,,",
	"HTTP/1.1 200 OK\n\nbare newlines\n\n",
	"HTTP/1.1 103 Early Hints\r\nLink: </a>, </b>\r\n\r\nHTTP/1.1 200 OK\r\nX: a\r\n\r\n,\n",
	strings.Repeat("HTTP/1.1 100 Continue\r\n\r\n", 3) + "HTTP/1.1 204 No Content\r\n\r\n\r\n",
	"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n\n\n",
	"HTTP/1.1    200   OK\r\n\r\n\n",
	"HTTP/1.1 200\r\n\r\n\n",
	"HTTP/1.1 199\r\n\r\nHTTP/1.1 200\r\n\r\n\n",
	"HTTP/1.1 +20 X\r\n\r\n\n",
	"HTTP/1.1 -20 X\r\n\r\n\n",
	"HTTP/1.1 1000 X\r\n\r\n\n",
	"HTTP/1.1 20\r\r\n\r\n\n",
	"HTTP/1.1 200\r\r\n\r\n\n",
	"HTTP/1.1 2\r0\r\n\r\n\n",
	"HTTP/1.1 200 OK\r\nX: a\r\n \r\n\r\nbody\n",
	"HTTP/1.1 200 OK\r\nX: a\r\n\r\r\n\r\n\n",
	"HTTP/1.1 103 X\r\nContent-Length: 3\r\n\r\nHTTP/1.1 200 OK\r\n\r\n\n",
	"HTTP/1.1 200 OK\r\nTrailer: A, B, C\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nA: ,\r\n\r\n",
	"\r\nHTTP/1.1 200 OK\r\n\r\n",
	"HTTP/1.1\r\n\r\n",
	"HTTP/1.1 200 OK\r\n",
	"",
}

func FuzzHeaderScan(f *testing.F) {
	for _, s := range scanSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) { checkScan(t, data) })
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
		"HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nTrailer: Grpc-Status, Grpc-Message\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nGrpc-Status: 0\r\n\r\n",
		"HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nTrailer: " + trailerKeys(17) + "\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"HTTP/1.1 200 OK\r\nTrailer: " + strings.Repeat(",", 50000) + "a\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"HTTP/1.1 200 OK\r\nTrailer: " + strings.Repeat(",", 50000) + "\fa\r\n" +
			"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 200 OK\r\nTrailer: " +
			trailerKeys(17) + "\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"HTTP/1.1 200 OK\r\nTrailer: " + strings.Join(twoKeys(maxTrailerKeyBytes+1), ", ") +
			"\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
	} {
		f.Add([]byte(s))
	}
	gate := &pipeGate{}
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	tok, hash := mint(f)
	rc.routes[vmA] = routes.Route{ID: vmA, Slot: 3, Addr: gA, Port: 29417, TokenHash: hash}
	h := newHandler(rc, gate.dial, newBudget(heldBudget, vmBudget))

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
			h.ServeHTTP(finalRecorder{rec}, q)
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
		// the relay may refuse for its share an answer the parser would refuse, before the parse
		res, perr := finalAnswer(answer, q)
		if perr != nil {
			if p != nil || !ownRefusal(rec) {
				t.Errorf("an answer the parser refuses (%v) reached the client as %d %v", perr,
					rec.Code, rec.Header())
			}
			return
		}
		keys, size := len(res.Trailer), 0
		for k := range res.Trailer {
			size += len(k)
		}
		over := keys > maxTrailerKeys || size > maxTrailerKeyBytes
		if res.StatusCode >= 200 && over && !ownRefusal(rec) {
			t.Errorf("an answer of %d trailer keys of %d bytes reached the client as %d %v",
				keys, size, rec.Code, rec.Header())
		}
	})
}

// finalRecorder records the relay's last answer, as the proxy writes each 1xx before it
type finalRecorder struct{ *httptest.ResponseRecorder }

func (r finalRecorder) WriteHeader(code int) {
	if code < 100 || code > 199 || code == http.StatusSwitchingProtocols {
		r.ResponseRecorder.WriteHeader(code)
	}
}

// finalAnswer parses data as the transport does, past every 1xx but 101
func finalAnswer(data []byte, q *http.Request) (*http.Response, error) {
	br := bufio.NewReader(bytes.NewReader(data))
	for {
		res, err := http.ReadResponse(br, q)
		if err != nil || res.StatusCode < 100 || res.StatusCode > 199 ||
			res.StatusCode == http.StatusSwitchingProtocols {
			return res, err
		}
	}
}

// ownRefusal says whether the relay answered its own 502 or a full share's 503, unmarked
func ownRefusal(rec *httptest.ResponseRecorder) bool {
	if rec.Header().Get("Bugnet-Gate-Response") != "" {
		return false
	}
	switch body := rec.Body.String(); rec.Code {
	case http.StatusBadGateway:
		return true
	case http.StatusServiceUnavailable:
		return body == errVMFull.Error()+"\n" || body == errRelayFull.Error()+"\n"
	}
	return false
}

// trailerKeys is a Trailer value announcing n keys
func trailerKeys(n int) string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "K" + strconv.Itoa(i)
	}
	return strings.Join(keys, ", ")
}

// twoKeys is two canonical trailer keys of n bytes together
func twoKeys(n int) []string {
	return []string{"X-A" + strings.Repeat("a", n/2-3), "X-B" + strings.Repeat("b", n-n/2-3)}
}
