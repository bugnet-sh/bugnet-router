package relay

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// charged makes a request of VM id that holds n of b, as a handler that is running
func charged(t *testing.T, b *budget, id string, n int64) *target {
	t.Helper()
	tg := &target{id: id, held: b}
	if err := tg.charge(n); err != nil {
		t.Fatalf("charging %d for %s: %v", n, id, err)
	}
	return tg
}

// endedFor answers which of the requests the relay ended for room
func endedFor(ts ...*target) []*target {
	var out []*target
	for _, tg := range ts {
		tg.mu.Lock()
		if errors.Is(tg.failed, errEnded) {
			out = append(out, tg)
		}
		tg.mu.Unlock()
	}
	return out
}

func TestFairShares(t *testing.T) {
	var lines []string
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	b := newBudget(12, 9)
	a1, a2, a3 := charged(t, b, vmA, 3), charged(t, b, vmA, 3), charged(t, b, vmA, 3)
	b1 := charged(t, b, vmB, 3)
	all := []*target{a1, a2, a3, b1}
	// three VMs hold charges with c, so each fair share is 4, and a holds 9 of the relay's 12
	const vmC = "vm-cccccccccccccccccccc"
	c1 := &target{id: vmC, held: b}
	if err := c1.charge(2); err != nil {
		t.Fatalf("c under its fair share gave %v", err)
	}
	if got := endedFor(all...); !slices.Equal(got, []*target{a1}) || !a1.out || !a1.ended {
		t.Fatalf("c's charge ended %d requests, want a's oldest alone", len(got))
	}
	if b.byVM[vmA] != 6 || b.byVM[vmB] != 3 || b.byVM[vmC] != 2 || b.ending != 3 || b.used != 14 {
		t.Errorf("the budget holds %v, ending %d of %d, want a 6, b 3, c 2, ending 3 of 14",
			b.byVM, b.ending, b.used)
	}
	want := "relay: ended 1 requests of " + vmA +
		" to make room for sandboxes under their fair share"
	if len(lines) != 1 || lines[0] != want {
		t.Errorf("the end wrote %q, want %q", lines, want)
	}
	// a ended request takes nothing more, and its handler sees why it ended
	if err := a1.charge(1); !errors.Is(err, net.ErrClosed) {
		t.Errorf("a charge of the ended request gave %v", err)
	}
	if err := b.take(a1, 1); !errors.Is(err, errEnded) {
		t.Errorf("a charge the budget saw for the ended request gave %v, want %v", err, errEnded)
	}
	// a holds 6 past its 4, so c ends its next oldest, and no line comes within the minute
	c2 := &target{id: vmC, held: b}
	if err := c2.charge(2); err != nil {
		t.Fatalf("c's second charge gave %v", err)
	}
	if got := endedFor(all...); !slices.Equal(got, []*target{a1, a2}) || len(lines) != 1 {
		t.Errorf("c's second charge ended %d of a's requests and wrote %q", len(got), lines)
	}
	// c at its fair share ends nothing
	if err := (&target{id: vmC, held: b}).charge(1); err != errRelayFull {
		t.Errorf("c past its fair share gave %v, want %v", err, errRelayFull)
	}
	// b under its share fits in the room a's ended requests left, and ends nothing more
	b2 := &target{id: vmB, held: b}
	if err := b2.charge(1); err != nil {
		t.Errorf("b under its share with room left gave %v", err)
	}
	if got := endedFor(all...); len(got) != 2 || len(endedFor(c1, c2, b2)) != 0 {
		t.Errorf("the later charges ended more requests: %d of a's and b's", len(got))
	}
	// what the ended requests hold goes from ending as Go lets go of them, not from a's share
	a1.end()
	a2.end()
	if b.ending != 0 || b.byVM[vmA] != 3 || b.used != 11 {
		t.Errorf("after the ended requests let go the budget holds %v, ending %d of %d",
			b.byVM, b.ending, b.used)
	}
	for _, tg := range []*target{a3, b1, b2, c1, c2} {
		tg.end()
	}
	if b.used != 0 || len(b.byVM) != 0 || len(b.live) != 0 {
		t.Errorf("after every request ended the budget holds %d for %v, %d VMs live", b.used,
			b.byVM, len(b.live))
	}
}

func TestTwoVMsUnderTheirSharesEndNothing(t *testing.T) {
	b := newBudget(10, 10)
	a1, b1 := charged(t, b, vmA, 4), charged(t, b, vmB, 4)
	// idle connections hold the rest, which is the relay's alone
	if err := b.take(nil, 2); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{vmA, vmB} {
		if err := (&target{id: id, held: b}).charge(1); err != errRelayFull {
			t.Errorf("%s under its share of 5 gave %v, want %v", id, err, errRelayFull)
		}
	}
	if got := endedFor(a1, b1); len(got) != 0 || b.ending != 0 {
		t.Errorf("two VMs under their shares had %d requests ended", len(got))
	}
}

func TestVMAtItsShareKeepsItsRequests(t *testing.T) {
	b := newBudget(12, 12)
	a1, b1 := charged(t, b, vmA, 4), charged(t, b, vmB, 4)
	if err := b.take(nil, 4); err != nil {
		t.Fatal(err)
	}
	// with c each share is 4, which a and b hold exactly
	const vmC = "vm-cccccccccccccccccccc"
	if err := (&target{id: vmC, held: b}).charge(1); err != errRelayFull {
		t.Errorf("c with no VM past its share gave %v, want %v", err, errRelayFull)
	}
	if got := endedFor(a1, b1); len(got) != 0 {
		t.Errorf("VMs at their shares had %d requests ended", len(got))
	}
}

func TestTheVMFurthestPastItsShareEndsFirst(t *testing.T) {
	b := newBudget(12, 12)
	b1 := charged(t, b, vmB, 5)
	a1, a2 := charged(t, b, vmA, 4), charged(t, b, vmA, 3)
	// with c each share is 4, a is 3 past it and b 1, so a's oldest ends though b's came first
	const vmC = "vm-cccccccccccccccccccc"
	if err := (&target{id: vmC, held: b}).charge(1); err != nil {
		t.Fatalf("c under its share gave %v", err)
	}
	if got := endedFor(b1, a1, a2); !slices.Equal(got, []*target{a1}) {
		t.Errorf("c's charge ended %d requests, want a's oldest alone", len(got))
	}
}

func TestEndingIsBounded(t *testing.T) {
	b := newBudget(10, 10)
	b.endMax = 3
	a1, a2 := charged(t, b, vmA, 4), charged(t, b, vmA, 4)
	b1 := charged(t, b, vmB, 2)
	const vmC, vmD = "vm-cccccccccccccccccccc", "vm-dddddddddddddddddddd"
	if err := (&target{id: vmC, held: b}).charge(2); err != nil {
		t.Fatalf("c under its share gave %v", err)
	}
	// a's ended request holds 4 until Go lets go, so the relay holds 12 and may hold 13 at most
	if err := (&target{id: vmD, held: b}).charge(2); err != errRelayFull {
		t.Errorf("d past the bound on ending gave %v, want %v", err, errRelayFull)
	}
	if got := endedFor(a1, a2, b1); !slices.Equal(got, []*target{a1}) {
		t.Errorf("the bound let %d requests end, want a's oldest alone", len(got))
	}
	a1.end()
	if err := (&target{id: vmD, held: b}).charge(2); err != nil || len(endedFor(a2)) != 0 {
		t.Errorf("d once the ended request let go gave %v", err)
	}
}

func TestEndLines(t *testing.T) {
	var lines []string
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	clk := &clock{now: time.Unix(1000, 0)}
	b := newBudget(1<<30, 1<<30)
	b.now = clk.Now
	var waits []time.Duration
	var flushes []func()
	b.after = func(d time.Duration, f func()) {
		waits = append(waits, d)
		flushes = append(flushes, f)
	}
	const vmC = "vm-cccccccccccccccccccc"
	end := func(d time.Duration, ids ...string) []string {
		t.Helper()
		clk.add(d)
		var ts []*target
		for _, id := range ids {
			ts = append(ts, &target{id: id, held: b})
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.end(ts)
	}
	line := func(n int, id string) string {
		return fmt.Sprintf("relay: ended %d requests of %s to make room for sandboxes under their "+
			"fair share", n, id)
	}
	for _, step := range []struct {
		d    time.Duration
		ids  []string
		want []string
	}{
		{0, []string{vmA, vmA}, []string{line(2, vmA)}},
		{10 * time.Second, []string{vmA}, nil},
		{10 * time.Second, []string{vmB}, []string{line(1, vmB)}},
		{30 * time.Second, []string{vmA}, nil},
		// a minute after a's line its count is due, with the end that comes then
		{10 * time.Second, []string{vmA}, []string{line(3, vmA)}},
		// b's count was written, so b is forgotten a minute on, and c's end writes c's line
		{40 * time.Second, []string{vmC}, []string{line(1, vmC)}},
	} {
		if got := end(step.d, step.ids...); !slices.Equal(got, step.want) {
			t.Errorf("at +%v ending %v wrote %q, want %q", step.d, step.ids, got, step.want)
		}
	}
	if _, ok := b.ends[vmB]; ok || len(b.ends) != 2 {
		t.Errorf("the lines due are kept for %d VMs, b's among them %v", len(b.ends), ok)
	}
	if len(lines) != 0 {
		t.Errorf("end wrote %q itself, where its caller writes once the budget is let go", lines)
	}
	// a's second end set one wait for the rest of its minute, and a later end wrote its count
	if !slices.Equal(waits, []time.Duration{50 * time.Second}) {
		t.Fatalf("the ends set waits %v, want one of 50s", waits)
	}
	flushes[0]()
	if len(lines) != 0 {
		t.Errorf("a's wait wrote %q, though a's count was written", lines)
	}
	// c's second end comes inside its minute and no end follows, so its wait writes the count
	if got := end(10*time.Second, vmC); got != nil {
		t.Errorf("c's second end wrote %q inside its minute", got)
	}
	if len(waits) != 2 || waits[1] != 50*time.Second {
		t.Fatalf("c's second end set waits %v, want a second one of 50s", waits)
	}
	clk.add(50 * time.Second)
	flushes[1]()
	if want := []string{line(1, vmC)}; !slices.Equal(lines, want) {
		t.Errorf("c's wait wrote %q, want %q", lines, want)
	}
	if _, ok := b.ends[vmA]; ok || len(waits) != 2 {
		t.Errorf("a with nothing due is kept %v, and %d waits were set", ok, len(waits))
	}
}

// shareGate holds what VMs past the first five send, answers the sixth, and counts the requests
type shareGate struct {
	ok     string
	upload bool
	// hints sends 103 answers that never end, and takes reads every upload and answers nothing
	hints bool
	takes bool
	mu    sync.Mutex
	heads map[string]int
	conns []net.Conn
}

func (g *shareGate) closeAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, c := range g.conns {
		_ = c.Close()
	}
}

func (g *shareGate) count(id string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.heads[id]
}

func (g *shareGate) dial(context.Context, netip.Addr) (net.Conn, error) {
	relaySide, gateSide := net.Pipe()
	g.mu.Lock()
	g.conns = append(g.conns, gateSide)
	g.mu.Unlock()
	go func() {
		br := bufio.NewReader(gateSide)
		id := ""
		for {
			l, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if v, ok := strings.CutPrefix(l, HeaderVM+": "); ok {
				id = strings.TrimSpace(v)
			}
			if l == "\r\n" {
				break
			}
		}
		g.mu.Lock()
		g.heads[id]++
		g.mu.Unlock()
		switch {
		case id == g.ok:
			_, _ = io.WriteString(gateSide, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
			_, _ = io.Copy(io.Discard, br)
		case g.upload:
			// the gate takes no upload and gives no answer, so the request holds its charge
		case g.hints:
			for {
				if _, err := io.WriteString(gateSide, earlyHint); err != nil {
					return
				}
			}
		case g.takes:
			_, _ = io.Copy(io.Discard, br)
		default:
			if _, err := io.WriteString(gateSide, streamAnswer); err != nil {
				return
			}
			buf := make([]byte, 16<<10)
			for {
				if _, err := gateSide.Write(buf); err != nil {
					return
				}
			}
		}
	}()
	return relaySide, nil
}

// streamAnswer is an answer that never ends, which a visitor who reads nothing stalls
const streamAnswer = "HTTP/1.1 200 OK\r\nContent-Length: 100000000000\r\n\r\n"

// earlyHint is a 103 answer of about 2 KiB, which the relay forwards to the edge as it comes
var earlyHint = "HTTP/1.1 103 Early Hints\r\nLink: </" + strings.Repeat("h", 2<<10) +
	">; rel=preload\r\n\r\n"

// smallReads dials the relay with a small receive buffer, so a visitor who reads nothing stalls
func smallReads(addr string, cfg *tls.Config) (*tls.Conn, error) {
	d := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		return setBuffers(raw, 16<<10, 0)
	}}
	return tls.DialWithDialer(d, "tcp", addr, cfg)
}

// TestRelayEndsARequestPastItsFairShare fills the relay from five VMs, as one tenant may
func TestRelayEndsARequestPastItsFairShare(t *testing.T) {
	for _, upload := range []bool{true, false} {
		name := "stalled answers"
		if upload {
			name = "stalled uploads"
		}
		t.Run(name, func(t *testing.T) { fairShare(t, upload) })
	}
	// a request whose handler waits on its edge lets go once ended, whatever the edge holds back
	t.Run("endless hints", func(t *testing.T) { endStalled(t, true) })
	t.Run("an upload its visitor stalls", func(t *testing.T) { endStalled(t, false) })
}

// endStalled stalls a request of vmA on its visitor, which then holds on, and ends it for vmB
func endStalled(t *testing.T, hints bool) {
	rc, tokA, tokB := twoVMs(t)
	g := &shareGate{ok: vmB, hints: hints, takes: !hints, heads: map[string]int{}}
	t.Cleanup(g.closeAll)
	held := newBudget(64<<20, 64<<20)
	addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
	head := func(vm, tok string) string {
		return "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + vm + "\r\nBugnet-Route-Token: " + tok +
			"\r\n"
	}
	c, err := smallReads(addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	// the visitor reads no hint, or sends 1 KiB of its upload and then nothing
	q := "GET /hints HTTP/1.1\r\n" + head(vmA, tokA) + "\r\n"
	if !hints {
		q = "POST /up HTTP/1.1\r\n" + head(vmA, tokA) + "Content-Length: 100000000\r\n\r\n" +
			strings.Repeat("u", 1<<10)
	}
	if _, err := io.WriteString(c, q); err != nil {
		t.Fatal(err)
	}
	var stalled int64
	waitFor(t, "vm a's request to stall", func() bool {
		time.Sleep(200 * time.Millisecond)
		held.mu.Lock()
		now := held.byVM[vmA]
		held.mu.Unlock()
		was := stalled
		stalled = now
		return now > 0 && now == was && g.count(vmA) == 1
	})
	qb := "GET /x HTTP/1.1\r\n" + head(vmB, tokB) + "\r\n"
	parsed, err := http.ReadRequest(bufio.NewReader(strings.NewReader(qb)))
	if err != nil {
		t.Fatal(err)
	}
	nb := requestCost + downloadCost + requestBytes(parsed)
	if stalled <= nb {
		t.Fatalf("vm a's stalled request holds %d, want more than b's request's %d", stalled, nb)
	}
	// a stands past its fair share of a relay where b's request does not fit beside it
	held.mu.Lock()
	held.total = stalled + nb - 1
	held.mu.Unlock()
	cb, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cb.Close() })
	if _, err := io.WriteString(cb, qb); err != nil {
		t.Fatal(err)
	}
	_ = cb.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(cb), nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("vm b's request gave %v (%v), want 200", resp, err)
	}
	ended := time.Now()
	for {
		held.mu.Lock()
		ending, left := held.ending, held.byVM[vmA]
		held.mu.Unlock()
		if ending == 0 && left == 0 {
			break
		}
		if time.Since(ended) > 2*time.Second {
			t.Fatalf("vm a's ended request still holds %d in ending %v after its end", ending,
				time.Since(ended).Round(time.Millisecond))
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("vm a's ended request let go %v after its end",
		time.Since(ended).Round(time.Millisecond))
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if hints {
		// the visitor's answer had started with its hints, so its connection ends
		got, err := io.ReadAll(c)
		if errors.Is(err, os.ErrDeadlineExceeded) ||
			!strings.HasPrefix(string(got), "HTTP/1.1 103") ||
			strings.Contains(string(got), "HTTP/1.1 200") {
			t.Errorf("vm a's visitor read %d bytes of hints and %v, want its connection to end",
				len(got), err)
		}
	} else {
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("vm a's visitor got %v, want 503", err)
		}
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusServiceUnavailable || string(b) != errEnded.Error()+"\n" {
			t.Errorf("vm a's visitor got %d %q, want 503 %q", resp.StatusCode, b, errEnded)
		}
	}
	_ = c.Close()
	_ = cb.Close()
	g.closeAll()
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
}

func fairShare(t *testing.T, upload bool) {
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	ids := make([]string, 6)
	toks := make([]string, 6)
	for i := range ids {
		ids[i] = fmt.Sprintf("vm-%020x", i+1)
		tok, hash := mint(t)
		toks[i] = tok
		rc.routes[ids[i]] = routes.Route{ID: ids[i], Slot: i + 1,
			Addr: netip.AddrFrom4([4]byte{10, 12, 0, byte(2*i + 1)}), Port: GatePort,
			TokenHash: hash}
	}
	g := &shareGate{ok: ids[5], upload: upload, heads: map[string]int{}}
	t.Cleanup(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		for _, c := range g.conns {
			_ = c.Close()
		}
	})
	req := func(i int) string {
		head := "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + ids[i] + "\r\nBugnet-Route-Token: " +
			toks[i] + "\r\n"
		if i == 5 {
			return "GET /x HTTP/1.1\r\n" + head + "\r\n"
		}
		if upload {
			return "POST /up HTTP/1.1\r\n" + head + "Content-Length: 100000000000\r\n\r\n"
		}
		return "GET /down HTTP/1.1\r\n" + head + "\r\n"
	}
	cost := func(i int) int64 {
		parsed, err := http.ReadRequest(bufio.NewReader(strings.NewReader(req(i))))
		if err != nil {
			t.Fatal(err)
		}
		n := requestCost + downloadCost + uploadHeld(parsed.ContentLength) + requestBytes(parsed)
		if i < 5 && !upload {
			n += int64(len(streamAnswer) + fieldCost*strings.Count(streamAnswer, "\n"))
		}
		return n
	}
	one := cost(0)
	// five VMs of two requests each fill the relay, and each VM's own share holds three
	held := newBudget(10*one+one/4, 3*one+one/2)
	addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
	type result struct {
		vm, n int
		code  int
		body  string
	}
	results := make(chan result, 16)
	clients := &conns{}
	t.Cleanup(func() {
		for _, c := range clients.all() {
			_ = c.Close()
		}
	})
	var streams [5][2]*http.Response
	send := func(vm, n int) {
		t.Helper()
		c, err := smallReads(addr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		clients.add(c)
		if _, err := io.WriteString(c, req(vm)); err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(c)
		if upload {
			go func() {
				buf := make([]byte, 16<<10)
				for {
					if _, err := c.Write(buf); err != nil {
						return
					}
				}
			}()
			go func() {
				resp, err := http.ReadResponse(br, nil)
				if err != nil {
					return
				}
				b, _ := io.ReadAll(resp.Body)
				results <- result{vm, n, resp.StatusCode, string(b)}
			}()
			return
		}
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		resp, err := http.ReadResponse(br, nil)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("vm %d's stream gave %v (%v)", vm, resp, err)
		}
		// the visitor reads nothing more, so the stream stalls in its buffers
		streams[vm][n] = resp
	}
	for vm := range 5 {
		for n := range 2 {
			send(vm, n)
			waitFor(t, fmt.Sprintf("vm %d's request %d at the gate", vm, n),
				func() bool { return g.count(ids[vm]) == n+1 })
		}
	}
	waitFor(t, "the relay to fill", func() bool { return held.usedNow() == 10*one })
	ask := func(vm int) (int, string) {
		t.Helper()
		c, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if _, err := io.WriteString(c, strings.Replace(req(vm), "Content-Length: 100000000000",
			"Content-Length: 0", 1)); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("vm %d's request gave %v", vm, err)
		}
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	// a VM past its fair share ends nobody's request to make its own room
	if code, body := ask(0); code != http.StatusServiceUnavailable ||
		body != errRelayFull.Error()+"\n" {
		t.Errorf("a third request of vm 0 gave %d %q, want 503 %q", code, body, errRelayFull)
	}
	if code, body := ask(5); code != http.StatusOK || body != "ok" {
		t.Fatalf("the sixth VM's request gave %d %q, want 200", code, body)
	}
	// vm 0 is first of the five equally past their shares, and its oldest request ends
	if upload {
		select {
		case r := <-results:
			if r.vm != 0 || r.n != 0 || r.code != http.StatusServiceUnavailable ||
				r.body != errEnded.Error()+"\n" {
				t.Errorf("the ended request was vm %d's %d with %d %q, want vm 0's first with "+
					"503 %q", r.vm, r.n, r.code, r.body, errEnded)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no stalled upload ended")
		}
	} else {
		// the relay lets go of the ended stream though its visitor still reads nothing
		waitFor(t, "the ended stream to let go", func() bool {
			held.mu.Lock()
			defer held.mu.Unlock()
			return held.ending == 0
		})
		ended := streams[0][0]
		done := make(chan error, 1)
		go func() {
			_, err := io.Copy(io.Discard, ended.Body)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Error("vm 0's first stream ended as if whole")
			}
		case <-time.After(8 * time.Second):
			t.Fatal("vm 0's first stream did not end")
		}
	}
	// the ended request lets go of its charge, and every other one holds its own
	waitFor(t, "the ended request to let go", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return held.ending == 0 && held.byVM[ids[0]] == one
	})
	held.mu.Lock()
	for vm := 1; vm < 5; vm++ {
		if held.byVM[ids[vm]] != 2*one {
			t.Errorf("vm %d holds %d, want its two requests' %d", vm, held.byVM[ids[vm]], 2*one)
		}
	}
	held.mu.Unlock()
	select {
	case r := <-results:
		t.Errorf("a second request ended: vm %d's %d with %d", r.vm, r.n, r.code)
	case <-time.After(300 * time.Millisecond):
	}
	for _, c := range clients.all() {
		_ = c.Close()
	}
	g.mu.Lock()
	for _, c := range g.conns {
		_ = c.Close()
	}
	g.mu.Unlock()
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
}

func TestIdleConnectionsHaveABound(t *testing.T) {
	var lines []string
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	clk := &clock{now: time.Unix(1000, 0)}
	b := newBudget(40<<20, 40<<20)
	b.now = clk.Now
	var waits []time.Duration
	var flushes []func()
	b.after = func(d time.Duration, f func()) {
		waits = append(waits, d)
		flushes = append(flushes, f)
	}
	if b.idleMax != 10<<20 {
		t.Fatalf("a budget of 40 MiB lets idle connections hold %d, want a quarter", b.idleMax)
	}
	const mib = 1 << 20
	idle := func(id string, n, k int64) (int64, bool) {
		t.Helper()
		tg := charged(t, b, id, n)
		tg.finish()
		return tg.idle(k)
	}
	if k, ok := idle(vmA, 8*mib, 6*mib); k != 6*mib || !ok {
		t.Fatalf("the first idle connection kept %d (%v), want 6 MiB", k, ok)
	}
	// a connection that would take idle past its bound holds nothing and should close
	if k, ok := idle(vmB, 8*mib, 6*mib); k != 0 || ok {
		t.Errorf("an idle connection past the bound kept %d (%v), want nothing and a close", k, ok)
	}
	if k, ok := idle(vmA, 8*mib, 4*mib); k != 4*mib || !ok {
		t.Errorf("an idle connection up to the bound kept %d (%v), want 4 MiB", k, ok)
	}
	if b.idle != 10*mib || b.used != 10*mib || len(b.byVM) != 0 {
		t.Errorf("the budget holds %d, idle %d, shares %v, want 10 MiB idle alone", b.used,
			b.idle, b.byVM)
	}
	// the fair shares split what idle connections leave, 30 MiB here
	if got := b.fair(map[string]int64{vmA: 1}, vmB); got != 15*mib {
		t.Errorf("two VMs beside 10 MiB of idle connections have shares of %d, want 15 MiB", got)
	}
	want := "relay: closed 1 connections from the edge after their answers, past the 10 MiB " +
		"idle connections may hold"
	if !slices.Equal(lines, []string{want}) {
		t.Errorf("the close wrote %q, want %q", lines, want)
	}
	// a second close inside the minute writes its count as the minute closes
	if k, ok := idle(vmB, 8*mib, 1); k != 0 || ok {
		t.Errorf("a full bound kept %d (%v) of a second connection", k, ok)
	}
	if len(lines) != 1 || !slices.Equal(waits, []time.Duration{time.Minute}) {
		t.Fatalf("the second close wrote %q and set waits %v, want one line and one wait of 1m",
			lines, waits)
	}
	clk.add(time.Minute)
	flushes[0]()
	if len(lines) != 2 || lines[1] != want {
		t.Errorf("the minute's wait wrote %q, want a second %q", lines, want)
	}
	// an answer written while the bound is full ends its connection, and its close is counted
	if !b.closes(&target{id: vmA, held: b}) || b.promised != 0 {
		t.Errorf("an answer at the full bound keeps its connection, or holds %d", b.promised)
	}
	if len(lines) != 2 || len(waits) != 2 || waits[1] != time.Minute {
		t.Fatalf("an answer's close inside the minute wrote %q and set waits %v, want a second "+
			"wait of 1m", lines, waits)
	}
	clk.add(time.Minute)
	flushes[1]()
	if len(lines) != 3 || lines[2] != want {
		t.Errorf("the second minute's wait wrote %q, want a third %q", lines, want)
	}
	// three VMs at 10 MiB fill the relay beside the idle connections, past shares of 7.5 MiB
	const vmC, vmD = "vm-cccccccccccccccccccc", "vm-dddddddddddddddddddd"
	a1, b1, d1 := charged(t, b, vmA, 10*mib), charged(t, b, vmB, 10*mib), charged(t, b, vmD, 10*mib)
	c1 := &target{id: vmC, held: b}
	if err := c1.charge(mib); err != nil {
		t.Errorf("c under its share of what idle connections leave gave %v", err)
	}
	if got := endedFor(a1, b1, d1); !slices.Equal(got, []*target{a1}) {
		t.Errorf("c's charge ended %d requests, want a's alone", len(got))
	}
	for _, tg := range []*target{a1, b1, d1, c1} {
		tg.end()
	}
	b.unidle(6 * mib)
	b.unidle(4 * mib)
	if b.idle != 0 || b.used != 0 || b.ending != 0 || len(b.byVM) != 0 {
		t.Errorf("once every request and idle connection let go the budget holds %d, idle %d, "+
			"ending %d, shares %v", b.used, b.idle, b.ending, b.byVM)
	}
	open := &target{id: vmA, held: b}
	if n := len(lines); b.closes(open) || len(lines) != n || b.promised != idleCost {
		t.Errorf("an answer under the bound ends its connection, holds %d, or wrote %q",
			b.promised, lines[n:])
	}
	open.free()
	if b.promised != 0 || b.used != 0 {
		t.Errorf("a closed connection's slot left %d held and %d used", b.promised, b.used)
	}
}

func TestRelayEndsARequestOnce(t *testing.T) {
	b := newBudget(12, 12)
	a1, a2, a3 := charged(t, b, vmA, 4), charged(t, b, vmA, 4), charged(t, b, vmA, 4)
	b1 := charged(t, b, vmB, 2)
	if got := endedFor(a1, a2, a3); !slices.Equal(got, []*target{a1}) {
		t.Fatalf("b's first charge ended %d requests, want a1", len(got))
	}
	// each handler of a returns, a1's with the 503 of its end, and Go's server holds them
	for _, tg := range []*target{a1, a2, a3} {
		tg.finish()
		b.lingers(tg)
	}
	b2, b3 := charged(t, b, vmB, 2), charged(t, b, vmB, 2)
	if got := endedFor(a2, a3); !slices.Equal(got, []*target{a2}) {
		t.Errorf("b's third charge ended %d of a2 and a3, want a2 as a1 ended already", len(got))
	}
	b.mu.Lock()
	ending, shareA := b.ending, b.byVM[vmA]
	b.mu.Unlock()
	if ending != 8 || shareA != 4 {
		t.Errorf("after b's third charge ending holds %d and a's share %d, want 8 and 4", ending,
			shareA)
	}
	for _, tg := range []*target{a1, a2, a3, b1, b2, b3} {
		tg.free()
	}
	if b.used != 0 || b.ending != 0 || len(b.byVM) != 0 || len(b.lingering) != 0 {
		t.Errorf("once all let go the budget holds %d, ending %d, shares %v, %d held", b.used,
			b.ending, b.byVM, len(b.lingering))
	}
}

func TestRelayEndsARequestEndedAsItsHandlerReturns(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	visitor, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = visitor.Close() })
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	edge := &gatedConn{Conn: c, closed: make(chan struct{})}
	t.Cleanup(func() { _ = edge.Close() })
	b := newBudget(12, 12)
	a := charged(t, b, vmA, 8)
	a.edge = edge
	// room ends a while its handler runs, and the handler returns before the end reaches it
	b.mu.Lock()
	b.end([]*target{a})
	b.mu.Unlock()
	a.finish()
	a.abort()
	edge.hold(a)
	_ = visitor.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := visitor.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("the visitor's connection read %v, want the relay's close", err)
	}
	if b.used != 0 || b.ending != 0 || len(b.lingering) != 0 {
		t.Errorf("the late end left %d used, %d ending and %d held", b.used, b.ending,
			len(b.lingering))
	}
}

func TestAnswersHoldTheirIdleSlot(t *testing.T) {
	b := newBudget(40<<20, 40<<20)
	slots := b.idleMax / idleCost
	goIdle := func(tg *target) (int64, bool) {
		tg.finish()
		return tg.idle(idleCost)
	}
	// the tenant's idle connections leave one slot free
	for i := range slots - 1 {
		if k, ok := goIdle(charged(t, b, vmA, 2*idleCost)); k != idleCost || !ok {
			t.Fatalf("idle connection %d kept %d (%v)", i, k, ok)
		}
	}
	first, second := charged(t, b, vmB, 2*idleCost), charged(t, b, vmB, 2*idleCost)
	if b.closes(first) || b.promised != idleCost {
		t.Fatalf("the answer that found the last slot ends its connection, or holds %d",
			b.promised)
	}
	if !b.closes(second) || b.closes(first) || b.promised != idleCost {
		t.Errorf("a second answer kept its connection beside the held slot, or the first "+
			"holds %d", b.promised)
	}
	// a connection whose answer no slot was held for finds none at idle
	if k, ok := goIdle(charged(t, b, vmB, 2*idleCost)); k != 0 || ok {
		t.Errorf("an answer with no slot held took the held one at idle: %d (%v)", k, ok)
	}
	second.end()
	if k, ok := goIdle(first); k != idleCost || !ok || b.promised != 0 {
		t.Errorf("the answer the slot was held for kept %d (%v) at idle, %d still held", k, ok,
			b.promised)
	}
	if b.idle != slots*idleCost || b.used != b.idle || len(b.byVM) != 0 {
		t.Errorf("the budget holds %d, idle %d, shares %v, want %d slots idle alone", b.used,
			b.idle, b.byVM, slots)
	}
	// a slot held for a connection that closes before it goes idle is free again
	b.unidle(idleCost)
	third := charged(t, b, vmB, 2*idleCost)
	if b.closes(third) {
		t.Fatal("an answer beside a free slot ends its connection")
	}
	third.end()
	if b.promised != 0 || b.closes(&target{id: vmB, held: b}) {
		t.Errorf("a closed connection's slot is still held: %d", b.promised)
	}
}

func TestIdleConnectionsLeaveRoomForOtherVMs(t *testing.T) {
	var mu sync.Mutex
	var lines []string
	logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	t.Cleanup(func() { logf = func(string, ...any) {} })
	// twelve VMs of one tenant send the edge's 64 requests each, and their visitors stay connected
	const attackers, perVM = 12, 64
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	ids := make([]string, attackers+1)
	toks := make([]string, attackers+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("vm-%020x", i+1)
		tok, hash := mint(t)
		toks[i] = tok
		rc.routes[ids[i]] = routes.Route{ID: ids[i], Slot: i + 1,
			Addr: netip.AddrFrom4([4]byte{10, 12, 0, byte(2*i + 1)}), Port: GatePort,
			TokenHash: hash}
	}
	// the gate reads each upload before it answers, so it resets no socket the relay then closes
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		okGate(w, r)
	}))
	t.Cleanup(gate.Close)
	held := newBudget(heldBudget, vmBudget)
	addr, cfg := relayConfig(t, newHandler(rc, toGate(gate), held))
	clients := &conns{}
	t.Cleanup(func() {
		for _, c := range clients.all() {
			_ = c.Close()
		}
	})
	ask := func(c *tls.Conn, vm int) int {
		_, err := io.WriteString(c, "GET /x HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\nBugnet-Vm: "+
			ids[vm]+"\r\nBugnet-Route-Token: "+toks[vm]+"\r\n\r\n")
		if err != nil {
			return -1
		}
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			return 0
		}
		_, _ = io.ReadAll(resp.Body)
		_ = c.SetReadDeadline(time.Time{})
		return resp.StatusCode
	}
	dial := func() *tls.Conn {
		c, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			t.Error(err)
			return nil
		}
		clients.add(c)
		return c
	}
	var wg sync.WaitGroup
	var cmu sync.Mutex
	codes := map[int]int{}
	var open []*tls.Conn
	next := make(chan int)
	for range 16 {
		wg.Go(func() {
			for i := range next {
				c := dial()
				if c == nil {
					continue
				}
				code := ask(c, i%attackers)
				cmu.Lock()
				codes[code]++
				open = append(open, c)
				cmu.Unlock()
			}
		})
	}
	for i := range attackers * perVM {
		next <- i
	}
	close(next)
	wg.Wait()
	if codes[http.StatusOK] != attackers*perVM {
		t.Errorf("the tenant's %d requests gave %v, want each 200", attackers*perVM, codes)
	}
	waitFor(t, "the requests to settle", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return len(held.live) == 0 && len(held.byVM) == 0
	})
	// past the bound the relay closed each connection as it went idle, with its answer read
	kept := held.idleMax / idleCost
	var closed atomic.Int64
	var left []*tls.Conn
	for _, c := range open {
		wg.Go(func() {
			_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			if _, err := c.Read(make([]byte, 1)); errors.Is(err, io.EOF) {
				closed.Add(1)
				return
			}
			cmu.Lock()
			left = append(left, c)
			cmu.Unlock()
		})
	}
	wg.Wait()
	held.mu.Lock()
	idle, used := held.idle, held.used
	held.mu.Unlock()
	if idle != kept*idleCost || used != idle || closed.Load() != int64(len(open))-kept {
		t.Errorf("the tenant's idle connections hold %d of %d, the relay closed %d of %d, want "+
			"%d kept of %d MiB", idle, used, closed.Load(), len(open), kept, held.idleMax>>20)
	}
	// a VM holding nothing gets 200 while the tenant's visitors stay connected
	victim := map[int]int{}
	for range 16 {
		wg.Go(func() {
			c := dial()
			if c == nil {
				return
			}
			defer func() { _ = c.Close() }()
			code := ask(c, attackers)
			cmu.Lock()
			victim[code]++
			cmu.Unlock()
		})
	}
	wg.Wait()
	if victim[http.StatusOK] != 16 {
		t.Errorf("16 GETs of a VM holding nothing beside the idle connections gave %v", victim)
	}
	// the edge's transport sends a POST once, so none may land on a connection the relay closes
	edgeTransport := func() *http.Transport {
		tr := &http.Transport{TLSClientConfig: cfg, DisableCompression: true,
			MaxIdleConnsPerHost: 64}
		t.Cleanup(tr.CloseIdleConnections)
		return tr
	}
	edge := &http.Client{Transport: edgeTransport()}
	send := func(edge *http.Client, method, tok string) (int, bool, error) {
		var body io.Reader
		if method == http.MethodPost {
			body = io.NopCloser(strings.NewReader(strings.Repeat("p", 512)))
		}
		q, err := http.NewRequest(method, "https://"+addr+"/x", body)
		if err != nil {
			return 0, false, err
		}
		if body != nil {
			q.ContentLength = 512
		}
		q.Host = "h1.hosts.bugnet.sh"
		q.Header.Set(HeaderVM, ids[attackers])
		q.Header.Set(HeaderToken, tok)
		resp, err := edge.Do(q)
		if err != nil {
			return 0, false, err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, resp.Close, nil
	}
	post := func(edge *http.Client, workers, n int) (map[string]int, error) {
		posts := map[string]int{}
		var failed error
		for range workers {
			wg.Go(func() {
				for range n / workers {
					code, _, err := send(edge, http.MethodPost, toks[attackers])
					cmu.Lock()
					if err != nil {
						posts["error"]++
						failed = err
					} else {
						posts[fmt.Sprint(code)]++
					}
					cmu.Unlock()
				}
			})
		}
		wg.Wait()
		return posts, failed
	}
	if posts, failed := post(edge, 16, 800); posts["200"] != 800 {
		t.Errorf("800 POSTs of a VM holding nothing beside the idle connections gave %v, last "+
			"error %v", posts, failed)
	}
	// the relay's own refusal ends its connection too while the bound is full
	if code, closing, err := send(edge, http.MethodGet, "x"); code != http.StatusForbidden ||
		!closing {
		t.Errorf("a bad token at the full bound gave %d, closing %v (%v), want 403 and a close",
			code, closing, err)
	}
	// a request that ends its connection itself is not counted among the bound's closes
	held.mu.Lock()
	counted := held.shut.n
	held.mu.Unlock()
	q, err := http.NewRequest(http.MethodGet, "https://"+addr+"/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	q.Host, q.Close = "h1.hosts.bugnet.sh", true
	q.Header.Set(HeaderVM, ids[attackers])
	q.Header.Set(HeaderToken, toks[attackers])
	if resp, err := edge.Do(q); err != nil || resp.StatusCode != http.StatusOK || !resp.Close {
		t.Errorf("a request that ends its connection gave %v (%v), want 200 and a close", resp, err)
	} else {
		_ = resp.Body.Close()
	}
	held.mu.Lock()
	if held.shut.n != counted {
		t.Errorf("a request that ends its connection counted %d closes", held.shut.n-counted)
	}
	held.mu.Unlock()
	mu.Lock()
	var shut []string
	for _, l := range lines {
		if strings.HasPrefix(l, "relay: closed ") {
			shut = append(shut, l)
		}
	}
	mu.Unlock()
	if len(shut) != 1 || !strings.HasPrefix(shut[0], "relay: closed 1 connections from the edge") {
		t.Errorf("the closes wrote %q, want one line within the minute", shut)
	}
	// with a few slots free each answer that keeps its connection holds one until it is idle
	settled := func(idle int64) func() bool {
		return func() bool {
			held.mu.Lock()
			defer held.mu.Unlock()
			return held.idle == idle && held.promised == 0 && len(held.live) == 0
		}
	}
	for _, free := range []int64{1, 4, 16} {
		for int64(len(left)) > kept-free {
			_ = left[0].Close()
			left = left[1:]
		}
		waitFor(t, "the tenant's connections to close", settled((kept-free)*idleCost))
		for _, workers := range []int{4, 16, 64} {
			tr := edgeTransport()
			posts, failed := post(&http.Client{Transport: tr}, workers, 1024)
			if posts["200"] != 1024 {
				t.Errorf("%d slots free, 1024 POSTs from %d workers gave %v, last error %v", free,
					workers, posts, failed)
			}
			tr.CloseIdleConnections()
			waitFor(t, "the edge's connections to close", settled((kept-free)*idleCost))
		}
	}
	for _, c := range clients.all() {
		_ = c.Close()
	}
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
	if held.promised != 0 {
		t.Errorf("the empty budget still holds %d idle slots", held.promised)
	}
}

func TestIdleConnectionGivesBackItsChargeAsItIsReused(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	gate := httptest.NewServer(okGate)
	t.Cleanup(gate.Close)
	held := newBudget(heldBudget, vmBudget)
	addr, cfg := relayConfig(t, newHandler(rc, toGate(gate), held))
	c, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	br := bufio.NewReader(c)
	// more requests than idle connections may hold, each on the one connection the last one left
	n := int(held.idleMax/idleCost) + 100
	for i := range n {
		_, err := io.WriteString(c, "GET /x HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\nBugnet-Vm: "+
			vmA+"\r\nBugnet-Route-Token: "+tokA+"\r\n\r\n")
		if err != nil {
			t.Fatalf("request %d on the kept connection: %v", i, err)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("request %d on the kept connection: %v", i, err)
		}
		_, _ = io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || resp.Close {
			t.Fatalf("request %d on the kept connection gave %d, closing %v", i, resp.StatusCode,
				resp.Close)
		}
	}
	waitFor(t, "the last request to go idle", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return len(held.byVM) == 0 && held.idle > 0
	})
	held.mu.Lock()
	idle, used := held.idle, held.used
	held.mu.Unlock()
	if idle != idleCost || used != idleCost {
		t.Errorf("after %d requests on one connection the relay holds %d, idle %d, want one "+
			"idle charge of %d", n, used, idle, idleCost)
	}
	_ = c.Close()
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
}

// stallListener hands out connections whose writes wait once stalled, until release is closed
type stallListener struct {
	net.Listener
	release chan struct{}
	mu      sync.Mutex
	conns   []*stallConn
}

func (l *stallListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	s := &stallConn{Conn: c, release: l.release, closed: make(chan struct{})}
	l.mu.Lock()
	l.conns = append(l.conns, s)
	l.mu.Unlock()
	return s, nil
}

// stall makes every connection accepted so far wait in each write from now on
func (l *stallListener) stall() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.stalled.Store(true)
	}
}

// stallConn is a connection from the edge whose writes wait while it is stalled
type stallConn struct {
	net.Conn
	stalled atomic.Bool
	release chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (c *stallConn) Write(p []byte) (int, error) {
	if c.stalled.Load() {
		select {
		case <-c.release:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	return c.Conn.Write(p)
}

func (c *stallConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// stallRelay serves h through Server and Serve on a loopback listener whose connections stall
func stallRelay(t *testing.T, h http.Handler) (string, *tls.Config, *stallListener) {
	t.Helper()
	dir := t.TempDir()
	chain, key, leaf := testPair(t, 7)
	writePair(t, dir, chain, key)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sl := &stallListener{Listener: ln, release: make(chan struct{})}
	srv := Server(h, CertSource(dir))
	go func() { _ = Serve(srv, sl) }()
	t.Cleanup(func() { _ = srv.Close() })
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return ln.Addr().String(), &tls.Config{RootCAs: pool, ServerName: "h1.hosts.bugnet.sh"}, sl
}

// heldEndGate answers one VM at once and every other with a chunk, whose end waits for release
type heldEndGate struct {
	quick   string
	release chan struct{}
	mu      sync.Mutex
	conns   []net.Conn
}

func (g *heldEndGate) closeAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, c := range g.conns {
		_ = c.Close()
	}
}

func (g *heldEndGate) dial(context.Context, netip.Addr) (net.Conn, error) {
	relaySide, gateSide := net.Pipe()
	g.mu.Lock()
	g.conns = append(g.conns, gateSide)
	g.mu.Unlock()
	go func() {
		br := bufio.NewReader(gateSide)
		id := ""
		for {
			l, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if v, ok := strings.CutPrefix(l, HeaderVM+": "); ok {
				id = strings.TrimSpace(v)
			}
			if l == "\r\n" {
				break
			}
		}
		if id == g.quick {
			_, _ = io.WriteString(gateSide, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
		} else {
			_, err := io.WriteString(gateSide, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked"+
				"\r\n\r\n5\r\nhello\r\n")
			if err != nil {
				return
			}
			<-g.release
			_, _ = io.WriteString(gateSide, "0\r\n\r\n")
		}
		_, _ = io.Copy(io.Discard, br)
	}()
	return relaySide, nil
}

// TestRelayEndsARequestHeldPastItsHandler fills the relay with answers held past their handlers
func TestRelayEndsARequestHeldPastItsHandler(t *testing.T) {
	const attackers, perVM = 6, 64
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	ids := make([]string, attackers+1)
	toks := make([]string, attackers+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("vm-%020x", i+1)
		tok, hash := mint(t)
		toks[i] = tok
		rc.routes[ids[i]] = routes.Route{ID: ids[i], Slot: i + 1,
			Addr: netip.AddrFrom4([4]byte{10, 12, 0, byte(2*i + 1)}), Port: GatePort,
			TokenHash: hash}
	}
	victim := attackers
	g := &heldEndGate{quick: ids[victim], release: make(chan struct{})}
	releaseGates := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(g.closeAll)
	t.Cleanup(releaseGates)
	held := newBudget(heldBudget, vmBudget)
	addr, cfg, ln := stallRelay(t, newHandler(rc, g.dial, held))
	releaseEdges := sync.OnceFunc(func() { close(ln.release) })
	t.Cleanup(releaseEdges)
	clients := &conns{}
	t.Cleanup(func() {
		for _, c := range clients.all() {
			_ = c.Close()
		}
	})
	get := func(vm int) string {
		return "GET /x HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + ids[vm] +
			"\r\nBugnet-Route-Token: " + toks[vm] + "\r\n\r\n"
	}
	// each visitor reads the answer's header and first chunk, and then nothing
	var wg sync.WaitGroup
	var cmu sync.Mutex
	codes := map[int]int{}
	next := make(chan int)
	for range 16 {
		wg.Go(func() {
			for i := range next {
				c, err := tls.Dial("tcp", addr, cfg)
				if err != nil {
					t.Error(err)
					continue
				}
				clients.add(c)
				code := 0
				if _, err := io.WriteString(c, get(i%attackers)); err == nil {
					_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
					resp, err := http.ReadResponse(bufio.NewReader(c), nil)
					if err == nil {
						code = resp.StatusCode
						_, _ = io.ReadFull(resp.Body, make([]byte, 5))
					}
				}
				cmu.Lock()
				codes[code]++
				cmu.Unlock()
			}
		})
	}
	for i := range attackers * perVM {
		next <- i
	}
	close(next)
	wg.Wait()
	// the visitors stall, and then every gate ends its answer, so every handler returns
	ln.stall()
	releaseGates()
	waitFor(t, "every handler to return", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return len(held.live) == 0
	})
	qv, err := http.ReadRequest(bufio.NewReader(strings.NewReader(get(victim))))
	if err != nil {
		t.Fatal(err)
	}
	need := requestCost + downloadCost + requestBytes(qv)
	held.mu.Lock()
	used, fair, lingering := held.used, (held.total-held.idle)/(attackers+1), 0
	for _, ts := range held.lingering {
		lingering += len(ts)
	}
	var shares, kib []int64
	for _, id := range ids[:attackers] {
		shares = append(shares, held.byVM[id])
		kib = append(kib, held.byVM[id]>>10)
	}
	held.mu.Unlock()
	t.Logf("the tenant's %d requests gave %v; %d held past their handlers, %d KiB of %d KiB, "+
		"shares KiB %v", attackers*perVM, codes, lingering, used>>10, heldBudget>>10, kib)
	if heldBudget-used >= 4*need || slices.ContainsFunc(shares, func(s int64) bool {
		return s <= fair
	}) {
		t.Fatalf("the tenant left %d of the relay with shares %v, want it full and each past %d",
			heldBudget-used, shares, fair)
	}
	// a VM holding nothing gets 200 though no handler of the tenant runs any more
	victims := map[int]int{}
	for range 16 {
		wg.Go(func() {
			c, err := tls.Dial("tcp", addr, cfg)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = c.Close() }()
			code := 0
			if _, err := io.WriteString(c, get(victim)); err == nil {
				_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
				resp, err := http.ReadResponse(bufio.NewReader(c), nil)
				if err == nil {
					code = resp.StatusCode
					_, _ = io.ReadAll(resp.Body)
				}
			}
			cmu.Lock()
			victims[code]++
			cmu.Unlock()
		})
	}
	wg.Wait()
	if victims[http.StatusOK] != 16 {
		t.Errorf("16 GETs of a VM holding nothing beside answers held past their handlers gave %v",
			victims)
	}
	// the requests ended for room close their connections, so their charges go at once
	waitFor(t, "the ended requests to let go", func() bool {
		held.mu.Lock()
		defer held.mu.Unlock()
		return held.ending == 0
	})
	releaseEdges()
	for _, c := range clients.all() {
		_ = c.Close()
	}
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
	held.mu.Lock()
	defer held.mu.Unlock()
	if len(held.live) != 0 || len(held.lingering) != 0 || len(held.byVM) != 0 {
		t.Errorf("the empty budget keeps %d live, %d held and %d shares", len(held.live),
			len(held.lingering), len(held.byVM))
	}
}
