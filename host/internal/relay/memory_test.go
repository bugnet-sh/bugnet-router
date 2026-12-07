package relay

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime/debug"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// memoryMax is the relay unit's MemoryMax, tied to MemoryLimit by TestRelayMemoryLimitFitsItsUnit
const memoryMax = MemoryLimit + 64<<20

func TestBackstop(t *testing.T) {
	var lines []string
	var mu sync.Mutex
	logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	t.Cleanup(func() { logf = func(string, ...any) {} })
	c := &clock{now: time.Unix(1000, 0)}
	var used atomic.Int64
	used.Store(100 << 20)
	var reads, frees atomic.Int64
	b := newBackstop(func() (int64, int64, string) {
		reads.Add(1)
		return used.Load(), 150 << 20, "a test"
	}, c.Now, func() { frees.Add(1) })
	step := func(d time.Duration, want error, wantReads int64) {
		t.Helper()
		c.add(d)
		if err := b.full(0); err != want || reads.Load() != wantReads {
			t.Fatalf("at +%v the backstop gave %v after %d reads, want %v after %d", d, err,
				reads.Load(), want, wantReads)
		}
	}
	step(0, nil, 1)
	used.Store(151 << 20)
	// a reading serves 20 ms, so the memory is read at most 50 times a second
	step(0, nil, 1)
	step(19*time.Millisecond, nil, 1)
	step(time.Millisecond, errMemoryFull, 2)
	step(time.Millisecond, errMemoryFull, 2)
	step(memoryEvery, errMemoryFull, 3)
	waitFor(t, "the first free", func() bool { return frees.Load() == 1 })
	step(memoryFreeEvery-memoryEvery, errMemoryFull, 4)
	step(memoryEvery, errMemoryFull, 5)
	waitFor(t, "the second free", func() bool { return frees.Load() == 2 })
	mu.Lock()
	if len(lines) != 1 || lines[0] != "relay: memory would reach 151 MiB, past 150 MiB, 1 charges "+
		"refused since the last line" {
		t.Errorf("the backstop wrote %q, want one line until a minute passes", lines)
	}
	mu.Unlock()
	step(memoryLogEvery, errMemoryFull, 6)
	mu.Lock()
	if len(lines) != 2 || !strings.Contains(lines[1], " 5 charges refused") {
		t.Errorf("a minute on the backstop wrote %q", lines)
	}
	mu.Unlock()
	used.Store(150 << 20)
	step(memoryEvery, nil, 7)
	// past its line for a minute and 41 ms, the backstop freed at most once a second
	waitFor(t, "the third free", func() bool { return frees.Load() == 3 })
	// between two readings the backstop adds what was charged, which the next reading shows
	used.Store(140 << 20)
	step(memoryEvery, nil, 8)
	if err := b.full(6 << 20); err != nil {
		t.Errorf("a charge under the line gave %v", err)
	}
	if err := b.full(5 << 20); err != errMemoryFull {
		t.Errorf("a charge past the line with the one before gave %v", err)
	}
	c.add(memoryEvery)
	if err := b.full(5 << 20); err != nil || reads.Load() != 9 {
		t.Errorf("a fresh reading under the line gave %v after %d reads", err, reads.Load())
	}
	var none *backstop
	if err := none.full(0); err != nil {
		t.Errorf("no backstop refused with %v", err)
	}
}

func TestBackstopRefusesNewRequests(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	var hits atomic.Int64
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		hits.Add(1)
		okGate(w, q)
	}))
	t.Cleanup(gate.Close)
	var short atomic.Bool
	held := newBudget(1<<30, 1<<30)
	held.mem = newBackstop(func() (int64, int64, string) {
		if short.Load() {
			return 200 << 20, 100 << 20, "a test"
		}
		return 0, 100 << 20, "a test"
	}, time.Now, func() {})
	front := httptest.NewServer(newHandler(rc, toGate(gate), held))
	t.Cleanup(front.Close)
	send := func(id string, body io.Reader) (*http.Response, string) {
		t.Helper()
		q, _ := http.NewRequest(http.MethodPost, front.URL+"/x", body)
		q.Header.Set(HeaderVM, id)
		q.Header.Set(HeaderToken, tokA)
		resp, err := front.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(b)
	}
	short.Store(true)
	time.Sleep(2 * memoryEvery)
	for name, body := range map[string]io.Reader{"no body": nil,
		"a body": strings.NewReader("upload"), "no VM": nil} {
		id := vmA
		if name == "no VM" {
			// the check comes first, so not even a missing VM is looked at
			id = ""
		}
		resp, text := send(id, body)
		if resp.StatusCode != http.StatusServiceUnavailable || text != errMemoryFull.Error()+"\n" ||
			resp.Header.Get("Bugnet-Gate-Response") != "" || !resp.Close {
			t.Errorf("%s: past the line a request gave %d %q %v, want 503 %q, closing", name,
				resp.StatusCode, text, resp.Header, errMemoryFull)
		}
	}
	if n := rc.b.count("lookup"); n != 0 || hits.Load() != 0 || held.usedNow() != 0 {
		t.Errorf("refused requests asked the core %d times, reached the gate %d times and hold "+
			"%d bytes", n, hits.Load(), held.usedNow())
	}
	short.Store(false)
	time.Sleep(2 * memoryEvery)
	if resp, text := send(vmA, nil); resp.StatusCode != http.StatusOK || text != "from the gate" {
		t.Errorf("under the line a request gave %d %q", resp.StatusCode, text)
	}
}

// TestBackstopRefusesACharge checks the backstop at each charge, past the request's first check
func TestBackstopRefusesACharge(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	const line = 100 << 20
	var used atomic.Int64
	newHeld := func() *budget {
		held := newBudget(1<<30, 1<<30)
		held.mem = newBackstop(func() (int64, int64, string) { return used.Load(), line, "a test" },
			time.Now, func() {})
		return held
	}
	send := func(t *testing.T, url string) (*http.Response, string) {
		t.Helper()
		q, _ := http.NewRequest(http.MethodGet, url+"/x", nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		resp, err := http.DefaultClient.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(b)
	}
	refused := func(t *testing.T, resp *http.Response, text string) {
		t.Helper()
		if resp.StatusCode != http.StatusServiceUnavailable || text != errMemoryFull.Error()+"\n" ||
			resp.Header.Get("Bugnet-Gate-Response") != "" {
			t.Errorf("past the line a charge gave %d %q %v, want 503 %q", resp.StatusCode, text,
				resp.Header, errMemoryFull)
		}
	}
	t.Run("the request's own", func(t *testing.T) {
		// the memory sits under the line as the request starts, and its charge would pass it
		used.Store(line - 1<<10)
		var hits atomic.Int64
		gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
			hits.Add(1)
			okGate(w, q)
		}))
		t.Cleanup(gate.Close)
		held := newHeld()
		front := httptest.NewServer(newHandler(rc, toGate(gate), held))
		t.Cleanup(front.Close)
		lookups := rc.b.count("lookup")
		resp, text := send(t, front.URL)
		refused(t, resp, text)
		if n := rc.b.count("lookup") - lookups; n != 0 || hits.Load() != 0 || held.usedNow() != 0 {
			t.Errorf("the refused request asked the core %d times, reached the gate %d times and "+
				"holds %d bytes", n, hits.Load(), held.usedNow())
		}
	})
	t.Run("a gate's answer", func(t *testing.T) {
		used.Store(0)
		g := newScriptGate(t, "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\n"+
			"Content-Length: 2\r\n\r\nok")
		g.release = make(chan struct{})
		held := newHeld()
		front := httptest.NewServer(newHandler(rc, g.dial, held))
		t.Cleanup(front.Close)
		type answer struct {
			resp *http.Response
			text string
		}
		got := make(chan answer, 1)
		go func() {
			resp, text := send(t, front.URL)
			got <- answer{resp, text}
		}()
		waitFor(t, "the request at the gate", func() bool { return g.heads.Load() == 1 })
		// the memory passes the line while the gate thinks, and the next charge reads it anew
		used.Store(line)
		time.Sleep(2 * memoryEvery)
		close(g.release)
		a := <-got
		refused(t, a.resp, a.text)
		waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
	})
}

func TestBackstopCountsTheChargesTaken(t *testing.T) {
	const line = 1 << 20
	b := newBudget(1<<30, 20<<10)
	// one reading serves every charge, as the clock never moves 20 ms
	c := &clock{now: time.Unix(1000, 0)}
	var reads atomic.Int64
	b.mem = newBackstop(func() (int64, int64, string) {
		reads.Add(1)
		return line - 30<<10, line, "a test"
	}, c.Now, func() {})
	if err := b.take(&target{id: vmA, held: b}, 25<<10); err != errVMFull {
		t.Fatalf("a charge past a's share gave %v", err)
	}
	// the refused charge never reaches the backstop, so it leaves room for one the budget takes
	if err := b.take(&target{id: vmB, held: b}, 20<<10); err != nil {
		t.Errorf("b's charge under the line after a's refusal gave %v", err)
	}
	if err := b.take(nil, 20<<10); err != errMemoryFull || reads.Load() != 1 {
		t.Errorf("a second charge past the line gave %v after %d readings", err, reads.Load())
	}
}

// TestBackstopWritesItsLineOutsideTheBudget checks no charge waits on the journal
func TestBackstopWritesItsLineOutsideTheBudget(t *testing.T) {
	b := newBudget(1<<30, 1<<30)
	b.mem = newBackstop(func() (int64, int64, string) { return 2 << 20, 1 << 20, "a test" },
		time.Now, func() {})
	var lines []string
	logf = func(format string, args ...any) {
		// a line written under the budget's lock would hold every charge and give meanwhile
		if !b.mu.TryLock() {
			t.Errorf("the line %q was written under the budget's lock", format)
			return
		}
		b.mu.Unlock()
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	t.Cleanup(func() { logf = func(string, ...any) {} })
	if err := b.take(&target{id: vmA, held: b}, 1<<10); err != errMemoryFull {
		t.Fatalf("a charge past the line gave %v", err)
	}
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "relay: memory would reach ") {
		t.Errorf("the refusal wrote %q", lines)
	}
}

// unitSource reads a cgroup of the unit's size, else Go's own count, so no machine's limit decides
func unitSource() func() (int64, int64, string) {
	src := newMemorySource(selfCgroup, cgroupRoot)
	if _, line, _ := src.read(); line == memoryMax-memoryMargin {
		return src.read
	}
	return memorySource{}.read
}

func TestMemorySourceReadsItsCgroup(t *testing.T) {
	dir := t.TempDir()
	proc := filepath.Join(dir, "cgroup")
	unit := filepath.Join(dir, "root", "system.slice", "relay.service")
	if err := os.MkdirAll(unit, 0o755); err != nil {
		t.Fatal(err)
	}
	put := func(path, s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put(proc, "1:name=systemd:/old\n0::/system.slice/relay.service\n")
	put(filepath.Join(unit, "memory.current"), "123456789\n")
	put(filepath.Join(unit, "memory.max"), "268435456\n")
	used, line, from := newMemorySource(proc, filepath.Join(dir, "root")).read()
	if used != 123456789 || line != 256<<20-memoryMargin ||
		from != filepath.Join(unit, "memory.current") {
		t.Errorf("the cgroup read %d past %d from %q", used, line, from)
	}
	put(filepath.Join(unit, "memory.max"), "max\n")
	for name, src := range map[string]memorySource{
		"no limit":    newMemorySource(proc, filepath.Join(dir, "root")),
		"no file":     newMemorySource(filepath.Join(dir, "none"), filepath.Join(dir, "root")),
		"no cgroup 2": newMemorySource(filepath.Join(unit, "memory.current"), dir),
	} {
		if used, line, from := src.read(); used <= 0 || line != MemoryLimit ||
			from != "Go's own count" {
			t.Errorf("%s: read %d past %d from %q, want Go's own count past MemoryLimit", name,
				used, line, from)
		}
	}
}

// inCloseWait counts the goroutines of Go's server asleep in its 500 ms close wait
func inCloseWait() int {
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
	n := 0
	for _, rec := range strings.Split(buf.String(), "\n\n") {
		if !strings.Contains(rec, "closeWriteAndWait") {
			continue
		}
		for _, l := range strings.Split(rec, "\n") {
			if count, _, ok := strings.Cut(l, " @ "); ok {
				v, _ := strconv.Atoi(count)
				n += v
				break
			}
		}
	}
	return n
}

// cutShape is a request whose upload the relay leaves unread, with what its gate answers
type cutShape struct {
	name   string
	line   string
	answer string
	// chunked declares a body by chunks the visitor withholds, else a 1 MiB body trickles in
	chunked bool
	// want is the answer a request gets unless its share or the memory is full
	want int
}

func cutShapes() []cutShape {
	answer := "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Length: 5\r\n" +
		"Connection: close\r\n"
	long := strings.Repeat("q", 1000000)
	return []cutShape{
		{name: "answer", line: "POST /x HTTP/1.1\r\n",
			answer: answer + answerShape("distinct fields", maxGateHeader-1<<10) + "\r\nhello",
			want:   http.StatusOK},
		{name: "long query", line: "POST /x?q=" + long + " HTTP/1.1\r\n",
			answer: answer + "\r\nhello", want: http.StatusOK},
		{name: "long method", line: strings.Repeat("A", len(long)) + " /x HTTP/1.1\r\n",
			answer: answer + "\r\nhello", want: http.StatusOK},
		{name: "refused", line: "POST /x?q=" + long + " HTTP/1.1\r\nTrailer: " +
			trailerKeys(17) + "\r\n", chunked: true, answer: answer + "\r\nhello",
			want: http.StatusRequestHeaderFieldsTooLarge},
	}
}

// request is the shape's request bytes for VM id
func (s cutShape) request(id, tok string) []byte {
	b := s.line + "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: " + id + "\r\nBugnet-Route-Token: " +
		tok + "\r\n"
	if s.chunked {
		b += "Transfer-Encoding: chunked\r\n"
	} else {
		b += "Content-Length: 1048576\r\n"
	}
	return []byte(b + "\r\n")
}

// cutUpload sends a request and trickles its upload until tail past its answer, as the edge does
func cutUpload(addr string, cfg *tls.Config, req []byte, chunked bool,
	tail time.Duration) (int, error) {
	c, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		return 0, err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(req); err != nil {
		return 0, err
	}
	done := make(chan struct{})
	defer close(done)
	if !chunked {
		go func() {
			for {
				select {
				case <-done:
					return
				case <-time.After(time.Millisecond):
				}
				if _, err := c.Write([]byte("b")); err != nil {
					return
				}
			}
		}()
	}
	status, err := bufio.NewReaderSize(c, 4096).ReadString('\n')
	if err != nil {
		return 0, err
	}
	if !chunked {
		time.Sleep(tail)
	}
	f := strings.Fields(status)
	if len(f) < 2 {
		return 0, fmt.Errorf("status line %q", status)
	}
	return strconv.Atoi(f[1])
}

// relayConfig is tlsRelay's address and the TLS settings its client uses, with no session reuse
func relayConfig(t *testing.T, h http.Handler) (string, *tls.Config) {
	addr, client := tlsRelay(t, h)
	cfg := client.Transport.(*http.Transport).TLSClientConfig.Clone()
	cfg.ClientSessionCache = nil
	return addr, cfg
}

// peakMemory samples Go's memory every millisecond until the answered function is called
func peakMemory() func() int64 {
	var peak atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if v := goMemory(); v > peak.Load() {
				peak.Store(v)
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	return func() int64 {
		close(stop)
		<-done
		return peak.Load()
	}
}

// TestCloseWaitStaysInTheCharge checks the budget counts what Go keeps of cut uploads for 500 ms
func TestCloseWaitStaysInTheCharge(t *testing.T) {
	if testing.Short() {
		t.Skip("sends 30 requests of up to 1 MB for each of four shapes")
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(MemoryLimit))
	const n = 30
	for _, s := range cutShapes() {
		t.Run(s.name, func(t *testing.T) {
			rc, tokA, _ := twoVMs(t)
			g := newScriptGate(t, s.answer)
			held := newBudget(heldBudget, vmBudget)
			addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
			req := s.request(vmA, tokA)
			// what an earlier shape left in the close wait would hide what this one keeps
			waitFor(t, "Go's close wait to empty", func() bool { return inCloseWait() == 0 })
			base := settled()
			codes := map[int]int{}
			for range n {
				code, err := cutUpload(addr, cfg, req, s.chunked, 10*time.Millisecond)
				if err != nil || code != s.want && code != http.StatusServiceUnavailable {
					t.Fatalf("a request got %d (%v), want %d or 503", code, err, s.want)
				}
				codes[code]++
			}
			used := held.usedNow()
			waits := inCloseWait()
			kept := settled() - base
			t.Logf("%s: %v, %d connections in the close wait, the relay keeps %.1f MiB and its "+
				"budget holds %.1f MiB", s.name, codes, waits, float64(kept)/(1<<20),
				float64(used)/(1<<20))
			if codes[s.want] == 0 {
				t.Errorf("no request got %d", s.want)
			}
			// each connection Go keeps holds TLS state, buffers and a goroutine beside its charge
			if bound := int64(n*connCost + 4<<20); kept-used > bound {
				t.Errorf("%d requests keep %.1f MiB beside the budget's %.1f MiB, want at most "+
					"%.1f MiB", n, float64(kept-used)/(1<<20), float64(used)/(1<<20),
					float64(bound)/(1<<20))
			}
			waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
		})
	}
}

// edgeRate sends a shape at the edge's rate, 100 a second with a burst of 200, from each VM
func edgeRate(t *testing.T, held *budget, s cutShape, vms, workers int,
	dur time.Duration) (peak, lead int64, codes map[int]int, heads int64) {
	rc := &fakeRoutes{b: &book{}, routes: map[string]routes.Route{}}
	reqs := make([][]byte, vms)
	for i := range vms {
		id := fmt.Sprintf("vm-%020x", i+1)
		tok, hash := mint(t)
		rc.routes[id] = routes.Route{ID: id, Slot: i + 1,
			Addr: netip.AddrFrom4([4]byte{10, 12, 0, byte(2*i + 1)}), Port: GatePort,
			TokenHash: hash}
		reqs[i] = s.request(id, tok)
	}
	g := newScriptGate(t, s.answer)
	addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
	waitFor(t, "Go's close wait to empty", func() bool { return inCloseWait() == 0 })
	base := settled()
	stopPeak := peakMemory()
	stop := make(chan struct{})
	var mu sync.Mutex
	codes = map[int]int{}
	var wg sync.WaitGroup
	deadline := time.Now().Add(dur)
	for i := range vms {
		tokens := make(chan struct{}, 200)
		for range 200 {
			tokens <- struct{}{}
		}
		wg.Go(func() {
			tk := time.NewTicker(10 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tk.C:
					select {
					case tokens <- struct{}{}:
					default:
					}
				}
			}
		})
		for range workers {
			wg.Go(func() {
				for time.Now().Before(deadline) {
					select {
					case <-tokens:
					case <-stop:
						return
					}
					code, _ := cutUpload(addr, cfg, reqs[i], s.chunked, 10*time.Millisecond)
					mu.Lock()
					codes[code]++
					mu.Unlock()
				}
			})
		}
	}
	for _, at := range []time.Duration{dur / 3, dur / 2, 2 * dur / 3} {
		time.Sleep(time.Until(deadline.Add(at - dur)))
		used := held.usedNow()
		lead = max(lead, settled()-base-used)
	}
	time.Sleep(time.Until(deadline))
	close(stop)
	wg.Wait()
	peak = stopPeak()
	waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
	return peak, lead, codes, g.heads.Load()
}

func TestEdgeRateStaysUnderMemoryMax(t *testing.T) {
	if testing.Short() {
		t.Skip("sends at the edge's rate for 2 s from up to 8 VMs for each of four shapes")
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(MemoryLimit))
	shapes := cutShapes()
	one := shapes[1]
	one.name, one.line = "one long line", "POST /x HTTP/1.1\r\n"
	one.answer = strings.Replace(shapes[1].answer, "\r\n\r\n",
		"\r\n"+answerShape("one long line", maxGateHeader-1<<10)+"\r\n", 1)
	for _, c := range []struct {
		s            cutShape
		vms, workers int
	}{{shapes[0], 2, 8}, {one, 8, 5}, {shapes[1], 8, 5}, {shapes[2], 8, 5}} {
		t.Run(c.s.name, func(t *testing.T) {
			peak, lead, codes, heads := edgeRate(t, newBudget(heldBudget, vmBudget), c.s,
				c.vms, c.workers, 2*time.Second)
			t.Logf("%s from %d VMs: %v, %d at the gate, peak %.1f MiB of Go memory, at most "+
				"%.1f MiB beside the budget", c.s.name, c.vms, codes, heads,
				float64(peak)/(1<<20), float64(lead)/(1<<20))
			// a VM whose own close waits fill its share gets 503, but its answers were read
			if heads == 0 {
				t.Error("no request reached the gate")
			}
			if peak >= memoryMax {
				t.Errorf("Go's memory peaked at %.1f MiB, past the unit's MemoryMax",
					float64(peak)/(1<<20))
			}
			// big headers in their parse, bigReads of about 3 MiB, and TLS buffers are not charged
			if lead > 48<<20 {
				t.Errorf("the relay kept %.1f MiB beside its budget", float64(lead)/(1<<20))
			}
		})
	}
}

// TestBackstopHoldsTheCloseWaitAlone keeps cut uploads of big answers with no budget at all
func TestBackstopHoldsTheCloseWaitAlone(t *testing.T) {
	if testing.Short() {
		t.Skip("keeps up to 200 MiB in Go's close wait")
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(MemoryLimit))
	s := cutShapes()[0]
	rc, tokA, _ := twoVMs(t)
	g := newScriptGate(t, s.answer)
	held := newBudget(1<<40, 1<<40)
	held.mem = newBackstop(unitSource(), time.Now, debug.FreeOSMemory)
	addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
	req := s.request(vmA, tokA)
	waitFor(t, "Go's close wait to empty", func() bool { return inCloseWait() == 0 })
	_ = settled()
	stopPeak := peakMemory()
	var mu sync.Mutex
	codes := map[int]int{}
	var wg sync.WaitGroup
	deadline := time.Now().Add(10 * time.Second)
	refused := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return codes[http.StatusServiceUnavailable] > 0
	}
	// six senders with the edge's 50 ms tail keep about 50 answers of 7 MiB in Go's close wait
	for range 6 {
		wg.Go(func() {
			for n := 0; n < 25 || !refused() && time.Now().Before(deadline); n++ {
				code, err := cutUpload(addr, cfg, req, false, 50*time.Millisecond)
				if err != nil || code != s.want && code != http.StatusServiceUnavailable {
					t.Errorf("a request got %d (%v), want %d or 503", code, err, s.want)
					return
				}
				mu.Lock()
				codes[code]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	peak := stopPeak()
	t.Logf("answers of %d lines with no budget: %v, peak %.1f MiB of Go memory",
		strings.Count(s.answer, "\n"), codes, float64(peak)/(1<<20))
	if codes[http.StatusServiceUnavailable] == 0 || codes[s.want] == 0 {
		t.Errorf("the backstop refused %d, want some refused and some answered",
			codes[http.StatusServiceUnavailable])
	}
	if peak >= memoryMax {
		t.Errorf("Go's memory peaked at %.1f MiB, past the unit's MemoryMax",
			float64(peak)/(1<<20))
	}
	waitFor(t, "the backstop to pass again", func() bool { return held.mem.full(0) == nil })
}

// TestConnectionHoldsItsChargeUntilGoLetsGo checks a charge lasts while Go's server keeps it
func TestConnectionHoldsItsChargeUntilGoLetsGo(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	gate := httptest.NewServer(okGate)
	t.Cleanup(gate.Close)
	held := newBudget(1<<30, 1<<30)
	addr, client := tlsRelay(t, newHandler(rc, toGate(gate), held))
	tr := client.Transport.(*http.Transport)
	send := func(path string) *http.Response {
		t.Helper()
		q, _ := http.NewRequest(http.MethodGet, "https://"+addr+path, nil)
		q.Header.Set(HeaderVM, vmA)
		q.Header.Set(HeaderToken, tokA)
		resp, err := client.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp
	}
	if resp := send("/x"); resp.StatusCode != http.StatusOK || resp.Close {
		t.Fatalf("a short request gave %d, closing %v", resp.StatusCode, resp.Close)
	}
	waitFor(t, "the idle connection's charge", func() bool { return held.usedNow() == idleCost })
	held.mu.Lock()
	if len(held.byVM) != 0 {
		t.Errorf("an idle connection holds %v of the VMs' shares", held.byVM)
	}
	held.mu.Unlock()
	tr.CloseIdleConnections()
	waitFor(t, "the closed connection's charge to go", func() bool { return held.usedNow() == 0 })
	// a line Go keeps while its connection idles ends the connection with its answer
	if resp := send("/x?q=" + strings.Repeat("q", longLine)); resp.StatusCode != http.StatusOK ||
		!resp.Close {
		t.Errorf("a long line gave %d, closing %v, want its connection closed", resp.StatusCode,
			resp.Close)
	}
	waitFor(t, "the long line's charge to go", func() bool { return held.usedNow() == 0 })
	// the relay's own refusal of a long line ends its connection too
	q, _ := http.NewRequest(http.MethodGet, "https://"+addr+"/x?q="+strings.Repeat("q", longLine),
		nil)
	q.Header.Set(HeaderVM, vmA)
	q.Header.Set(HeaderToken, "x")
	resp, err := client.Do(q)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !resp.Close {
		t.Errorf("a long line with a bad token gave %d, closing %v", resp.StatusCode, resp.Close)
	}
	waitFor(t, "the refused long line's charge to go", func() bool { return held.usedNow() == 0 })
}

// TestEarlyAnswerReachesTheEdge sends a POST whose body never comes to a gate that answers at once
func TestEarlyAnswerReachesTheEdge(t *testing.T) {
	rc, tokA, _ := twoVMs(t)
	for name, answer := range map[string]string{
		"with a body": "HTTP/1.1 413 Content Too Large\r\nBugnet-Gate-Response: 1\r\n" +
			"Content-Length: 5\r\nConnection: close\r\n\r\nlarge",
		"empty": "HTTP/1.1 413 Content Too Large\r\nBugnet-Gate-Response: 1\r\n" +
			"Content-Length: 0\r\nConnection: close\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			g := newScriptGate(t, answer)
			held := newBudget(1<<30, 1<<30)
			addr, cfg := relayConfig(t, newHandler(rc, g.dial, held))
			c, err := tls.Dial("tcp", addr, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if _, err := io.WriteString(c, "POST /upload HTTP/1.1\r\nHost: h1.hosts.bugnet.sh\r\n"+
				"Bugnet-Vm: "+vmA+"\r\nBugnet-Route-Token: "+tokA+
				"\r\nContent-Length: 100000000\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil || resp.StatusCode != http.StatusRequestEntityTooLarge ||
				resp.Header.Get("Bugnet-Gate-Response") != "1" {
				t.Fatalf("3 s after the gate answered, the client has %v (%v)", resp, err)
			}
			_ = c.Close()
			waitFor(t, "the budget to empty", func() bool { return held.usedNow() == 0 })
		})
	}
}

func TestHandlerHasABackstop(t *testing.T) {
	var lines []string
	logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { logf = func(string, ...any) {} })
	h, ok := Handler(&fakeRoutes{b: &book{}}, nil).(*handler)
	if !ok || h.held.mem == nil || h.held.total != heldBudget || h.held.perVM != vmBudget ||
		h.held.idleMax != 32<<20 {
		t.Fatalf("Handler made %#v, want the budget's sizes and a backstop", h)
	}
	_, line, from := newMemorySource(selfCgroup, cgroupRoot).read()
	want := fmt.Sprintf("relay: new requests get 503 while %s is past %d MiB", from, line>>20)
	if len(lines) != 1 || lines[0] != want {
		t.Errorf("Handler wrote %q, want %q", lines, want)
	}
}
