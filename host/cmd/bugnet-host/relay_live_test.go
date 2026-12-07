//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/relay"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// TestMain also runs this binary as bugnet-host relay, which the live test's relay unit starts
func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == relayKind {
		os.Exit(run(os.Args[1:], os.Stderr))
	}
	os.Exit(m.Run())
}

// The places the live relay test makes and removes
const (
	liveBin    = "/usr/local/lib/bugnet-host-relay-test"
	liveSock   = "/run/bugnet-host-relay-test"
	liveDropIn = "/run/systemd/system/bugnet-host-relay.service.d"
	liveUnits  = "/etc/systemd/system"
	liveName   = relayName
	liveVM     = "vm-0123456789abcdef0123"
	// relayCertDir is the folder the relay unit binds, host.toml's relay.cert_dir (ruling R37)
	relayCertDir = "/var/lib/bugnet-host/relay"
)

var relayUnits = []string{"bugnet-host-relay.socket", "bugnet-host-relay.service"}

func TestRelayUnitLive(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" || os.Geteuid() != 0 {
		t.Skip("runs as root on the self host through host-test.sh")
	}
	u, err := user.Lookup("bnrelay")
	if err != nil {
		t.Fatal(err)
	}
	gid, _ := strconv.Atoi(u.Gid)
	for _, unit := range relayUnits {
		if exec.Command("systemctl", "is-active", "-q", unit).Run() == nil {
			t.Fatalf("%s runs already, the test would replace it", unit)
		}
	}
	t.Cleanup(func() { _, _ = systemctl(t, "daemon-reload") })
	for _, unit := range relayUnits {
		swapFile(t, filepath.Join(liveUnits, unit), readFile(t, "../deploy-host/systemd/"+unit))
	}
	listen := listenAddr(t)

	bin := filepath.Join(liveBin, "bugnet-host")
	if err := os.MkdirAll(liveBin, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(liveBin) })
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bin, readFile(t, self), 0o755); err != nil {
		t.Fatal(err)
	}

	relayFolder(t, gid)
	chainA, keyA, leafA := selfSigned(t, 1)
	putPair(t, chainA, keyA)

	var gateMu sync.Mutex
	var gateSaw []string
	// a small receive buffer leaves a stream's last frame queued at the relay until the gate reads
	lc := net.ListenConfig{Control: func(_, _ string, raw syscall.RawConn) error {
		var serr error
		if err := raw.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4<<10)
		}); err != nil {
			return err
		}
		return serr
	}}
	gateLn, err := lc.Listen(context.Background(), "tcp4",
		"127.0.0.1:"+strconv.Itoa(relay.GatePort))
	if err != nil {
		t.Fatal(err)
	}
	// closes carries how the relay ended a gate connection the gate took from its server
	closes := make(chan gateEnd, 4)
	// streamRead lets the stream's gate read, and streamHold keeps its end open until closed
	streamRead, streamHold := make(chan struct{}), make(chan struct{})
	gate := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		gateMu.Lock()
		gateSaw = append(gateSaw, q.Header.Get(relay.HeaderVM))
		gateMu.Unlock()
		if answer, ok := rawAnswers[q.URL.Path]; ok {
			var read, hold chan struct{}
			if q.URL.Path == "/ws" {
				read, hold = streamRead, streamHold
			}
			rawGate(w, answer, read, hold, closes)
			return
		}
		w.Header().Set("Bugnet-Gate-Response", "1")
		_, _ = io.WriteString(w, "gate")
	}), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = gate.Serve(gateLn) }()
	t.Cleanup(func() { _ = gate.Close() })
	gateHits := func() []string {
		gateMu.Lock()
		defer gateMu.Unlock()
		return slices.Clone(gateSaw)
	}

	token, hash := liveToken(t)
	sock := filepath.Join(liveSock, "routes.sock")
	serveRoutes(t, sock, gid, routes.Route{ID: liveVM, Addr: netip.MustParseAddr("127.0.0.1"),
		Port: relay.GatePort, TokenHash: hash})

	if err := os.MkdirAll(liveDropIn, 0o755); err != nil {
		t.Fatal(err)
	}
	dropIn := filepath.Join(liveDropIn, "live-test.conf")
	conf := "[Service]\nExecStart=\nExecStart=" + bin + " relay -cert-dir " + relayCertDir +
		" -routes " + sock + "\n"
	if err := os.WriteFile(dropIn, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Remove(dropIn)
		_ = os.Remove(liveDropIn)
	})
	t.Cleanup(func() {
		if t.Failed() {
			out, _ := exec.Command("journalctl", "-u", "bugnet-host-relay.service", "-n", "40",
				"--no-pager").CombinedOutput()
			t.Logf("the relay's journal\n%s", out)
		}
		_, _ = systemctl(t, append([]string{"stop"}, relayUnits...)...)
		_, _ = systemctl(t, append([]string{"reset-failed"}, relayUnits...)...)
	})
	mustSystemctl(t, "daemon-reload")
	mustSystemctl(t, "start", "bugnet-host-relay.socket")

	t.Run("exposure under 2.0", func(t *testing.T) {
		out, err := exec.Command("systemd-analyze", "security", "--no-pager",
			"bugnet-host-relay.service").CombinedOutput()
		m := regexp.MustCompile(`Overall exposure level for bugnet-host-relay\.service: ([0-9.]+)`).
			FindSubmatch(out)
		if err != nil || m == nil {
			t.Fatalf("systemd-analyze security: %v\n%s", err, out)
		}
		for _, line := range strings.Split(string(out), "\n") {
			if strings.HasPrefix(line, "✗") || strings.Contains(line, "Overall") {
				t.Log(strings.Join(strings.Fields(line), " "))
			}
		}
		if score, _ := strconv.ParseFloat(string(m[1]), 64); score >= 2.0 {
			t.Errorf("exposure %.1f, want under 2.0", score)
		}
	})

	pool := x509.NewCertPool()
	pool.AddCert(leafA)
	chainB, keyB, leafB := selfSigned(t, 2)
	pool.AddCert(leafB)
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: liveName},
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp4", listen)
		},
		DisableKeepAlives: true,
		// as the edge's transport, which takes HTTP/2 wherever the relay offers it
		ForceAttemptHTTP2: true,
	}}
	send := func(t *testing.T, vm, tok string) *http.Response {
		t.Helper()
		q, _ := http.NewRequest(http.MethodGet, "https://"+liveName+"/x", nil)
		q.Header.Set(relay.HeaderVM, vm)
		q.Header.Set(relay.HeaderToken, tok)
		resp, err := client.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(b))
		return resp
	}

	t.Run("routes to the gate with the core's pair", func(t *testing.T) {
		resp := send(t, liveVM, token)
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || string(b) != "gate" ||
			resp.Header.Get("Bugnet-Gate-Response") != "1" {
			t.Fatalf("got %d %q %v", resp.StatusCode, b, resp.Header)
		}
		if resp.Proto != "HTTP/1.1" {
			t.Errorf("the relay spoke %s, want HTTP/1.1 alone", resp.Proto)
		}
		if got := resp.TLS.PeerCertificates[0].SerialNumber.Int64(); got != 1 {
			t.Errorf("the relay served serial %d, want the pair the core wrote", got)
		}
		if hits := gateHits(); !slices.Equal(hits, []string{liveVM}) {
			t.Errorf("the gate saw %v", hits)
		}
	})
	t.Run("reads its own cgroup's memory", func(t *testing.T) {
		// under the unit's sandbox the backstop reads memory.current, not Go's own count
		id, err := systemctl(t, "show", "-p", "InvocationID", "--value",
			"bugnet-host-relay.service")
		if err != nil || strings.TrimSpace(id) == "" {
			t.Fatalf("no invocation of the relay: %q %v", id, err)
		}
		want := "relay: new requests get 503 while " +
			"/sys/fs/cgroup/system.slice/bugnet-host-relay.service/memory.current is past 208 MiB"
		var out []byte
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
			out, _ = exec.Command("journalctl", "_SYSTEMD_INVOCATION_ID="+strings.TrimSpace(id),
				"-o", "cat", "--no-pager").CombinedOutput()
			if bytes.Contains(out, []byte(want)) {
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Errorf("the relay's journal lacks %q\n%s", want, out)
	})
	t.Run("fixes the buffers of its sockets", func(t *testing.T) {
		c, err := tls.Dial("tcp4", listen, &tls.Config{RootCAs: pool, ServerName: liveName})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		// the relay accepts the connection once its handshake is done, so ss can see it now
		port := strconv.Itoa(c.LocalAddr().(*net.TCPAddr).Port)
		// the kernel doubles the relay's buffer of 128 KiB, and the accepted socket inherits it
		const want = "rb262144"
		for _, args := range [][]string{
			{"-Htlmn", "sport = :443"},
			{"-Htmn", "state", "established", "sport = :443 and dport = :" + port},
		} {
			out, err := exec.Command("ss", args...).CombinedOutput()
			if err != nil || !bytes.Contains(out, []byte(want)) {
				t.Errorf("ss %s shows no %s: %v\n%s", strings.Join(args, " "), want, err, out)
			}
		}
	})
	t.Run("refuses a bad token and a gone VM", func(t *testing.T) {
		other, _ := liveToken(t)
		if resp := send(t, liveVM, other); resp.StatusCode != http.StatusForbidden ||
			resp.Header.Get("Bugnet-Gate-Response") != "" {
			t.Errorf("a wrong token gave %d %v", resp.StatusCode, resp.Header)
		}
		if resp := send(t, "vm-ffffffffffffffffffff", token); resp.StatusCode !=
			http.StatusBadGateway || resp.Header.Get("Bugnet-Gate-Response") != "" {
			t.Errorf("an unknown VM gave %d %v", resp.StatusCode, resp.Header)
		}
		if hits := gateHits(); len(hits) != 1 {
			t.Errorf("refused requests reached the gate: %v", hits)
		}
	})
	t.Run("sees its folder alone and runs with no rights", func(t *testing.T) {
		out, err := systemctl(t, "show", "-p", "MainPID", "--value", "bugnet-host-relay.service")
		pid, _ := strconv.Atoi(strings.TrimSpace(out))
		if err != nil || pid <= 0 {
			t.Fatalf("no relay process: %q %v", out, err)
		}
		root := filepath.Join("/proc", strconv.Itoa(pid), "root")
		entries, err := os.ReadDir(filepath.Join(root, "var/lib/bugnet-host"))
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		if !slices.Equal(names, []string{filepath.Base(relayCertDir)}) {
			t.Errorf("the relay sees %v in /var/lib/bugnet-host, want its folder alone", names)
		}
		status := readFile(t, filepath.Join("/proc", strconv.Itoa(pid), "status"))
		for _, want := range []string{
			"Uid:\t" + strings.Repeat(u.Uid+"\t", 3) + u.Uid + "\n",
			"CapEff:\t0000000000000000\n", "CapPrm:\t0000000000000000\n", "NoNewPrivs:\t1\n",
		} {
			if !bytes.Contains(status, []byte(want)) {
				t.Errorf("the relay's status lacks %q", want)
			}
		}
	})
	t.Run("closes its gate sockets as it sets them up", func(t *testing.T) {
		// a request's gate gets a reset, so SO_LINGER works under the unit's sandbox
		q, _ := http.NewRequest(http.MethodGet, "https://"+liveName+"/reset", nil)
		q.Header.Set(relay.HeaderVM, liveVM)
		q.Header.Set(relay.HeaderToken, token)
		resp, err := client.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("the request gave %d", resp.StatusCode)
		}
		if e := <-closes; !errors.Is(e.err, syscall.ECONNRESET) {
			t.Errorf("the request's gate read %d bytes and then %v, want a reset", e.n, e.err)
		}
		// a stream's gate takes its last frame and an end, and the relay then lets go of the socket
		defer close(streamHold)
		c, err := tls.Dial("tcp4", listen, &tls.Config{RootCAs: pool, ServerName: liveName})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if _, err := io.WriteString(c, "GET /ws HTTP/1.1\r\nHost: "+liveName+"\r\n"+
			relay.HeaderVM+": "+liveVM+"\r\n"+relay.HeaderToken+": "+token+"\r\n"+
			"Connection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		up, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || up.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("the upgrade gave %v (%v)", up, err)
		}
		const frame = 32 << 10
		if _, err := c.Write(bytes.Repeat([]byte("f"), frame)); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		out, err := systemctl(t, "show", "-p", "MainPID", "--value", "bugnet-host-relay.service")
		pid := strings.TrimSpace(out)
		if err != nil || pid == "" || pid == "0" {
			t.Fatalf("no relay process: %q %v", out, err)
		}
		held := func() (bool, []byte) {
			ss, err := exec.Command("ss", "-Htanp", "dport = :"+strconv.Itoa(relay.GatePort)).
				CombinedOutput()
			if err != nil {
				t.Fatalf("ss: %v\n%s", err, ss)
			}
			return bytes.Contains(ss, []byte("pid="+pid+",")), ss
		}
		// the drain reads the queue the gate has not taken, and keeps the socket while it waits
		time.Sleep(time.Second)
		if ok, ss := held(); !ok {
			t.Errorf("the relay let go of a stream's gate socket that still queues its frame\n%s",
				ss)
		}
		close(streamRead)
		if e := <-closes; e.n != frame || e.err != nil {
			t.Errorf("the stream's gate read %d bytes and then %v, want %d and the end", e.n,
				e.err, frame)
		}
		// the gate keeps its end open, so only the relay's close takes the socket from it
		for end := time.Now().Add(3 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			ok, ss := held()
			if !ok {
				break
			}
			if time.Now().After(end) {
				t.Fatalf("the relay still holds a gate socket 3 s after its gate took all\n%s", ss)
			}
		}
		// a close option or a queue read the sandbox refused would have written its line
		id, _ := systemctl(t, "show", "-p", "InvocationID", "--value",
			"bugnet-host-relay.service")
		journal, _ := exec.Command("journalctl", "_SYSTEMD_INVOCATION_ID="+strings.TrimSpace(id),
			"-o", "cat", "--no-pager").CombinedOutput()
		for _, bad := range []string{"relay: a gate socket's close options",
			"relay: a stream gate socket's queue"} {
			if bytes.Contains(journal, []byte(bad)) {
				t.Errorf("the relay's journal holds %q\n%s", bad, journal)
			}
		}
	})
	t.Run("serves a new pair within 10 s", func(t *testing.T) {
		putPair(t, chainB, keyB)
		deadline := time.Now().Add(20 * time.Second)
		for {
			c, err := tls.Dial("tcp4", listen, &tls.Config{RootCAs: pool, ServerName: liveName})
			if err == nil {
				got := c.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
				_ = c.Close()
				if got == 2 {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("the relay still serves the old pair 20 s on: %v", err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	})
}

// rawAnswers are the answers a gate writes on a connection it takes from its server, by path
var rawAnswers = map[string]string{
	"/reset": "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\nContent-Length: 0\r\n\r\n",
	"/ws": "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n" +
		"Upgrade: websocket\r\n\r\n",
}

// gateEnd is what a gate read after its answer, and how its read ended
type gateEnd struct {
	n   int64
	err error
}

// rawGate answers on the connection it takes from the gate's server, then reads it to its end
func rawGate(w http.ResponseWriter, answer string, read, hold chan struct{}, ends chan<- gateEnd) {
	c, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		ends <- gateEnd{err: err}
		return
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := io.WriteString(c, answer); err != nil {
		ends <- gateEnd{err: err}
		return
	}
	// a stream's gate reads once read closes and keeps its end open until hold closes
	waitClosed(read)
	n, err := io.Copy(io.Discard, brw.Reader)
	ends <- gateEnd{n, err}
	waitClosed(hold)
}

// waitClosed waits for ch to close, 15 s at most, and not at all for a nil ch
func waitClosed(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case <-ch:
	case <-time.After(15 * time.Second):
	}
}

func systemctl(t *testing.T, args ...string) (string, error) {
	t.Helper()
	out, err := exec.Command("systemctl", args...).CombinedOutput()
	return string(out), err
}

func mustSystemctl(t *testing.T, args ...string) {
	t.Helper()
	if out, err := systemctl(t, args...); err != nil {
		t.Fatalf("systemctl %v: %v\n%s", args, err, out)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// swapFile puts b at path for the test, and the file that was there, or none, back after
func swapFile(t *testing.T, path string, b []byte) {
	t.Helper()
	old, err := os.ReadFile(path)
	had := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if had {
			if err := os.WriteFile(path, old, 0o644); err != nil {
				t.Errorf("restore %s: %v", path, err)
			}
			return
		}
		_ = os.Remove(path)
	})
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// listenAddr is the relay socket unit's one ListenStream address
func listenAddr(t *testing.T) string {
	t.Helper()
	m := regexp.MustCompile(`(?m)^ListenStream=(\S+)$`).FindSubmatch(
		readFile(t, "../deploy-host/systemd/bugnet-host-relay.socket"))
	if m == nil {
		t.Fatal("the socket unit has no ListenStream")
	}
	return string(m[1])
}

// relayFolder makes the relay's folder as ruling R37 has it, unless it is there already
func relayFolder(t *testing.T, gid int) {
	t.Helper()
	fi, err := os.Lstat(relayCertDir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := os.Mkdir(relayCertDir, 0o750); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(relayCertDir) })
		if err := os.Chown(relayCertDir, 0, gid); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(relayCertDir, 0o750); err != nil {
			t.Fatal(err)
		}
	case err != nil:
		t.Fatal(err)
	default:
		st := fi.Sys().(*syscall.Stat_t)
		if !fi.IsDir() || fi.Mode().Perm() != 0o750 || st.Uid != 0 || int(st.Gid) != gid {
			t.Fatalf("%s is %v %d:%d, want a folder 0750 of root in group bnrelay",
				relayCertDir, fi.Mode(), st.Uid, st.Gid)
		}
		gateFile := filepath.Join(relayCertDir, hostcfg.GateCertFile)
		if old, err := os.ReadFile(gateFile); err == nil {
			t.Cleanup(func() { _ = core.WriteGateFile(relayCertDir, old) })
		} else {
			t.Cleanup(func() { _ = os.Remove(gateFile) })
		}
	}
}

// putPair writes the pair as PutGateCertificate does
func putPair(t *testing.T, chain, key []byte) {
	t.Helper()
	b, err := core.GateFile(chain, key, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := core.WriteGateFile(relayCertDir, b); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(relayCertDir, hostcfg.GateCertFile))
	if err != nil || fi.Mode().Perm() != 0o640 {
		t.Fatalf("the gate file is %v: %v", fi.Mode(), err)
	}
}

// serveRoutes runs the core's route socket with one route until the test ends
func serveRoutes(t *testing.T, sock string, gid int, rt routes.Route) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(sock), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- routes.Serve(ctx, sock, func(id string) (routes.Route, bool) {
			return rt, id == rt.ID
		}, func(string) error { return nil })
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("the route socket: %v", err)
		}
		_ = os.RemoveAll(filepath.Dir(sock))
	})
	for i := 0; ; i++ {
		fi, err := os.Lstat(sock)
		if err == nil && fi.Mode().Perm() == 0o660 {
			st := fi.Sys().(*syscall.Stat_t)
			if st.Uid != 0 || int(st.Gid) != gid {
				t.Fatalf("the route socket is %d:%d, want root in group bnrelay", st.Uid, st.Gid)
			}
			return
		}
		if i == 500 {
			t.Fatal("the route socket never listened")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func liveToken(t *testing.T) (string, string) {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(raw), hex.EncodeToString(sum[:])
}
