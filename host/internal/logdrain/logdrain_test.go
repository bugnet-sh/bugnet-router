package logdrain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const testID = "vm-0123456789abcdef0123"

// core is the core's end of the drain's socket, a listener Run dials
type core struct {
	t   *testing.T
	l   *net.UnixListener
	dir string
}

// startDrain runs Run against a fresh socket and log folder until the test ends
func startDrain(t *testing.T, perMinute int, capBytes int64, maxPipes int) *core {
	t.Helper()
	old := redial
	redial = 20 * time.Millisecond
	t.Cleanup(func() { redial = old })
	dir, err := os.MkdirTemp("", "ld")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, sock, filepath.Join(dir, "logs"), perMinute, capBytes, maxPipes)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run ended with %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Run did not stop with its context")
		}
	})
	return &core{t: t, l: l, dir: dir}
}

// accept takes the drain's connection
func (c *core) accept() *net.UnixConn {
	c.t.Helper()
	_ = c.l.SetDeadline(time.Now().Add(5 * time.Second))
	conn, err := c.l.AcceptUnix()
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// fifo makes a named pipe and opens its read end as the core does, and its write end
func (c *core) fifo(name string) (*os.File, *os.File) {
	c.t.Helper()
	p := filepath.Join(c.dir, name)
	if err := unix.Mkfifo(p, 0o600); err != nil {
		c.t.Fatal(err)
	}
	rfd, err := unix.Open(p, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		c.t.Fatal(err)
	}
	w, err := os.OpenFile(p, os.O_WRONLY, 0)
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = w.Close() })
	return os.NewFile(uintptr(rfd), p), w
}

// pass hands the drain a read end, closing the core's copy as the core may
func (c *core) pass(conn *net.UnixConn, id string, p Pipe, r *os.File) {
	c.t.Helper()
	if err := Pass(conn, id, p, r); err != nil {
		c.t.Fatal(err)
	}
	_ = r.Close()
}

// lines reads a log file's lines, none while it is missing
func (c *core) lines(name string) []string {
	c.t.Helper()
	b, err := os.ReadFile(filepath.Join(c.dir, "logs", name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		c.t.Fatal(err)
	}
	if len(b) > 0 && b[len(b)-1] != '\n' {
		c.t.Fatalf("%s ends inside a line", name)
	}
	return strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
}

// waitLines waits until a log file holds n lines and checks it stays so
func (c *core) waitLines(name string, n int) []string {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(c.lines(name)) < n {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s holds %d lines, not %d", name, len(c.lines(name)), n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	got := c.lines(name)
	if len(got) != n {
		c.t.Fatalf("%s holds %d lines, not %d: %.80q", name, len(got), n, got)
	}
	return got
}

func writeLines(t *testing.T, w *os.File, n int, format string) {
	t.Helper()
	var b bytes.Buffer
	for i := range n {
		fmt.Fprintf(&b, format, i)
	}
	if _, err := w.Write(b.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func TestLogDrainCaps(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 8)
	conn := c.accept()
	r, w := c.fifo("log")
	c.pass(conn, testID, PipeLog, r)
	start := time.Now()
	writeLines(t, w, 10000, "line %05d\n")
	_ = w.Close()
	got := c.waitLines(testID, 50)
	if time.Since(start) > time.Minute {
		t.Fatal("the lines took over a minute")
	}
	for i, l := range got {
		if l != fmt.Sprintf("line %05d", i) {
			t.Fatalf("line %d is %q, the drain kept other lines than the first 50", i, l)
		}
	}

	// A clock a minute apart per line lets every line through, so only the cap holds the file
	dir := t.TempDir()
	now := time.Unix(1733300000, 0)
	f, err := openLog(dir, testID, PerMinute, CapBytes/2, func() time.Time {
		now = now.Add(time.Minute)
		return now
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.close() }()
	long := []byte(strings.Repeat("x", MaxLine-1) + "\n")
	for i := range 1000 {
		line := append([]byte(fmt.Sprintf("%04d ", i)), long[5:]...)
		if err := f.keep(line); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(filepath.Join(dir, testID))
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > CapBytes/2 {
			t.Fatalf("after %d lines the file holds %d bytes, over %d", i+1, info.Size(),
				CapBytes/2)
		}
	}
	b, err := os.ReadFile(filepath.Join(dir, testID))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasSuffix(b, append([]byte("0999 "), long[5:]...)) || b[len(b)-1] != '\n' {
		t.Fatal("the file does not end with the newest line")
	}
	if !bytes.HasPrefix(b, []byte("09")) {
		t.Fatalf("the file starts inside a line: %q", b[:8])
	}
}

func TestLogLimiterSlides(t *testing.T) {
	now := time.Unix(1733300000, 0)
	f, err := openLog(t.TempDir(), testID, 50, CapBytes/2, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.close() }()
	kept := 0
	try := func(n int) {
		for range n {
			before := f.size
			if err := f.keep([]byte("a line\n")); err != nil {
				t.Fatal(err)
			}
			if f.size > before {
				kept++
			}
		}
	}
	try(10000)
	if kept != 50 {
		t.Fatalf("kept %d of 10,000 lines in one instant", kept)
	}
	now = now.Add(59 * time.Second)
	try(10)
	if kept != 50 {
		t.Fatalf("kept %d lines 59 s on", kept)
	}
	now = now.Add(time.Second)
	try(100)
	if kept != 100 {
		t.Fatalf("kept %d lines a minute on, want 100", kept)
	}
}

func TestLogAndMetricsKeepFilesOfTheirOwn(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 8)
	conn := c.accept()
	lr, lw := c.fifo("log")
	mr, mw := c.fifo("metrics")
	c.pass(conn, testID, PipeLog, lr)
	c.pass(conn, testID, PipeMetrics, mr)
	writeLines(t, lw, 3, "warn %d\n")
	writeLines(t, mw, 2, `{"metrics":%d}`+"\n")
	if got := c.waitLines(testID, 3); got[2] != "warn 2" {
		t.Fatalf("the log holds %q", got)
	}
	if got := c.waitLines(testID+".metrics", 2); got[1] != `{"metrics":1}` {
		t.Fatalf("the metrics hold %q", got)
	}
}

func TestLongLinesAreCut(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 8)
	conn := c.accept()
	r, w := c.fifo("log")
	c.pass(conn, testID, PipeLog, r)
	long := strings.Repeat("y", 40<<10)
	if _, err := fmt.Fprintf(w, "%s\nshort\nlast without a newline", long); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	got := c.waitLines(testID, 3)
	if got[0] != long[:MaxLine] || got[1] != "short" || got[2] != "last without a newline" {
		t.Fatalf("lines of %d, %q and %q", len(got[0]), got[1], got[2])
	}
}

func TestDrainKeepsPipesAcrossCoreRestarts(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 8)
	first := c.accept()
	r, w := c.fifo("log")
	c.pass(first, testID, PipeLog, r)
	writeLines(t, w, 1, "before %d\n")
	c.waitLines(testID, 1)
	_ = first.Close()
	second := c.accept()
	writeLines(t, w, 1, "after %d\n")
	if got := c.waitLines(testID, 2); got[1] != "after 0" {
		t.Fatalf("the log holds %q", got)
	}
	other := "vm-ffffffffffffffffffff"
	r2, w2 := c.fifo("log2")
	c.pass(second, other, PipeLog, r2)
	writeLines(t, w2, 1, "new core %d\n")
	c.waitLines(other, 1)
}

func TestDrainReplacesAPipeAndHoldsItsCap(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 1)
	conn := c.accept()
	r1, w1 := c.fifo("one")
	c.pass(conn, testID, PipeLog, r1)
	r2, w2 := c.fifo("two")
	c.pass(conn, testID, PipeLog, r2)
	r3, w3 := c.fifo("three")
	c.pass(conn, "vm-ffffffffffffffffffff", PipeLog, r3)
	// The drain takes messages in order, so once the third is dropped the first is replaced
	for _, tc := range []struct {
		name string
		w    *os.File
	}{{"a pipe past the cap", w3}, {"the replaced pipe", w1}} {
		if !readerGoes(t, tc.w) {
			t.Errorf("the drain still reads %s", tc.name)
		}
	}
	writeLines(t, w2, 1, "kept %d\n")
	c.waitLines(testID, 1)
}

// readerGoes says whether writes to w fail once the drain drops the pipe's only read end
func readerGoes(t *testing.T, w *os.File) bool {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := w.Write([]byte("x\n")); errors.Is(err, syscall.EPIPE) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func TestDrainWaitsForAWriter(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the wait for a first writer uses Linux pipe poll semantics")
	}
	c := startDrain(t, PerMinute, CapBytes, 8)
	conn := c.accept()
	p := filepath.Join(c.dir, "late")
	if err := unix.Mkfifo(p, 0o600); err != nil {
		t.Fatal(err)
	}
	rfd, err := unix.Open(p, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.pass(conn, testID, PipeLog, os.NewFile(uintptr(rfd), p))
	time.Sleep(300 * time.Millisecond)
	// A non-blocking open fails with ENXIO, not a hang, once no read end is left
	wfd, err := unix.Open(p, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("the drain let the pipe go before its writer came: %v", err)
	}
	w := os.NewFile(uintptr(wfd), p)
	writeLines(t, w, 2, "late %d\n")
	_ = w.Close()
	c.waitLines(testID, 2)
}

func TestDrainTakesPipesAlone(t *testing.T) {
	c := startDrain(t, PerMinute, CapBytes, 8)
	conn := c.accept()
	f, err := os.Create(filepath.Join(c.dir, "plain"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("not a pipe\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	c.pass(conn, testID, PipeLog, f)
	r, w := c.fifo("log")
	other := "vm-ffffffffffffffffffff"
	c.pass(conn, other, PipeLog, r)
	writeLines(t, w, 1, "pipe %d\n")
	c.waitLines(other, 1)
	if got := c.lines(testID); got != nil {
		t.Fatalf("the drain read a plain file into %q", got)
	}
}

func TestPassRefusesBadNames(t *testing.T) {
	a, b, err := unixPair()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close(); _ = b.Close() }()
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	for _, id := range []string{"", ".", "..", "../x", "a/b", "A", "vm-" + strings.Repeat("a", 62),
		"vm-x.metrics", "-vm"} {
		if err := Pass(a, id, PipeLog, f); err == nil {
			t.Errorf("Pass took the id %q", id)
		}
	}
	if err := Pass(a, testID, Pipe('z'), f); err == nil {
		t.Error("Pass took pipe z")
	}
	if err := Pass(a, testID, PipeMetrics, f); err != nil {
		t.Errorf("Pass refused a good id: %v", err)
	}
}

// unixPair is two connected Unix stream sockets
func unixPair() (*net.UnixConn, *net.UnixConn, error) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return nil, nil, err
	}
	conn := func(fd int) (*net.UnixConn, error) {
		f := os.NewFile(uintptr(fd), "pair")
		defer func() { _ = f.Close() }()
		c, err := net.FileConn(f)
		if err != nil {
			return nil, err
		}
		return c.(*net.UnixConn), nil
	}
	a, err := conn(fds[0])
	if err != nil {
		return nil, nil, err
	}
	b, err := conn(fds[1])
	return a, b, err
}
