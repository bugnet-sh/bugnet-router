//go:build linux

package helper

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"golang.org/x/sys/unix"
)

// testUID is the helper uid of slot 0, which the brief names for this test
const testUID = 201000

// probeKind runs one forbidden call under the filter, see probe
const probeKind = "helper-probe"

// fdsKind runs closeInherited with leaked descriptors at 5 and 6, see fdsProbe
const fdsKind = "helper-fds"

// TestMain runs this binary as the helper, or as a probe of its filter, when a test starts it so
func TestMain(m *testing.M) {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case Kind:
			os.Exit(Main(os.NewFile(3, "vsock"), os.NewFile(4, "core")))
		case probeKind:
			os.Exit(probe(os.Args[2:]))
		case fdsKind:
			os.Exit(fdsProbe())
		}
	}
	os.Exit(m.Run())
}

// probe sets itself up as Main does, then tries what it is named, exit 3 meaning it got through
func probe(args []string) int {
	if len(args) != 1 {
		return 2
	}
	vc, cc, err := setup(os.NewFile(3, "vsock"), os.NewFile(4, "core"))
	if err != nil {
		return 4
	}
	defer func() { _ = vc.Close(); _ = cc.Close() }()
	switch args[0] {
	case "execve":
		// The raw call, as syscall.Exec makes another call first that the filter also kills
		path, _ := syscall.BytePtrFromString("/bin/true")
		argv, _ := syscall.SlicePtrFromStrings([]string{"true"})
		envv, _ := syscall.SlicePtrFromStrings(nil)
		_, _, _ = unix.RawSyscall(unix.SYS_EXECVE, uintptr(unsafe.Pointer(path)),
			uintptr(unsafe.Pointer(&argv[0])), uintptr(unsafe.Pointer(&envv[0])))
	case "inet":
		_, _ = unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	case "unix":
		_, _ = unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	case "open":
		_, _ = unix.Open("/etc/hostname", unix.O_RDONLY, 0)
	case "fork":
		_, _, _ = unix.RawSyscall(unix.SYS_CLONE, uintptr(unix.SIGCHLD), 0, 0)
	case "runtime":
		return busy()
	}
	return 3
}

// fdsProbe closes what it inherited once the poller runs, exit 0 when 3, 4 and the poller stay
func fdsProbe() int {
	// an open of a regular file starts the runtime's poller, whose descriptors must stay
	f, err := os.Open("/proc/self/stat")
	if err != nil {
		return 10
	}
	if err := closeInherited(); err != nil {
		return 11
	}
	_ = f.Close()
	for fd, open := range map[int]bool{3: true, 4: true, 5: false, 6: false} {
		_, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if (err == nil) != open {
			return 20 + fd
		}
	}
	// the core's socket still turns pollable and carries bytes, so the poller survived
	c, err := fileConn(os.NewFile(4, "core"))
	if err != nil {
		return 30
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write([]byte("ok")); err != nil {
		return 31
	}
	return 0
}

// sink holds what busy allocates, so the heap grows for real
var sink [][]byte

// busy makes the runtime grow its heap, start and end threads, collect and run sysmon a while
func busy() int {
	for range 48 {
		sink = append(sink, make([]byte, 1<<20))
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			runtime.LockOSThread()
			time.Sleep(50 * time.Millisecond)
		})
	}
	wg.Wait()
	sink = nil
	runtime.GC()
	time.Sleep(2500 * time.Millisecond)
	return 0
}

func live(t *testing.T) {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
}

// selfCopy copies this test binary where the helper uid may run it
func selfCopy(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/var/tmp", "bugnet-helper-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o711); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(dir, "helper.test")
	if err := os.WriteFile(exe, b, 0o755); err != nil {
		t.Fatal(err)
	}
	return exe
}

// helperParent makes a top-level group for the helpers' own groups and removes it after
func helperParent(t *testing.T) string {
	t.Helper()
	p := "/sys/fs/cgroup/bugnet-host-test-helpers"
	if err := os.Mkdir(p, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// A failed test may leave helper groups, which go first so the parent can
		entries, _ := os.ReadDir(p)
		for _, e := range entries {
			if e.IsDir() {
				_ = syscall.Rmdir(filepath.Join(p, e.Name()))
			}
		}
		if err := syscall.Rmdir(p); err != nil {
			t.Errorf("remove %s: %v", p, err)
		}
	})
	return p
}

// fileOf hands over a socket as the *os.File the core passes to Start
func fileOf(t *testing.T, c interface{ File() (*os.File, error) }) *os.File {
	t.Helper()
	f, err := c.File()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// status reads the lines of a /proc status file into a map
func status(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, _ := strings.Cut(sc.Text(), ":")
		out[k] = strings.Join(strings.Fields(v), " ")
	}
	return out
}

func readTrim(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func TestHelperUnderSeccomp(t *testing.T) {
	live(t)
	exe := selfCopy(t)
	parent := helperParent(t)
	va, vh := pair(t)
	vsock := fileOf(t, vh.(interface{ File() (*os.File, error) }))
	s := Spawn{UID: testUID, GID: testUID, Cgroup: parent, Vsock: vsock,
		Deadline: time.Now().Add(time.Minute)}
	h, err := Start(context.Background(), exe, s)
	_ = vsock.Close()
	_ = vh.Close()
	if err != nil {
		t.Fatal(err)
	}
	agent := &fakeAgent{t: t, c: va}
	big := make([]byte, 3<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	serving := make(chan struct{})
	finish := make(chan struct{})
	go func() {
		if _, err := agent.accept(""); err != nil {
			t.Error(err)
			return
		}
		_ = agent.frame('o', []byte("hello"))
		close(serving)
		<-finish
		// Frames of 1 MiB grow the helper's heap and go out by writev, both under the filter
		for i := range 3 {
			_ = agent.frame('o', big[i<<20:(i+1)<<20])
		}
		_ = agent.end(`{"exit":0}`)
	}()
	type result struct {
		end envelope.End
		err error
	}
	done := make(chan result, 1)
	var c collect
	go func() {
		e, err := h.Call(context.Background(), execReq, nil, c.out)
		done <- result{e, err}
	}()
	select {
	case <-serving:
	case <-time.After(10 * time.Second):
		t.Fatal("the helper never reached the agent")
	}

	proc := "/proc/" + strconv.Itoa(h.pid)
	st := status(t, proc+"/status")
	want := strconv.Itoa(testUID)
	for _, k := range []string{"Uid", "Gid"} {
		if st[k] != strings.Repeat(want+" ", 3)+want {
			t.Errorf("%s is %q, not %s throughout", k, st[k], want)
		}
	}
	for k, v := range map[string]string{"NoNewPrivs": "1", "Seccomp": "2",
		"CapEff": "0000000000000000", "CapPrm": "0000000000000000", "Groups": ""} {
		if st[k] != v {
			t.Errorf("%s is %q, not %q", k, st[k], v)
		}
	}
	if n, err := strconv.Atoi(st["Threads"]); err != nil || n > PidsMax/4 {
		t.Errorf("the helper runs %q threads, near its pids.max of %d", st["Threads"], PidsMax)
	}
	tasks, err := os.ReadDir(proc + "/task")
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if got := status(t, proc+"/task/"+task.Name()+"/status")["Seccomp"]; got != "2" {
			t.Errorf("thread %s runs with Seccomp %q", task.Name(), got)
		}
	}
	if got := readTrim(t, proc+"/oom_score_adj"); got != "-900" {
		t.Errorf("oom_score_adj is %s", got)
	}
	cg, _ := strings.CutPrefix(readTrim(t, proc+"/cgroup"), "0::")
	group := filepath.Join("/sys/fs/cgroup", cg)
	if filepath.Dir(group) != parent {
		t.Errorf("the helper runs in %s, not in a group of its own under %s", group, parent)
	}
	if got := readTrim(t, group+"/memory.max"); got != strconv.Itoa(64<<20) {
		t.Errorf("memory.max is %s, not 64 MiB", got)
	}
	if got := readTrim(t, group+"/memory.swap.max"); got != "0" {
		t.Errorf("memory.swap.max is %s", got)
	}
	if sid, err := unix.Getsid(h.pid); err != nil || sid != h.pid {
		t.Errorf("the helper leads session %d, not its own: %v", sid, err)
	}

	close(finish)
	r := <-done
	if r.err != nil || r.end != (envelope.End{HasExit: true}) {
		t.Fatalf("the call ended %+v: %v", r.end, r.err)
	}
	var got []byte
	for _, e := range c.envs[1:] {
		got = append(got, e.Body...)
	}
	if len(c.envs) != 4 || string(c.envs[0].Body) != "hello" || !bytes.Equal(got, big) {
		t.Errorf("the stdout came as %d envelopes of %d bytes", len(c.envs), len(got))
	}
	if _, err := os.Stat(group); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the helper's group %s is still there: %v", group, err)
	}

	for what, want := range map[string]string{"execve": "killed", "inet": "killed",
		"unix": "killed", "open": "killed", "fork": "killed", "runtime": "exit 0"} {
		t.Run(what, func(t *testing.T) {
			if got := runProbe(t, exe, parent, what); got != want {
				t.Errorf("the %s probe ended %s, want %s", what, got, want)
			}
		})
	}
}

// runProbe starts a probe as Start starts a helper and says how it ended
func runProbe(t *testing.T, exe, parent, what string) string {
	t.Helper()
	a, b := pair(t)
	fa := fileOf(t, a.(interface{ File() (*os.File, error) }))
	fb := fileOf(t, b.(interface{ File() (*os.File, error) }))
	defer func() { _ = fa.Close(); _ = fb.Close() }()
	s := Spawn{UID: testUID, GID: testUID, Cgroup: parent, Vsock: fa,
		Deadline: time.Now().Add(time.Minute)}
	h, err := spawn(exe, []string{probeKind, what}, s, fb)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.exited:
	case <-time.After(30 * time.Second):
		_ = h.Close()
		t.Fatal("the probe did not end")
	}
	_ = h.Close()
	ws, ok := h.cmd.ProcessState.Sys().(syscall.WaitStatus)
	switch {
	case !ok:
		return "unknown"
	case ws.Signaled() && ws.Signal() == unix.SIGSYS:
		return "killed"
	case ws.Signaled():
		return "signal " + ws.Signal().String()
	}
	return "exit " + strconv.Itoa(ws.ExitStatus())
}

func TestHelperClosesInheritedFDs(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	_, vh := pair(t)
	ca, ch := pair(t)
	files := []*os.File{fileOf(t, vh.(interface{ File() (*os.File, error) })),
		fileOf(t, ch.(interface{ File() (*os.File, error) }))}
	// two descriptors a careless parent leaked, a file and a socket
	leak, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	lsa, _ := pair(t)
	files = append(files, leak, fileOf(t, lsa.(interface{ File() (*os.File, error) })))
	cmd := exec.Command(self, fdsKind)
	cmd.ExtraFiles = files
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		_ = f.Close()
	}
	_ = ch.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("the probe kept a leaked descriptor or lost its poller: %v", err)
	}
	b := make([]byte, 2)
	_ = ca.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(ca, b); err != nil || string(b) != "ok" {
		t.Errorf("the probe's core socket carried %q: %v", b, err)
	}
}

func TestHelperThatFailsSetupSaysSo(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("a helper started as root fails its setup, which needs root")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	_, vh := pair(t)
	ca, ch := pair(t)
	vsock := fileOf(t, vh.(interface{ File() (*os.File, error) }))
	core := fileOf(t, ch.(interface{ File() (*os.File, error) }))
	cmd := exec.Command(self, Kind)
	cmd.ExtraFiles = []*os.File{vsock, core}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = vsock.Close()
	_ = core.Close()
	_ = ch.Close()
	h := &Helper{pid: cmd.Process.Pid, core: ca, deadline: time.Now().Add(time.Minute), cmd: cmd,
		exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(h.exited)
	}()
	end, err := h.Call(context.Background(), ping(), nil, (&collect{}).out)
	var fe *FailError
	if end.Code != envelope.CodeInternal || !errors.As(err, &fe) ||
		fe.Reason != envelope.FailSetup {
		t.Fatalf("a helper run as root ended the call %+v: %v, want reason %d", end, err,
			envelope.FailSetup)
	}
	if code := cmd.ProcessState.ExitCode(); code != 1 {
		t.Errorf("the helper exited %d, want 1", code)
	}
}
