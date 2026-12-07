package ctl

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// sockDir is a short folder for sockets, since a Unix socket path holds about 100 bytes
func sockDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "ctl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

// asUs makes this test's own uid the one the socket serves and Call runs as
func asUs(t *testing.T) {
	t.Helper()
	old := rootUID
	rootUID = os.Geteuid()
	t.Cleanup(func() { rootUID = old })
}

// serving runs serve on path until the test ends and waits for its socket
func serving(t *testing.T, path string, peer int, h func(context.Context, Request) Response) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, path, h, peer) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve ended with %v", err)
		}
	})
	for i := 0; i < 200; i++ {
		if fi, err := os.Lstat(path); err == nil && fi.Mode()&os.ModeSocket != 0 &&
			fi.Mode().Perm() == 0o600 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no socket at %s", path)
}

func echo(_ context.Context, r Request) Response {
	return Response{OK: true, Lines: append([]string{r.Cmd}, r.Args...)}
}

// raw sends one request line as it is and reads the answer, as a client that skips Call would
func raw(t *testing.T, path string, line []byte) Response {
	t.Helper()
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write(line); err != nil {
		return Response{Err: err.Error()}
	}
	var resp Response
	if err := json.NewDecoder(c).Decode(&resp); err != nil {
		return Response{Err: "no answer: " + err.Error()}
	}
	return resp
}

func TestCtlSocketMode(t *testing.T) {
	if os.Geteuid() == 0 {
		path := filepath.Join(sockDir(t), "ctl.sock")
		serving(t, path, 0, echo)
		fi, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if st := fi.Sys().(*syscall.Stat_t); st.Uid != 0 || fi.Mode().Perm() != 0o600 {
			t.Errorf("the socket is %v uid %d, want 0600 root", fi.Mode(), st.Uid)
		}
		resp, err := Call(path, Request{Cmd: "ping"})
		if err != nil || !resp.OK {
			t.Errorf("root's ping answers %+v, %v", resp, err)
		}
		other := filepath.Join(sockDir(t), "other.sock")
		serving(t, other, 4242, echo)
		if resp := raw(t, other, []byte(`{"cmd":"ping"}`+"\n")); resp.OK {
			t.Errorf("a peer of another uid gets %+v", resp)
		}
		return
	}
	// As a user, Serve refuses to run and Call refuses before it dials
	path := filepath.Join(sockDir(t), "ctl.sock")
	if err := Serve(context.Background(), path, echo); err == nil {
		t.Error("Serve runs as a user other than root")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refused Serve left %s: %v", path, err)
	}
	if _, err := Call(path, Request{Cmd: "ping"}); err == nil ||
		!strings.Contains(err.Error(), "root") {
		t.Errorf("a user's Call answers %v", err)
	}
	// A socket that serves root alone answers no other peer, whatever its file mode lets
	serving(t, path, os.Geteuid()+4242, echo)
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st := fi.Sys().(*syscall.Stat_t); int(st.Uid) != os.Geteuid() ||
		fi.Mode().Perm() != 0o600 {
		t.Errorf("the socket is %v uid %d, want 0600 and the server's uid", fi.Mode(), st.Uid)
	}
	resp := raw(t, path, []byte(`{"cmd":"ping"}`+"\n"))
	if resp.OK || !strings.Contains(resp.Err, "root") {
		t.Errorf("a non-root peer gets %+v", resp)
	}
}

func TestCtlRoundTrip(t *testing.T) {
	asUs(t)
	path := filepath.Join(sockDir(t), "ctl.sock")
	var got Request
	serving(t, path, rootUID, func(_ context.Context, r Request) Response {
		got = r
		return Response{OK: true, Lines: []string{"built 2x2", "built 4x8"}}
	})
	req := Request{Cmd: "template build", Args: []string{"--version", "2026.12.1", "--size=2x2"}}
	resp, err := Call(path, req)
	if err != nil || !resp.OK || !slices.Equal(resp.Lines, []string{"built 2x2", "built 4x8"}) {
		t.Fatalf("the call answers %+v, %v", resp, err)
	}
	if got.Cmd != req.Cmd || !slices.Equal(got.Args, req.Args) {
		t.Errorf("the handler got %+v", got)
	}
}

func TestCtlRefusesBadRequests(t *testing.T) {
	asUs(t)
	path := filepath.Join(sockDir(t), "ctl.sock")
	var calls atomic.Int32
	serving(t, path, rootUID, func(context.Context, Request) Response {
		calls.Add(1)
		return Response{OK: true}
	})
	for _, r := range []Request{
		{Cmd: "rm -rf"},
		{Cmd: "destroy", Args: []string{"vm-../../x"}},
		{Cmd: "destroy"},
		{Cmd: "cordon", Args: []string{"--reason", "a\x1b[2Jb"}},
		{Cmd: "pool init", Args: []string{"--meta", "/dev/sdb1", "--data", "/dev/sdb2"}},
		{Cmd: "fc-security", Args: []string{"1.18.1"}},
		{Cmd: "fc-watch"},
		{Cmd: "allow", Args: []string{"198.51.100.7", "--for", "720h"}},
	} {
		resp, err := Call(path, r)
		if err != nil || resp.OK || resp.Err == "" {
			t.Errorf("%+v answers %+v, %v", r, resp, err)
		}
	}
	for _, line := range [][]byte{
		[]byte("not json\n"),
		[]byte(`{"cmd":"ping","extra":1}` + "\n"),
		append(append([]byte(`{"cmd":"ping","args":["`), make([]byte, 70<<10)...), '"', ']', '}'),
	} {
		if resp := raw(t, path, line); resp.OK {
			t.Errorf("%.40q answers %+v", line, resp)
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("the handler ran %d times for refused requests", n)
	}
}

func TestCtlKeepsServingAfterPanic(t *testing.T) {
	asUs(t)
	path := filepath.Join(sockDir(t), "ctl.sock")
	serving(t, path, rootUID, func(_ context.Context, r Request) Response {
		if r.Cmd == "status" {
			panic("boom")
		}
		return Response{OK: true}
	})
	if resp, err := Call(path, Request{Cmd: "status"}); err != nil || resp.OK ||
		resp.Err == "" {
		t.Errorf("a panicking handler answers %+v, %v", resp, err)
	}
	if resp, err := Call(path, Request{Cmd: "ping"}); err != nil || !resp.OK {
		t.Errorf("after a panic ping answers %+v, %v", resp, err)
	}
}

func TestCtlBigAnswerRefused(t *testing.T) {
	asUs(t)
	path := filepath.Join(sockDir(t), "ctl.sock")
	serving(t, path, rootUID, func(context.Context, Request) Response {
		return Response{OK: true, Lines: []string{strings.Repeat("x", maxResponse)}}
	})
	resp, err := Call(path, Request{Cmd: "status"})
	if err != nil || resp.OK || !strings.Contains(resp.Err, "over") {
		t.Errorf("an answer over the cap reads %+v, %v", resp.Err, err)
	}
}

func TestCtlSocketPath(t *testing.T) {
	asUs(t)
	dir := sockDir(t)
	file := filepath.Join(dir, "file.sock")
	if err := os.WriteFile(file, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := serve(context.Background(), file, echo, rootUID); err == nil {
		t.Error("serve takes the path of a regular file")
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "keep" {
		t.Errorf("serve touched a regular file: %q %v", b, err)
	}
	stale := filepath.Join(dir, "stale.sock")
	ln, err := net.Listen("unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = ln.Close()
	serving(t, stale, rootUID, echo)
	if resp, err := Call(stale, Request{Cmd: "ping"}); err != nil || !resp.OK {
		t.Errorf("serve over a stale socket answers %+v, %v", resp, err)
	}
	if err := serve(context.Background(), stale, echo, rootUID); err == nil {
		t.Error("a second serve takes a live socket")
	}
	if resp, err := Call(stale, Request{Cmd: "ping"}); err != nil || !resp.OK {
		t.Errorf("the first serve lost its socket: %+v, %v", resp, err)
	}
}

func TestCtlServeEndsWithContext(t *testing.T) {
	asUs(t)
	path := filepath.Join(sockDir(t), "ctl.sock")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, path, echo, rootUID) }()
	for i := 0; i < 200; i++ {
		if _, err := os.Lstat(path); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve outlived its context")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("serve left its socket: %v", err)
	}
}

func TestCommandsParse(t *testing.T) {
	ok := map[string][]string{
		"status":    nil,
		"cordon":    {"--reason", "kernel update"},
		"uncordon":  nil,
		"drain-by":  {"2026-12-08T04:00:00Z"},
		"destroy":   {"vm-0123456789abcdef0123"},
		"pool init": {"--meta", "/dev/disk/by-id/a-part1", "--data=/dev/disk/by-id/a-part2"},
		"image pull": {"sha256:" + strings.Repeat("ab", 32), "--version", "2026.12.1",
			"--base-sha256", strings.Repeat("cd", 32), "--kernel-sha256", strings.Repeat("ef", 32)},
		"template build":   {"--version", "2026.12.1"},
		"template check":   {"--version", "2026.12.1", "--size", "2x2"},
		"template retire":  {"2026.12.1"},
		"template list":    nil,
		"allow":            {"198.51.100.7", "--for", "2h"},
		"certs":            nil,
		"certs put":        {"/root/gate.pem", "/root/gate-key.pem"},
		"lab create":       {"--size", "canary"},
		"lab exec":         {"vm-0123456789abcdef0123", "--", "uname", "-a"},
		"lab destroy":      {"vm-0123456789abcdef0123"},
		"whois":            {"10108", "2026-12-04T10:00:00Z"},
		"window now":       nil,
		"window run":       nil,
		"fc-security":      {"1.18.1"},
		"fc-watch":         nil,
		"ping":             nil,
		"drain-by (clear)": {"clear"},
	}
	seen := map[string]bool{}
	for name, args := range ok {
		name, _, _ = strings.Cut(name, " (")
		c, found := Find(name)
		if !found {
			t.Errorf("no command %q", name)
			continue
		}
		seen[name] = true
		if _, err := c.Parse(args); err != nil {
			t.Errorf("%s %q: %v", name, args, err)
		}
		if words, rest, found := Lookup(append(strings.Fields(name), args...)); !found ||
			words.Name != name || !slices.Equal(rest, args) {
			t.Errorf("Lookup %s %q found %q %q", name, args, words.Name, rest)
		}
	}
	for _, c := range Commands {
		if !seen[c.Name] {
			t.Errorf("command %s has no sample", c.Name)
		}
		if c.Usage() == "" || !strings.HasPrefix(c.Usage(), c.Name) {
			t.Errorf("command %s has usage %q", c.Name, c.Usage())
		}
	}
	if c, _ := Find("template build"); !strings.Contains(c.Usage(), "--version V") ||
		!strings.Contains(c.Usage(), "[--size S]") {
		t.Errorf("template build usage %q", c.Usage())
	}
	bad := map[string][]string{
		"status":         {"extra"},
		"cordon":         {"--reason"},
		"drain-by":       {"tomorrow"},
		"destroy":        {"vm-XYZ"},
		"pool init":      {"--meta", "/dev/a"},
		"image pull":     {"latest"},
		"template build": {"--size", "2x2"},
		"allow":          {"::1", "--for", "1h"},
		"lab create":     {"--size", "../x"},
		"lab exec":       {"vm-0123456789abcdef0123", "--"},
		"whois":          {"70000", "2026-12-04T10:00:00Z"},
		"fc-security":    {"latest"},
		"fc-watch":       {"now"},
		"window run":     {"now"},
		"certs put":      {"gate.pem", "/root/k.pem"},
	}
	for name, args := range bad {
		c, _ := Find(name)
		if _, err := c.Parse(args); err == nil {
			t.Errorf("%s %q parses", name, args)
		}
	}
	c, _ := Find("template build")
	if _, err := c.Parse([]string{"--version", "2026.12.1", "--version", "2026.12.2"}); err == nil {
		t.Error("a flag given twice parses")
	}
	if _, err := c.Parse([]string{"--version", "2026.12.1", "--colour", "red"}); err == nil {
		t.Error("an unknown flag parses")
	}
	p, err := c.Parse([]string{"--version=2026.12.1", "--size", "4x12"})
	if err != nil || p.Flags["version"] != "2026.12.1" || p.Flags["size"] != "4x12" {
		t.Errorf("template build reads %+v, %v", p, err)
	}
	exec, _ := Find("lab exec")
	p, err = exec.Parse([]string{"vm-0123456789abcdef0123", "--", "sh", "-c", "--x"})
	if err != nil || p.Args[0] != "vm-0123456789abcdef0123" ||
		!slices.Equal(p.Argv, []string{"sh", "-c", "--x"}) {
		t.Errorf("lab exec reads %+v, %v", p, err)
	}
	if _, _, found := Lookup([]string{"template"}); found {
		t.Error("a first word alone finds a command")
	}
	if c, rest, found := Lookup([]string{"certs", "put", "/a", "/b"}); !found ||
		c.Name != "certs put" || len(rest) != 2 {
		t.Errorf("certs put finds %q %q", c.Name, rest)
	}
}

// TestServeRetriesATemporaryAcceptError serves on through a full fd table, ending on close
func TestServeRetriesATemporaryAcceptError(t *testing.T) {
	asUs(t)
	var fails atomic.Int32
	fails.Store(4)
	old := accept
	accept = func(ln *net.UnixListener) (*net.UnixConn, error) {
		if fails.Add(-1) >= 0 {
			return nil, &net.OpError{Op: "accept", Net: "unix",
				Err: os.NewSyscallError("accept", syscall.EMFILE)}
		}
		return ln.AcceptUnix()
	}
	t.Cleanup(func() { accept = old })
	path := filepath.Join(sockDir(t), "ctl.sock")
	serving(t, path, rootUID, echo)
	if resp, err := Call(path, Request{Cmd: "ping"}); err != nil || !resp.OK {
		t.Fatalf("after four accept errors the socket answers %+v, %v", resp, err)
	}
	if n := fails.Load(); n >= 0 {
		t.Errorf("%d accept errors were never met", n+1)
	}
}

// TestServeEndsOnAnErrorThatStays returns an accept error no wait passes
func TestServeEndsOnAnErrorThatStays(t *testing.T) {
	asUs(t)
	old := accept
	accept = func(*net.UnixListener) (*net.UnixConn, error) {
		return nil, &net.OpError{Op: "accept", Net: "unix",
			Err: os.NewSyscallError("accept", syscall.EINVAL)}
	}
	t.Cleanup(func() { accept = old })
	done := make(chan error, 1)
	path := filepath.Join(sockDir(t), "c.sock")
	go func() { done <- serve(context.Background(), path, echo, rootUID) }()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.EINVAL) {
			t.Errorf("serve ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve retried an accept error that stays")
	}
}
