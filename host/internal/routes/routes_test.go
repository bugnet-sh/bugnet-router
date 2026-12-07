package routes

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	idA = "vm-0123456789abcdef0123"
	idB = "vm-fedcba9876543210fedc"
)

var routeA = Route{ID: idA, Slot: 3, Addr: netip.MustParseAddr("10.12.0.7"), Port: 29417,
	TokenHash: strings.Repeat("ab", 32), Paused: true}

// fakeCore answers routeA and counts what reached it
type fakeCore struct {
	mu      sync.Mutex
	lookups []string
	wakes   []string
	wakeErr error
}

func (f *fakeCore) src(id string) (Route, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups = append(f.lookups, id)
	if id == idA {
		return routeA, true
	}
	return Route{}, false
}

func (f *fakeCore) wake(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wakes = append(f.wakes, id)
	return f.wakeErr
}

func (f *fakeCore) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.lookups) + len(f.wakes)
}

// sockPath is a socket path short enough for sun_path on macOS
func sockPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "rt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "routes.sock")
}

// serveFor runs the socket for peer uid until the test ends, answering its path
func serveFor(t *testing.T, f *fakeCore, uid int) string {
	t.Helper()
	path := sockPath(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, path, f.src, f.wake, uid, os.Getgid()) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	waitSocket(t, path)
	return path
}

// waitSocket waits for a dial to connect, since the socket's file is there before it listens
func waitSocket(t *testing.T, path string) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if c, err := net.Dial("unix", path); err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("the route socket never listened")
}

func TestLookupAndWake(t *testing.T) {
	f := &fakeCore{}
	c := &Client{Path: serveFor(t, f, os.Getuid())}
	got, ok, err := c.Lookup(idA)
	if err != nil || !ok || got != routeA {
		t.Fatalf("Lookup gave %+v %v %v, want %+v", got, ok, err, routeA)
	}
	if got, ok, err := c.Lookup(idB); err != nil || ok || got != (Route{}) {
		t.Errorf("an unknown VM gave %+v %v %v, want no route", got, ok, err)
	}
	if err := c.Wake(idA); err != nil {
		t.Errorf("Wake: %v", err)
	}
	f.wakeErr = errors.New("VM vm-x is not live")
	if err := c.Wake(idA); err == nil || !strings.Contains(err.Error(), "not live") {
		t.Errorf("a refused wake gave %v", err)
	}
	if strings.Join(f.lookups, " ") != idA+" "+idB || strings.Join(f.wakes, " ") != idA+" "+idA {
		t.Errorf("the core saw lookups %v and wakes %v", f.lookups, f.wakes)
	}
}

func TestSocketMode(t *testing.T) {
	path := serveFor(t, &fakeCore{}, os.Getuid())
	// the socket shows before Listen's chown and chmod, so its mode is read once they are done
	var fi os.FileInfo
	for end := time.Now().Add(time.Second); ; time.Sleep(2 * time.Millisecond) {
		var err error
		if fi, err = os.Lstat(path); err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() == 0o660 || time.Now().After(end) {
			break
		}
	}
	st := fi.Sys().(*syscall.Stat_t)
	if fi.Mode().Perm() != 0o660 || int(st.Gid) != os.Getgid() {
		t.Errorf("the socket is %v in gid %d, want 0660 in gid %d", fi.Mode().Perm(), st.Gid,
			os.Getgid())
	}
}

func TestServeAnswersTheRelayUserAlone(t *testing.T) {
	f := &fakeCore{}
	c := &Client{Path: serveFor(t, f, os.Getuid()+1)}
	if _, _, err := c.Lookup(idA); err == nil {
		t.Error("a peer of another uid got an answer")
	}
	if err := c.Wake(idA); err == nil {
		t.Error("a peer of another uid woke a VM")
	}
	if n := f.calls(); n != 0 {
		t.Errorf("%d calls reached the core from a stranger", n)
	}
}

func TestServeAnswersNothingElse(t *testing.T) {
	f := &fakeCore{}
	path := serveFor(t, f, os.Getuid())
	for name, line := range map[string]string{
		"unknown op":    `{"op":"destroy","id":"` + idA + `"}`,
		"no op":         `{"id":"` + idA + `"}`,
		"bad id":        `{"op":"lookup","id":"../vms/x"}`,
		"upper id":      `{"op":"lookup","id":"VM-0123456789ABCDEF0123"}`,
		"unknown field": `{"op":"lookup","id":"` + idA + `","route":{"id":"x"}}`,
		"not json":      `lookup ` + idA,
		"two requests":  `{"op":"lookup","id":"` + idA + `"}{"op":"wake","id":"` + idA + `"}`,
		"oversized": `{"op":"lookup","id":"` + idA + `","x":"` + strings.Repeat("a", 4096) +
			`"}`,
		"empty":          ``,
		"trailing bytes": `{"op":"wake","id":"` + idA + `"} x`,
	} {
		t.Run(name, func(t *testing.T) {
			c, err := net.Dial("unix", path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := c.Write([]byte(line + "\n")); err != nil {
				t.Fatal(err)
			}
			got, _ := bufio.NewReader(c).ReadString('\n')
			if !strings.Contains(got, `"err"`) || strings.Contains(got, `"route"`) {
				t.Errorf("%q answered %q, want a refusal", line, got)
			}
		})
	}
	if n := f.calls(); n != 0 {
		t.Errorf("%d bad requests reached the core", n)
	}
}

func TestServeRefusesWithoutTheRelayUser(t *testing.T) {
	err := serveNamed(context.Background(), sockPath(t), (&fakeCore{}).src,
		(&fakeCore{}).wake, "bugnet-no-such-user")
	if err == nil {
		t.Fatal("the socket served with no relay user to answer")
	}
}

func TestServeKeepsAFileAndReplacesAStaleSocket(t *testing.T) {
	path := sockPath(t)
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := &fakeCore{}
	err := serve(context.Background(), path, f.src, f.wake, os.Getuid(), os.Getgid())
	if err == nil {
		t.Fatal("serve replaced a regular file")
	}
	if b, _ := os.ReadFile(path); string(b) != "keep" {
		t.Errorf("the file reads %q", b)
	}
	_ = os.Remove(path)
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	_ = ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, path, f.src, f.wake, os.Getuid(), os.Getgid()) }()
	// the stale socket is already there, so the test waits for an answer, not for the file
	var ok bool
	for i := 0; i < 500 && !ok; i++ {
		if _, ok, err = (&Client{Path: path}).Lookup(idA); !ok {
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !ok {
		t.Errorf("over a stale socket Lookup gave %v %v", ok, err)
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
		t.Errorf("the socket stays after serve: %v", err)
	}
}

func TestClientRefusesABadAnswer(t *testing.T) {
	for name, answer := range map[string]string{
		"another VM": `{"route":{"id":"` + idB + `","slot":3,"addr":"10.12.0.7",` +
			`"port":29417,"token_hash":"` + strings.Repeat("ab", 32) + `"}}`,
		"not json":    `route`,
		"extra field": `{"route":null,"x":1}`,
		"no line":     ``,
	} {
		t.Run(name, func(t *testing.T) {
			path := sockPath(t)
			ln, err := net.Listen("unix", path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			go func() {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				_, _ = bufio.NewReader(c).ReadString('\n')
				if answer != "" {
					_, _ = c.Write([]byte(answer + "\n"))
				}
				_ = c.Close()
			}()
			if _, ok, err := (&Client{Path: path}).Lookup(idA); err == nil || ok {
				t.Errorf("answer %q gave %v %v, want an error", answer, ok, err)
			}
		})
	}
}
