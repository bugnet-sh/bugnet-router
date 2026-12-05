package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRelayKind(t *testing.T) {
	if kinds[relayKind] == nil {
		t.Fatal("bugnet-host has no relay kind, which bugnet-host-relay.service runs")
	}
	never := func() (net.Listener, error) {
		t.Error("the relay took a listener with bad arguments")
		return nil, errors.New("unused")
	}
	var stderr bytes.Buffer
	for _, args := range [][]string{{"extra"}, {"-config", "/etc/bugnet-host/host.toml"}, {},
		{"-routes", "/run/routes.sock"}} {
		if code := relayMain(context.Background(), args, &stderr, never); code != 2 {
			t.Errorf("relay %q gave %d, want 2", args, code)
		}
	}
	failing := func() (net.Listener, error) { return nil, errors.New("no socket") }
	stderr.Reset()
	if code := relayMain(context.Background(), []string{"-cert-dir", t.TempDir()}, &stderr,
		failing); code != 1 ||
		!strings.Contains(stderr.String(), "no socket") {
		t.Errorf("with no listener the relay gave %d: %s", code, stderr.String())
	}
}

func TestRelayServesTLSUntilStopped(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	var stderr bytes.Buffer
	go func() {
		done <- relayMain(ctx, []string{"-cert-dir", t.TempDir(), "-routes", "/nonexistent"},
			&stderr, func() (net.Listener, error) { return ln, nil })
	}()
	// with no pair written the handshake fails, which shows the relay serves TLS on ln
	var herr error
	for i := 0; i < 100; i++ {
		var c *tls.Conn
		c, herr = tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true})
		if herr == nil {
			_ = c.Close()
			break
		}
		if !strings.Contains(herr.Error(), "refused") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if herr == nil {
		t.Error("the relay finished a handshake with no certificate")
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("the stopped relay gave %d: %s", code, stderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the relay outlived its context")
	}
}

func TestListenFDs(t *testing.T) {
	self := os.Getpid()
	// pass answers a descriptor of its own for a listener on addr, as systemd passes one
	pass := func(t *testing.T, addr string) uintptr {
		t.Helper()
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Skipf("cannot listen on %s: %v", addr, err)
		}
		defer func() { _ = ln.Close() }()
		raw, err := ln.(*net.TCPListener).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		var fd int
		var derr error
		if err := raw.Control(func(s uintptr) { fd, derr = syscall.Dup(int(s)) }); err != nil ||
			derr != nil {
			t.Fatal(err, derr)
		}
		return uintptr(fd)
	}
	t.Run("ours", func(t *testing.T) {
		ln, err := listenFDs(strconv.Itoa(self), "1", self, pass(t, "127.0.0.1:0"))
		if err != nil {
			t.Fatal(err)
		}
		_ = ln.Close()
	})
	// a refused pid or count leaves the descriptor to its owner, a refused address closes it
	for name, tc := range map[string]struct {
		pid, fds, addr string
		left           bool
	}{
		"another pid":       {strconv.Itoa(self + 1), "1", "127.0.0.1:0", true},
		"no pid":            {"", "1", "127.0.0.1:0", true},
		"two sockets":       {strconv.Itoa(self), "2", "127.0.0.1:0", true},
		"no sockets":        {strconv.Itoa(self), "", "127.0.0.1:0", true},
		"every IPv4":        {strconv.Itoa(self), "1", "0.0.0.0:0", false},
		"IPv6":              {strconv.Itoa(self), "1", "[::1]:0", false},
		"every IPv6 and v4": {strconv.Itoa(self), "1", ":0", false},
	} {
		t.Run(name, func(t *testing.T) {
			fd := pass(t, tc.addr)
			if ln, err := listenFDs(tc.pid, tc.fds, self, fd); err == nil {
				_ = ln.Close()
				t.Errorf("took a socket with LISTEN_PID %q, LISTEN_FDS %q on %s", tc.pid, tc.fds,
					tc.addr)
			}
			if tc.left {
				_ = syscall.Close(int(fd))
			}
		})
	}
}
