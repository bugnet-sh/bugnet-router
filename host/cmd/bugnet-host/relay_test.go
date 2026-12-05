package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/relay"
)

// relayName is the name the relay's test certificates carry
const relayName = "h1.hosts.bugnet.sh"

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

func TestRelayServesThroughItsListener(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	chain, key, leaf := selfSigned(t, 1)
	pair := append(chain, key...)
	if err := os.WriteFile(filepath.Join(dir, hostcfg.GateCertFile), pair, 0o600); err != nil {
		t.Fatal(err)
	}
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(-1))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	var stderr bytes.Buffer
	go func() {
		done <- relayMain(ctx, []string{"-cert-dir", dir, "-routes", "/nonexistent"}, &stderr,
			func() (net.Listener, error) { return ln, nil })
	}()
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: relayName},
		ForceAttemptHTTP2: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 15 * time.Second}
	q, _ := http.NewRequest(http.MethodGet, "https://"+ln.Addr().String()+"/x", nil)
	q.Header.Set(relay.HeaderVM, "vm-0123456789abcdef0123")
	q.Header.Set(relay.HeaderToken, base64.RawURLEncoding.EncodeToString(make([]byte, 32)))
	// with no route socket the lookup fails, which the relay answers with its own 502
	resp, err := client.Do(q)
	if err != nil {
		t.Fatalf("the relay served nothing on its listener: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway || resp.Proto != "HTTP/1.1" ||
		resp.Header.Get("Bugnet-Gate-Response") != "" {
		t.Errorf("the relay answered %d over %s with %v", resp.StatusCode, resp.Proto,
			resp.Header)
	}
	if got := debug.SetMemoryLimit(-1); got != relay.MemoryLimit {
		t.Errorf("the relay runs with a memory limit of %d, want %d", got, relay.MemoryLimit)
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

// TestRelayMemoryLimitFitsItsUnit keeps the collector's limit 64 MiB under the unit's MemoryMax
func TestRelayMemoryLimitFitsItsUnit(t *testing.T) {
	b, err := os.ReadFile("../../../deploy/host/systemd/bugnet-host-relay.service")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^MemoryMax=(\d+)M$`).FindSubmatch(b)
	if m == nil {
		t.Fatal("the relay unit has no MemoryMax in MiB")
	}
	mib, _ := strconv.ParseInt(string(m[1]), 10, 64)
	if left := mib<<20 - relay.MemoryLimit; left < 64<<20 {
		t.Errorf("MemoryMax=%dM leaves %d MiB beside the relay's limit, want 64", mib,
			left>>20)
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

// selfSigned is a certificate for the relay's name, which the test client trusts
func selfSigned(t *testing.T, serial int64) ([]byte, []byte, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: relayName},
		DNSNames:              []string{relayName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}), leaf
}
