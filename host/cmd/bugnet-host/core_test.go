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
	"errors"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

func hostToml(t *testing.T) hostcfg.Config {
	t.Helper()
	var cfg hostcfg.Config
	var err error
	for _, p := range []string{filepath.Join("..", "..", "..", "deploy", "host", "host.toml"),
		filepath.Join("..", "deploy-host", "host.toml")} {
		if cfg, err = hostcfg.Load(p); err == nil {
			return cfg
		}
	}
	t.Fatal(err)
	return cfg
}

func TestServeAPIRefusesUnpinned(t *testing.T) {
	cfg := hostToml(t)
	for i := range cfg.Identities {
		cfg.Identities[i].CertSHA256 = ""
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := serveAPI(ctx, cfg, http.NotFoundHandler(), core.ServerTLSFiles(t.TempDir()))
	if err == nil || !strings.Contains(err.Error(), "self-client") {
		t.Errorf("the API serves empty pins: %v", err)
	}
}

// brokenListener fails every accept, as a listener the kernel closed under the server
type brokenListener struct{ net.Listener }

func (brokenListener) Accept() (net.Conn, error) { return nil, errors.New("accept broke") }

// throwawayPair is a server pair of a throwaway key, for a server that asks no client certificate
func throwawayPair(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "h"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// stubBind makes bindAPI serve TLS on a wrapped loopback listener, its address sent once
func stubBind(t *testing.T, wrap func(net.Listener) net.Listener) <-chan string {
	t.Helper()
	bound := make(chan string, 1)
	old := bindAPI
	t.Cleanup(func() { bindAPI = old })
	bindAPI = func(_ hostcfg.Config, h http.Handler, _ core.TLSFiles) (*http.Server,
		net.Listener, error) {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		srv := &http.Server{Handler: h, Addr: ln.Addr().String(), ReadHeaderTimeout: time.Second,
			TLSConfig: &tls.Config{Certificates: []tls.Certificate{throwawayPair(t)}}}
		bound <- srv.Addr
		return srv, wrap(ln), nil
	}
	return bound
}

// TestServeAPIReturnsItsServeError gives back why ServeTLS stopped, never a silent end (R40)
func TestServeAPIReturnsItsServeError(t *testing.T) {
	stubBind(t, func(ln net.Listener) net.Listener {
		_ = ln.Close()
		return brokenListener{ln}
	})
	done := make(chan error, 1)
	go func() {
		done <- serveAPI(context.Background(), hostcfg.Config{}, http.NotFoundHandler(),
			core.TLSFiles{})
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "accept broke") {
			t.Errorf("serveAPI gave %v, want the accept's error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serveAPI never returned the server's own end")
	}
}

// TestServeAPIJoinsATimedOutShutdown cuts a call still open after the wait and says both why
func TestServeAPIJoinsATimedOutShutdown(t *testing.T) {
	old := shutdownWait
	t.Cleanup(func() { shutdownWait = old })
	shutdownWait = 100 * time.Millisecond
	bound := stubBind(t, func(ln net.Listener) net.Listener { return ln })
	held, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(held)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveAPI(ctx, hostcfg.Config{}, h, core.TLSFiles{}) }()
	addr := <-bound
	cl := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		InsecureSkipVerify: true}}} // #nosec G402 a throwaway server of the test's own
	go func() {
		if resp, err := cl.Get("https://" + addr + "/"); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-held
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("a shutdown past its wait gave %v, want the deadline", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serveAPI never cut the open call")
	}
}

// TestPullCredKeepsTheUsersGroups gives a pull the pull user's own groups, never root's
func TestPullCredKeepsTheUsersGroups(t *testing.T) {
	c, err := credOf("996", "996", []string{"996", "999"})
	if err != nil || c.uid != 996 || c.gid != 996 || !slices.Equal(c.groups, []uint32{996, 999}) {
		t.Errorf("credOf gave %+v %v", c, err)
	}
	for _, bad := range [][3]any{{"0", "996", []string{"996"}}, {"996", "0", []string{"996"}},
		{"996", "996", []string{"996", "0"}}, {"996", "996", []string{"x"}}} {
		if _, err := credOf(bad[0].(string), bad[1].(string), bad[2].([]string)); err == nil {
			t.Errorf("credOf%v answered no error", bad)
		}
	}
}

// TestOnePullAtATime refuses a pull while another holds the pull user's processes
func TestOnePullAtATime(t *testing.T) {
	a := &app{images: t.TempDir()}
	a.pullMu.Lock()
	defer a.pullMu.Unlock()
	rec := images.Record{Version: "2026.12.1", BaseSHA256: strings.Repeat("1a", 32),
		BlobSHA256: strings.Repeat("2b", 32), KernelSHA256: strings.Repeat("3c", 32)}
	rec.Digest = "sha256:" + rec.BlobSHA256
	if _, err := a.pullImage(context.Background(), rec); err == nil ||
		!strings.Contains(err.Error(), "an image pull or a template retire runs") {
		t.Errorf("a second pull gave %v", err)
	}
}

// TestAPIGetsTheCoreAsItsDevSources makes the core the server's VMs and dev_sources (R40)
func TestAPIGetsTheCoreAsItsDevSources(t *testing.T) {
	c := &core.Core{}
	store, err := records.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := apiDeps(hostToml(t), store, c)
	if d.DevSources != core.DevSources(c) || d.VMs != core.Lifecycle(c) || d.Records != store {
		t.Errorf("the API's deps %+v do not name the core", d)
	}
}

// TestEveryCommandDispatches gives each command the core runs a handler and reaches it (S21)
func TestEveryCommandDispatches(t *testing.T) {
	samples := map[string][]string{
		"status":   nil,
		"cordon":   {"--reason", "kernel"},
		"uncordon": nil,
		"drain-by": {"clear"},
		"destroy":  {"vm-0123456789abcdef0123"},
		"image pull": {"sha256:" + strings.Repeat("0f", 32), "--version", "2026.12.1",
			"--base-sha256", strings.Repeat("1a", 32), "--kernel-sha256",
			strings.Repeat("2b", 32)},
		"template build":  {"--version", "2026.12.1", "--size", "2x2"},
		"template check":  {"--version", "2026.12.1"},
		"template retire": {"2026.12.1"},
		"template list":   nil,
		"allow":           {"198.51.100.7", "--for", "2h"},
		"certs":           nil,
		"certs put":       {"/root/gate.pem", "/root/gate-key.pem"},
		"lab create":      {"--size", "canary", "--version", "2026.12.1"},
		"lab exec":        {"vm-0123456789abcdef0123", "--", "uname", "-a"},
		"lab destroy":     {"vm-0123456789abcdef0123"},
		"whois":           {"10108", "2026-12-04T10:00:00Z"},
		"window now":      nil,
		"window run":      nil,
		"ping":            nil,
	}
	wired := (&app{}).handlers()
	stubs := map[string]handler{}
	var got []string
	for name := range wired {
		stubs[name] = func(_ context.Context, p ctl.Parsed) ctl.Response {
			got = append(got, name+" "+strings.Join(append(p.Args, p.Argv...), " "))
			return done()
		}
	}
	d := dispatch(stubs)
	for _, c := range ctl.Commands {
		if c.Local {
			if _, ok := wired[c.Name]; ok {
				t.Errorf("%s runs in bugnet-hostctl, yet the core has a handler", c.Name)
			}
			continue
		}
		if _, ok := wired[c.Name]; !ok {
			t.Errorf("the core has no handler for %s", c.Name)
			continue
		}
		args, ok := samples[c.Name]
		if !ok {
			t.Errorf("no sample for %s", c.Name)
			continue
		}
		got = nil
		resp := d(context.Background(), ctl.Request{Cmd: c.Name, Args: args})
		if !resp.OK || len(got) != 1 || !strings.HasPrefix(got[0], c.Name) {
			t.Errorf("%s reached %v and answered %+v", c.Name, got, resp)
		}
	}
	if len(wired) != len(samples) {
		t.Errorf("%d handlers for %d commands", len(wired), len(samples))
	}
	for _, bad := range []ctl.Request{{Cmd: "nope"}, {Cmd: "destroy", Args: []string{"x"}},
		{Cmd: "template build"}} {
		got = nil
		if resp := d(context.Background(), bad); resp.OK || len(got) != 0 {
			t.Errorf("%+v reached %v", bad, got)
		}
	}
}

// TestHelpersGroupIsOutsideTheCoreUnit keeps every helper outside bugnet-host.service (R32)
func TestHelpersGroupIsOutsideTheCoreUnit(t *testing.T) {
	if filepath.Dir(HelpersCgroup) != cgroup.Root ||
		strings.Contains(HelpersCgroup, "bugnet-host.service") ||
		strings.Contains(HelpersCgroup, ".slice") {
		t.Errorf("the helpers' group %s is not a top-level group of its own", HelpersCgroup)
	}
}

func TestPullMainRefusesABadRecord(t *testing.T) {
	var stderr bytes.Buffer
	code := pullMain(context.Background(), []string{"-version", "2026.12.1", "-digest",
		"sha256:" + strings.Repeat("ab", 32), "-base-sha256", "short", "-kernel-sha256",
		strings.Repeat("cd", 32), "-dst", filepath.Join(t.TempDir(), "base.ext4")}, &stderr,
		http.DefaultClient)
	// as root the pull refuses before it reads its record, as the pull user it fails on it
	want := "SHA-256"
	if os.Geteuid() == 0 {
		want = "never as root"
	}
	if code == 0 || !strings.Contains(stderr.String(), want) {
		t.Errorf("a bad record pulled: %d %s", code, stderr.String())
	}
	if code := pullMain(context.Background(), []string{"extra"}, &stderr,
		http.DefaultClient); code != 2 {
		t.Errorf("an argument gave %d", code)
	}
}

func TestStatusReadsOkOnlyWithNoProblems(t *testing.T) {
	// the handler's rule on lines alone, any problem line fails the status
	for _, tc := range []struct {
		problems []string
		ok       bool
	}{{nil, true}, {[]string{"clock unsynced"}, false}} {
		r := statusOf([]string{"version v boot b"}, tc.problems)
		if r.OK != tc.ok || (tc.ok && r.Lines[0] != "ok") {
			t.Errorf("problems %v gave %+v", tc.problems, r)
		}
		if !tc.ok && !slices.Contains(r.Lines, "problem: clock unsynced") {
			t.Errorf("the problem line is missing: %v", r.Lines)
		}
	}
}

// TestOneCorePerStateFolder refuses a second core's lock while the first holds it
func TestOneCorePerStateFolder(t *testing.T) {
	dir := t.TempDir()
	first, err := lockState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := lockState(dir); err == nil {
		_ = second.Close()
		t.Fatal("a second core took the state folder's lock")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := lockState(dir)
	if err != nil {
		t.Fatalf("the lock stayed taken after the first core ended: %v", err)
	}
	_ = again.Close()
}

// TestWindowRunsOnTheCoresContext runs a window on the core's context, so a dropped call ends none
func TestWindowRunsOnTheCoresContext(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	var got []context.Context
	a := &app{life: life, runWindow: func(ctx context.Context, now bool) ([]string, error) {
		got = append(got, ctx)
		return []string{"rebooting"}, nil
	}}
	req, cancel := context.WithCancel(context.Background())
	cancel()
	for _, now := range []bool{true, false} {
		if resp := a.window(now)(req, ctl.Parsed{}); !resp.OK {
			t.Errorf("window now=%v answered %+v", now, resp)
		}
	}
	if len(got) != 2 {
		t.Fatalf("the window ran %d times", len(got))
	}
	for i, ctx := range got {
		if ctx.Err() != nil {
			t.Errorf("run %d got the ended request's context", i)
		}
	}
	stop()
	if got[0].Err() == nil {
		t.Error("the run's context outlives the core's")
	}
}

// TestRetireAndPullExcludeEachOther keeps a retire from removing the folder a pull installs
func TestRetireAndPullExcludeEachOther(t *testing.T) {
	a := &app{images: t.TempDir()}
	a.pullMu.Lock()
	resp := a.templateRetire(context.Background(), ctl.Parsed{Args: []string{"2026.12.1"}})
	a.pullMu.Unlock()
	if resp.OK || !strings.Contains(resp.Err, "an image pull or a template retire runs") {
		t.Errorf("a retire during a pull answered %+v", resp)
	}
}
