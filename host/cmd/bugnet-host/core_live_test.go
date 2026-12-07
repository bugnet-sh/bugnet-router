//go:build linux

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// lockedBuffer is the core's log, written by its goroutines and read by the test
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// scratchConfig is host.toml with its binaries and folders in work, its empty pins binding no port
func scratchConfig(t *testing.T, work, bin string) string {
	t.Helper()
	var src []byte
	var err error
	for _, p := range []string{filepath.Join("..", "deploy-host", "host.toml"),
		filepath.Join("..", "..", "..", "deploy", "host", "host.toml")} {
		if src, err = os.ReadFile(p); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	doc := string(src)
	tpl := filepath.Join(work, "templates")
	for old, repl := range map[string]string{
		`dir = "/opt/bugnet/host/current"`:                 `dir = "` + bin + `"`,
		`templates_dir = "/var/lib/bugnet-host/templates"`: `templates_dir = "` + tpl + `"`,
		`cert_dir = "/var/lib/bugnet-host/relay"`:          `cert_dir = "` + work + `/relay"`,
	} {
		if !strings.Contains(doc, old) {
			t.Fatalf("host.toml lacks %s", old)
		}
		doc = strings.Replace(doc, old, repl, 1)
	}
	pin := regexp.MustCompile(`cert_sha256 = "[0-9a-f]{64}"`)
	doc = pin.ReplaceAllString(doc, `cert_sha256 = ""`)
	p := filepath.Join(work, "host.toml")
	if err := os.WriteFile(p, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := hostcfg.Load(p); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestCoreStartsOnAScratchStateDir recovers, serves and answers on a scratch host, then stops (S21)
func TestCoreStartsOnAScratchStateDir(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" || os.Geteuid() != 0 {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	bin := os.Getenv("BUGNET_HOST_BIN")
	if err := os.MkdirAll("/var/tmp/bugnet-host-test", 0o755); err != nil {
		t.Fatal(err)
	}
	work, err := os.MkdirTemp("/var/tmp/bugnet-host-test", "core-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(work) })
	for _, d := range []string{"state", "sock", "keys", "templates", "relay"} {
		if err := os.Mkdir(filepath.Join(work, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	b := make([]byte, 4)
	_, _ = io.ReadFull(rand.Reader, b)
	tag := hex.EncodeToString(b)
	state, sock := filepath.Join(work, "state"), filepath.Join(work, "sock")
	pool, err := disk.NewScratch(state, "bugnet-thin-t"+tag, 64<<20, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	helpers := cgroup.Root + "/bugnet-host-helpers-t" + tag
	cacheUnit := "bugnet-host-cache-tc" + tag + ".scope"
	t.Cleanup(func() {
		_ = (&cgroup.Group{Path: helpers}).Remove()
		_ = cgroup.Scope{Unit: cacheUnit, Slice: cgroup.RootSlice}.Remove()
	})
	args := []string{"-config", scratchConfig(t, work, bin), "-state", state, "-sock", sock,
		"-keys", filepath.Join(work, "keys"), "-helpers", helpers, "-cache-unit", cacheUnit,
		"-exe", "/nonexistent/bugnet-host", "-window", filepath.Join(work, "window.json"),
		"-reboot=false"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs lockedBuffer
	ended := make(chan int, 1)
	start := time.Now()
	go func() { ended <- coreMain(ctx, args, &logs) }()
	ctlSock := filepath.Join(sock, filepath.Base(ctl.Socket))
	call := func(cmd string, args ...string) ctl.Response {
		t.Helper()
		resp, err := ctl.Call(ctlSock, ctl.Request{Cmd: cmd, Args: args})
		if err != nil {
			t.Fatalf("%s: %v\n%s", cmd, err, logs.String())
		}
		return resp
	}
	for {
		if _, err := ctl.Call(ctlSock, ctl.Request{Cmd: "ping"}); err == nil {
			break
		}
		select {
		case code := <-ended:
			t.Fatalf("the core ended with %d before it served:\n%s", code, logs.String())
		case <-time.After(100 * time.Millisecond):
		}
		if time.Since(start) > time.Minute {
			t.Fatalf("the core did not serve its control socket in a minute:\n%s",
				logs.String())
		}
	}
	t.Logf("the core served its control socket after %v", time.Since(start).Round(
		time.Millisecond))
	// the release check's folder, which its unit binds in, is the core's to make
	if fi, err := os.Lstat(filepath.Join(state, window.ReleaseFolder)); err != nil ||
		!fi.IsDir() || fi.Mode().Perm() != 0o755 {
		t.Errorf("the release folder reads %v, %v, want a 0755 folder", fi, err)
	}
	// the first sweep ran before the socket served, so the host is read already
	status := call("status")
	t.Logf("first status:\n%s", strings.Join(status.Lines, "\n"))
	if text := strings.Join(status.Lines, "\n"); strings.Contains(text, "budget of -") ||
		strings.Contains(text, "no reading of the host") {
		t.Errorf("the core served before it read the host:\n%s", text)
	}
	// the API's refusal is a note, which the next sweep makes a problem line
	text := strings.Join(status.Lines, "\n")
	for deadline := time.Now().Add(25 * time.Second); !strings.Contains(text,
		"problem: core api") && time.Now().Before(deadline); {
		time.Sleep(time.Second)
		status = call("status")
		text = strings.Join(status.Lines, "\n")
	}
	t.Logf("status:\n%s", text)
	if status.OK {
		t.Error("status reads ok on a host whose API serves no TCP")
	}
	if !strings.Contains(text, "version "+filepath.Base(bin)) {
		t.Errorf("status names no release %s", filepath.Base(bin))
	}
	if strings.Contains(text, "recovery has not finished") {
		t.Error("recovery never ended before the core served")
	}
	// the API refused to bind with host.toml's empty pins, which reads as a problem line
	if !strings.Contains(text, "problem: core api") || !strings.Contains(text, "self-client") {
		t.Error("the API's refusal of the empty pins is no problem line")
	}
	if resp := call("template list"); !resp.OK || len(resp.Lines) != 0 {
		t.Errorf("template list on a fresh host: %+v", resp)
	}
	if resp := call("lab create", "--size", "canary"); resp.OK ||
		!strings.Contains(resp.Err, "no template of canary") {
		t.Errorf("a lab create with no template: %+v", resp)
	}
	if resp := call("whois", "10108", time.Now().UTC().Format(time.RFC3339)); !resp.OK ||
		len(resp.Lines) != 1 || !strings.HasPrefix(resp.Lines[0], "no VM held port") {
		t.Errorf("whois on a fresh host: %+v", resp)
	}
	if resp := call("ping"); !resp.OK {
		t.Errorf("ping: %+v", resp)
	}
	// the route socket answers the relay's group alone, the log socket the drain's user
	for name, want := range map[string]os.FileMode{filepath.Base(routes.Socket): 0o660,
		filepath.Base(logdrain.Socket): 0o666, filepath.Base(ctl.Socket): 0o600} {
		fi, err := os.Stat(filepath.Join(sock, name))
		if err != nil || fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != want {
			t.Errorf("%s is %v, want a socket of %v: %v", name, fi.Mode(), want, err)
		}
	}
	fi, err := os.Stat(filepath.Join(sock, filepath.Base(routes.Socket)))
	if g, gerr := user.LookupGroup("bnrelay"); err == nil && gerr == nil {
		if st := fi.Sys().(*syscall.Stat_t); strconv.Itoa(int(st.Gid)) != g.Gid {
			t.Errorf("the route socket is group %d, not bnrelay", st.Gid)
		}
	}
	// the helpers' group is the core's own top-level group, outside its unit, with no process
	procs, err := os.ReadFile(filepath.Join(helpers, "cgroup.procs"))
	if err != nil || len(bytes.TrimSpace(procs)) != 0 {
		t.Errorf("the helpers' group holds %q: %v", procs, err)
	}
	cancel()
	select {
	case code := <-ended:
		if code != 0 {
			t.Errorf("the core ended with %d:\n%s", code, logs.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("the core did not stop in 30 s:\n%s", logs.String())
	}
	for _, name := range []string{ctl.Socket, routes.Socket, logdrain.Socket} {
		if _, err := os.Lstat(filepath.Join(sock, filepath.Base(name))); !errors.Is(err,
			os.ErrNotExist) {
			t.Errorf("%s stayed after the core stopped: %v", filepath.Base(name), err)
		}
	}
	t.Logf("the core's log:\n%s", logs.String())
}
