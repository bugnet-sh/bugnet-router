package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// The heartbeat addresses of the tests, whose secret part no output may show
const (
	okURL   = "https://hc.example/0b8d6f2e-secret-uuid"
	failURL = okURL + "/fail"
)

// heard is what one heartbeat run got, the core's reading through status and the addresses
type heard struct {
	ok           bool
	lines        []string
	err          error
	okAt, failAt string
}

// stubHeartbeat sets the env and replaces the outside ping, answering pingErr
func stubHeartbeat(t *testing.T, env map[string]string, pingErr error) *[]heard {
	t.Helper()
	var got []heard
	oldEnv, oldPing := getenv, pingRun
	getenv = func(k string) string { return env[k] }
	pingRun = func(ctx context.Context, status func() (bool, []string, error), ok, fail string,
		c *http.Client) error {
		if c == nil {
			t.Error("the heartbeat has no client")
		}
		if _, has := ctx.Deadline(); !has {
			t.Error("the heartbeat runs with no deadline")
		}
		h := heard{okAt: ok, failAt: fail}
		h.ok, h.lines, h.err = status()
		got = append(got, h)
		return pingErr
	}
	t.Cleanup(func() { getenv, pingRun = oldEnv, oldPing })
	return &got
}

var both = map[string]string{pingEnv: okURL, failEnv: failURL}

func TestPingRelaysTheCoreToTheHeartbeat(t *testing.T) {
	cases := []struct {
		name  string
		resp  ctl.Response
		err   error
		ok    bool
		lines []string
	}{
		{"a healthy core", ctl.Response{OK: true}, nil, true, nil},
		{"problem lines", ctl.Response{OK: true,
			Lines: []string{"reboot required", "SMART warning: \x1b[2Jsdb"}}, nil, true,
			[]string{"reboot required", "SMART warning: \\x1b[2Jsdb"}},
		{"a refusal", ctl.Response{Lines: []string{"state: x"}, Err: "boom"}, nil, false,
			[]string{"state: x", "boom"}},
		// a refusal with no reason adds no empty line, whose key would page each minute
		{"a refusal with no reason", ctl.Response{Lines: []string{"state: x"}}, nil, false,
			[]string{"state: x"}},
		{"no core", ctl.Response{}, errors.New("the core does not answer"), false, nil},
	}
	for _, c := range cases {
		sent := stub(t, c.resp, c.err)
		got := stubHeartbeat(t, both, nil)
		code, out, errOut := runArgs("ping")
		if code != 0 || len(*got) != 1 {
			t.Errorf("%s: ping gave %d %q %q with %d heartbeats", c.name, code, out, errOut,
				len(*got))
			continue
		}
		h := (*got)[0]
		if h.okAt != okURL || h.failAt != failURL {
			t.Errorf("%s: the heartbeat went to the wrong addresses", c.name)
		}
		if h.ok != c.ok || !slices.Equal(h.lines, c.lines) || (h.err != nil) != (c.err != nil) {
			t.Errorf("%s: the heartbeat read %v %q %v, want %v %q", c.name, h.ok, h.lines, h.err,
				c.ok, c.lines)
		}
		if len(*sent) != 1 || (*sent)[0].Cmd != "ping" {
			t.Errorf("%s: asked the core %+v", c.name, *sent)
		}
		if strings.Contains(out+errOut, "secret-uuid") {
			t.Errorf("%s: printed an address: %q %q", c.name, out, errOut)
		}
	}
}

func TestPingNeedsBothAddresses(t *testing.T) {
	for _, env := range []map[string]string{{}, {pingEnv: okURL}, {failEnv: failURL}} {
		sent := stub(t, ctl.Response{OK: true}, nil)
		got := stubHeartbeat(t, env, nil)
		code, out, errOut := runArgs("ping")
		if code != 1 || len(*got) != 0 || len(*sent) != 0 {
			t.Errorf("env %v gave %d with %d heartbeats and %d calls", env, code, len(*got),
				len(*sent))
		}
		if !strings.Contains(errOut, pingEnv) || !strings.Contains(errOut, failEnv) ||
			strings.Contains(out+errOut, "secret-uuid") {
			t.Errorf("env %v said %q %q", env, out, errOut)
		}
	}
	stub(t, ctl.Response{OK: true}, nil)
	stubHeartbeat(t, both, errors.New("the ok ping was answered 404"))
	if code, out, errOut := runArgs("ping"); code != 1 || !strings.Contains(errOut, "404") ||
		strings.Contains(out+errOut, "secret-uuid") {
		t.Errorf("a failed heartbeat gave %d %q %q", code, out, errOut)
	}
}

func TestPingBoundsTheCoresAnswer(t *testing.T) {
	stub(t, ctl.Response{}, nil)
	hung := make(chan struct{})
	t.Cleanup(func() { close(hung) })
	call = func(string, ctl.Request) (ctl.Response, error) {
		<-hung
		return ctl.Response{OK: true}, nil
	}
	old := coreWait
	coreWait = 50 * time.Millisecond
	t.Cleanup(func() { coreWait = old })
	got := stubHeartbeat(t, both, nil)
	start := time.Now()
	if code, _, _ := runArgs("ping"); code != 0 || len(*got) != 1 {
		t.Fatalf("a hung core gave %d with %d heartbeats", code, len(*got))
	}
	if h := (*got)[0]; h.err == nil || !strings.Contains(h.err.Error(), "does not answer") {
		t.Errorf("a hung core reads %v %q %v", h.ok, h.lines, h.err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a hung core held the heartbeat %v", took)
	}
}

// stubFiles points the window's files at a fresh folder
func stubFiles(t *testing.T) window.Files {
	t.Helper()
	dir := t.TempDir()
	old := files
	files = window.Files{Dir: dir, RebootFlag: filepath.Join(dir, "reboot-required")}
	if err := os.Mkdir(files.ReleaseDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { files = old })
	return files
}

func TestFCSecurityWritesTheMark(t *testing.T) {
	sent := stub(t, ctl.Response{OK: true}, nil)
	f := stubFiles(t)
	code, out, errOut := runArgs("fc-security", "v1.18.1")
	if code != 0 || !strings.Contains(out, "1.18.1") || errOut != "" {
		t.Errorf("fc-security gave %d %q %q", code, out, errOut)
	}
	if b, err := os.ReadFile(filepath.Join(f.Dir, window.SecurityFile)); err != nil ||
		string(b) != "1.18.1\n" {
		t.Errorf("the mark reads %q, %v", b, err)
	}
	if len(*sent) != 0 {
		t.Errorf("fc-security asked the core %+v", *sent)
	}
	if code, _, _ := runArgs("fc-security", "main"); code != 2 {
		t.Errorf("fc-security main gave %d", code)
	}
	geteuid = func() int { return 1000 }
	if code, _, errOut := runArgs("fc-security", "1.18.2"); code != 1 ||
		!strings.Contains(errOut, "root") {
		t.Errorf("fc-security as a user gave %d %q", code, errOut)
	}
}

func TestFCWatchWritesTheRelease(t *testing.T) {
	sent := stub(t, ctl.Response{OK: true}, nil)
	f := stubFiles(t)
	seen := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	oldLatest, oldNow := latestRelease, now
	t.Cleanup(func() { latestRelease, now = oldLatest, oldNow })
	now = func() time.Time { return seen }
	latestRelease = func(ctx context.Context, c *http.Client, url string) (string, error) {
		if url != window.FeedURL || c == nil {
			t.Errorf("fc-watch read %s", url)
		}
		if _, has := ctx.Deadline(); !has {
			t.Error("fc-watch reads the feed with no deadline")
		}
		return "v1.18.2", nil
	}
	code, out, errOut := runArgs("fc-watch")
	if code != 0 || !strings.Contains(out, "v1.18.2") || errOut != "" {
		t.Errorf("fc-watch gave %d %q %q", code, out, errOut)
	}
	if r, err := f.FCRelease(); err != nil || r.Latest != "v1.18.2" || !r.SeenAt.Equal(seen) {
		t.Errorf("the release reads %+v, %v", r, err)
	}
	if len(*sent) != 0 {
		t.Errorf("fc-watch asked the core %+v", *sent)
	}
	latestRelease = func(context.Context, *http.Client, string) (string, error) {
		return "", errors.New("the feed answered 403")
	}
	now = func() time.Time { return seen.Add(time.Hour) }
	if code, _, errOut := runArgs("fc-watch"); code != 1 || !strings.Contains(errOut, "403") {
		t.Errorf("a failed feed gave %d %q", code, errOut)
	}
	if r, _ := f.FCRelease(); !r.SeenAt.Equal(seen) {
		t.Errorf("a failed feed changed the release to %+v", r)
	}
	geteuid = func() int { return 1000 }
	if code, _, errOut := runArgs("fc-watch"); code != 1 || !strings.Contains(errOut, "root") {
		t.Errorf("fc-watch as a user gave %d %q", code, errOut)
	}
}

func TestEveryLocalCommandRuns(t *testing.T) {
	for _, c := range ctl.Commands {
		if _, ok := locals[c.Name]; c.Local != ok {
			t.Errorf("%s is local %v and has a handler %v", c.Name, c.Local, ok)
		}
	}
}
