package main

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
)

// stub replaces the socket call, the pool init and the uid for one test
func stub(t *testing.T, resp ctl.Response, err error) *[]ctl.Request {
	t.Helper()
	var sent []ctl.Request
	oldCall, oldInit, oldUID := call, poolInit, geteuid
	call = func(path string, r ctl.Request) (ctl.Response, error) {
		if path != ctl.Socket {
			t.Errorf("called %s, not the core's socket", path)
		}
		sent = append(sent, r)
		return resp, err
	}
	poolInit = func(string, string) error {
		t.Error("pool init ran")
		return nil
	}
	geteuid = func() int { return 0 }
	t.Cleanup(func() { call, poolInit, geteuid = oldCall, oldInit, oldUID })
	return &sent
}

func runArgs(args ...string) (int, string, string) {
	var out, errOut bytes.Buffer
	code := run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestEveryCommandReachesTheCore(t *testing.T) {
	samples := map[string][]string{
		"status":   nil,
		"cordon":   {"--reason", "kernel"},
		"uncordon": nil,
		"drain-by": {"clear"},
		"destroy":  {"vm-0123456789abcdef0123"},
		"image pull": {"sha256:" + strings.Repeat("0f", 32), "--version", "2026.12.1",
			"--base-sha256", strings.Repeat("1a", 32), "--kernel-sha256", strings.Repeat("2b", 32)},
		"template build":  {"--version", "2026.12.1", "--size", "2x2"},
		"template check":  {"--version", "2026.12.1"},
		"template retire": {"2026.12.1"},
		"template list":   nil,
		"allow":           {"198.51.100.7", "--for", "2h"},
		"certs":           nil,
		"certs put":       {"/root/gate.pem", "/root/gate-key.pem"},
		"lab create":      {"--size", "canary"},
		"lab exec":        {"vm-0123456789abcdef0123", "--", "uname", "-a"},
		"lab destroy":     {"vm-0123456789abcdef0123"},
		"whois":           {"10108", "2026-12-04T10:00:00Z"},
		"window now":      nil,
		"window run":      nil,
	}
	for _, c := range ctl.Commands {
		// ping reaches the core too, then the outside heartbeat, which its own tests cover
		if c.Local || c.Name == heartbeatCmd {
			continue
		}
		args, ok := samples[c.Name]
		if !ok {
			t.Errorf("no sample for %s", c.Name)
			continue
		}
		sent := stub(t, ctl.Response{OK: true, Lines: []string{"done " + c.Name}}, nil)
		code, out, errOut := runArgs(append(strings.Fields(c.Name), args...)...)
		if code != 0 || out != "done "+c.Name+"\n" || errOut != "" {
			t.Errorf("%s gave %d %q %q", c.Name, code, out, errOut)
		}
		if len(*sent) != 1 || (*sent)[0].Cmd != c.Name || !slices.Equal((*sent)[0].Args, args) {
			t.Errorf("%s sent %+v", c.Name, *sent)
		}
	}
}

func TestUsageAndFailures(t *testing.T) {
	sent := stub(t, ctl.Response{OK: true}, nil)
	for _, args := range [][]string{nil, {"nope"}, {"template"}, {"destroy", "x"},
		{"status", "extra"}} {
		code, _, errOut := runArgs(args...)
		if code != 2 || !strings.Contains(errOut, "usage: bugnet-hostctl") {
			t.Errorf("%q gave %d %q", args, code, errOut)
		}
	}
	// the list says ping sends a real heartbeat, so no operator runs it to read the lines
	if _, _, errOut := runArgs(); !strings.Contains(errOut, "sends a real ping") {
		t.Errorf("the usage does not say what ping sends: %q", errOut)
	}
	if len(*sent) != 0 {
		t.Errorf("bad command lines reached the core: %+v", *sent)
	}
	stub(t, ctl.Response{Err: "cordoned already", Lines: []string{"state: cordoned"}}, nil)
	if code, out, errOut := runArgs("cordon"); code != 1 || out != "state: cordoned\n" ||
		!strings.Contains(errOut, "cordoned already") {
		t.Errorf("a refusal gave %d %q %q", code, out, errOut)
	}
	stub(t, ctl.Response{}, errors.New("the core does not answer"))
	if code, _, errOut := runArgs("status"); code != 1 ||
		!strings.Contains(errOut, "does not answer") {
		t.Errorf("a dead socket gave %d %q", code, errOut)
	}
}

func TestLinesNeverDriveTheTerminal(t *testing.T) {
	stub(t, ctl.Response{OK: true, Lines: []string{"ok\x1b[2J\x07end\ttab\u009b"}}, nil)
	_, out, _ := runArgs("lab", "exec", "vm-0123456789abcdef0123", "--", "cat", "x")
	if strings.ContainsAny(out, "\x1b\x07\u009b") || !strings.Contains(out, "\\x1b[2J") ||
		!strings.Contains(out, "end\ttab") {
		t.Errorf("a line from a guest prints as %q", out)
	}
}

func TestPoolInit(t *testing.T) {
	args := []string{"pool", "init", "--meta", "/dev/disk/by-id/x-part1", "--data",
		"/dev/disk/by-id/x-part2"}
	var got []string
	sent := stub(t, ctl.Response{}, errors.New("no core"))
	poolInit = func(meta, data string) error {
		got = []string{meta, data}
		return nil
	}
	if code, out, errOut := runArgs(args...); code != 0 || errOut != "" ||
		!strings.Contains(out, "bugnet-thin") {
		t.Errorf("pool init gave %d %q %q", code, out, errOut)
	}
	if !slices.Equal(got, []string{"/dev/disk/by-id/x-part1", "/dev/disk/by-id/x-part2"}) {
		t.Errorf("pool init made the pool over %q", got)
	}
	if len(*sent) != 1 || (*sent)[0].Cmd != "ping" {
		t.Errorf("pool init asked the core %+v, want one ping", *sent)
	}

	stub(t, ctl.Response{OK: true}, nil)
	if code, _, errOut := runArgs(args...); code != 1 || !strings.Contains(errOut, "core") {
		t.Errorf("pool init beside a running core gave %d %q", code, errOut)
	}
	stub(t, ctl.Response{}, errors.New("no core"))
	geteuid = func() int { return 1000 }
	if code, _, errOut := runArgs(args...); code != 1 || !strings.Contains(errOut, "root") {
		t.Errorf("pool init as a user gave %d %q", code, errOut)
	}
	stub(t, ctl.Response{}, errors.New("no core"))
	poolInit = func(string, string) error { return errors.New("sdb1 is not blank") }
	if code, _, errOut := runArgs(args...); code != 1 || !strings.Contains(errOut, "blank") {
		t.Errorf("a failed pool init gave %d %q", code, errOut)
	}
	if code, _, _ := runArgs("pool", "init", "--meta", "/dev/sdb1"); code != 2 {
		t.Errorf("pool init without --data gave %d", code)
	}
}
