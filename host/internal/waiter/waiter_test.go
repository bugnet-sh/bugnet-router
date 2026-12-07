package waiter

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

func statusFile(t *testing.T) (*os.File, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "vm-0123.exit")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f, path
}

func TestStatusRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 4, 10, 11, 12, 13, time.UTC)
	for _, st := range []Status{
		{PID: 4242, Code: 3, At: at},
		{PID: 4243, Code: 0, At: at},
		{PID: 4244, Signal: 9, Signaled: true, At: at},
	} {
		f, path := statusFile(t)
		if _, ok, err := Read(path); ok || err != nil {
			t.Fatalf("an empty file reads %v, %v", ok, err)
		}
		old := "a longer line that the status must replace entirely, all of it\n"
		if _, err := f.WriteString(old); err != nil {
			t.Fatal(err)
		}
		if err := writeStatus(f, st); err != nil {
			t.Fatal(err)
		}
		got, ok, err := Read(path)
		if err != nil || !ok || got != st {
			t.Errorf("read back %+v, %v, %v, want %+v", got, ok, err, st)
		}
	}
	missing := filepath.Join(t.TempDir(), "vm-gone.exit")
	if st, ok, err := Read(missing); ok || err != nil || st != (Status{}) {
		t.Errorf("a missing file reads %+v, %v, %v", st, ok, err)
	}
}

func TestReadRefusesAGuess(t *testing.T) {
	const at = `"at":"2026-12-04T10:11:12Z"`
	good := `{"pid":4242,"code":3,"signal":0,"signaled":false,` + at + `}`
	for name, body := range map[string]string{
		"cut short":       `{"pid":4242,"code":3,"sig`,
		"unknown field":   `{"pid":4242,"code":3,"signal":0,"signaled":false,"x":1,` + at + `}`,
		"no pid":          `{"pid":0,"code":3,"signal":0,"signaled":false,` + at + `}`,
		"no time":         `{"pid":4242,"code":3,"signal":0,"signaled":false}`,
		"code 256":        `{"pid":4242,"code":256,"signal":0,"signaled":false,` + at + `}`,
		"signal 0":        `{"pid":4242,"code":0,"signal":0,"signaled":true,` + at + `}`,
		"code and signal": `{"pid":4242,"code":1,"signal":9,"signaled":true,` + at + `}`,
		"signal unsent":   `{"pid":4242,"code":0,"signal":9,"signaled":false,` + at + `}`,
		"two lines":       good + "\n{}",
		"too long":        strings.Repeat(" ", 5000),
	} {
		path := filepath.Join(t.TempDir(), "s.exit")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if st, ok, err := Read(path); err == nil || ok {
			t.Errorf("%s: read %+v, %v, %v, want an error", name, st, ok, err)
		}
	}
}

func TestParseArgs(t *testing.T) {
	jailer := []string{"/opt/bugnet/host/current/jailer", "--id", "vm-1"}
	a, err := parseArgs(append([]string{"-uid", "202007", "-cgroup",
		"bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope", "--"}, jailer...))
	if err != nil {
		t.Fatal(err)
	}
	if a.uid != 202007 || a.cgroup != "bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope" ||
		!slices.Equal(a.jailer, jailer) {
		t.Errorf("parsed %+v", a)
	}
	for name, args := range map[string][]string{
		"no jailer":       {"-uid", "202007", "-cgroup", "a.slice/b.scope", "--"},
		"root uid":        {"-uid", "0", "-cgroup", "a.slice/b.scope", "--", "/j"},
		"no cgroup":       {"-uid", "202007", "--", "/j"},
		"absolute cgroup": {"-uid", "202007", "-cgroup", "/a.slice/b.scope", "--", "/j"},
		"cgroup with ..":  {"-uid", "202007", "-cgroup", "a.slice/../b.scope", "--", "/j"},
		"relative jailer": {"-uid", "202007", "-cgroup", "a.slice/b.scope", "--", "jailer"},
		"unknown flag":    {"-uid", "202007", "-x", "1", "-cgroup", "a.slice/b.scope", "--", "/j"},
	} {
		if a, err := parseArgs(args); err == nil {
			t.Errorf("%s: parsed %+v", name, a)
		}
	}
}

func TestSpawnArgv(t *testing.T) {
	scope := cgroup.VMScope("s7", cgroup.Limits{MemoryMax: 2096 << 20, CPUQuota: 200000,
		CPUPeriod: 100000, PidsMax: 64})
	jailer := []string{"/opt/bugnet/host/current/jailer", "--id", "vm-1"}
	argv, err := spawnArgv("/opt/bugnet/host/current/bugnet-host", scope, jailer, 202007)
	if err != nil {
		t.Fatal(err)
	}
	if got := VMMCgroup(scope); got != "bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope/vmm" {
		t.Errorf("VMMCgroup %q", got)
	}
	line := strings.Join(argv, " ")
	if !strings.HasPrefix(line, "/usr/bin/systemd-run --scope ") ||
		!strings.Contains(line, " --unit=bugnet-vm-s7.scope ") {
		t.Errorf("the waiter does not start as the scope's first process: %s", line)
	}
	tail := " -- /opt/bugnet/host/current/bugnet-host waiter -uid 202007 -cgroup " +
		"bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope -- /opt/bugnet/host/current/jailer " +
		"--id vm-1"
	if !strings.HasSuffix(line, tail) {
		t.Errorf("argv\n%s\ndoes not end with\n%s", line, tail)
	}
	for name, s := range map[string]cgroup.Scope{
		"no memory.max": cgroup.VMScope("s7", cgroup.Limits{CPUQuota: 200000, CPUPeriod: 100000,
			PidsMax: 64}),
		"no pids.max": cgroup.VMScope("s7", cgroup.Limits{MemoryMax: 1 << 30, CPUQuota: 200000,
			CPUPeriod: 100000}),
		"no cpu.max": cgroup.VMScope("s7", cgroup.Limits{MemoryMax: 1 << 30, PidsMax: 64}),
	} {
		if _, err := spawnArgv("/x/bugnet-host", s, jailer, 202007); err == nil {
			t.Errorf("%s: a VM scope with no cap was spawned", name)
		}
	}
	if _, err := spawnArgv("/x/bugnet-host", scope, jailer, 0); err == nil {
		t.Error("a waiter that keeps root was spawned")
	}
	if _, err := spawnArgv("bugnet-host", scope, jailer, 202007); err == nil {
		t.Error("a relative exe was spawned")
	}
}
