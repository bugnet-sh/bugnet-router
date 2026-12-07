package cgroup

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

const mib = 1 << 20

// io2x2 is the [io] section of deploy/host/host.toml
var io2x2 = hostcfg.IO{Device: "sdb", ReadBps: 50_000_000, WriteBps: 50_000_000,
	ReadIOPS: 200, WriteIOPS: 200, Weight: 100}

// overhead is R9's 40 MiB base plus guest over 256, as hostcfg.Admission.OverheadFor reads it
var overhead = hostcfg.Admission{OverheadBaseMiB: 40, OverheadDivisor: 256}

func limits2x2() Limits {
	s := hostcfg.Size{Name: "2x2", VCPU: 2, MemoryMiB: 2048, DiskGiB: 10}
	return LimitsFor(s, overhead.OverheadFor(s.MemoryMiB), io2x2)
}

// fakeSys makes a block device folder like /sys/class/block with sdb at 8:16
func fakeSys(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sdb"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sdb", "dev"), []byte("8:16\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := sysBlock
	sysBlock = dir
	t.Cleanup(func() { sysBlock = old })
}

func TestLimitsFor2x2(t *testing.T) {
	l := limits2x2()
	want := Limits{
		MemoryMax: (2048 + 40 + 8) * mib,
		CPUQuota:  200000, CPUPeriod: 100000,
		CPUWeight: 200, PidsMax: 64,
		IOMax:    []IOMax{{Dev: "sdb", RBps: 50_000_000, WBps: 50_000_000, RIOps: 200, WIOps: 200}},
		IOWeight: 100,
	}
	if !reflect.DeepEqual(l, want) {
		t.Fatalf("LimitsFor(2x2) = %+v, want %+v", l, want)
	}
	fakeSys(t)
	files, err := l.files()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, f := range files {
		got[f.name] = f.value
	}
	wantFiles := map[string]string{
		"memory.max":      "2197815296",
		"memory.swap.max": "0",
		"cpu.max":         "200000 100000",
		"cpu.weight":      "200",
		"pids.max":        "64",
		"io.max":          "8:16 rbps=50000000 wbps=50000000 riops=200 wiops=200",
		"io.weight":       "default 100",
	}
	if !reflect.DeepEqual(got, wantFiles) {
		t.Errorf("files %v, want %v", got, wantFiles)
	}
	props, err := l.properties()
	if err != nil {
		t.Fatal(err)
	}
	wantProps := []string{"MemorySwapMax=0", "MemoryMax=2197815296", "CPUQuota=200%",
		"CPUQuotaPeriodSec=100000us", "CPUWeight=200", "TasksMax=64",
		"IOReadBandwidthMax=/dev/sdb 50000000", "IOWriteBandwidthMax=/dev/sdb 50000000",
		"IOReadIOPSMax=/dev/sdb 200", "IOWriteIOPSMax=/dev/sdb 200", "IOWeight=100"}
	if !slices.Equal(props, wantProps) {
		t.Errorf("properties\n%q\nwant\n%q", props, wantProps)
	}
}

func TestLimitsForScalesWithTheSize(t *testing.T) {
	s := hostcfg.Size{Name: "4x12", VCPU: 4, MemoryMiB: 12288, DiskGiB: 100}
	l := LimitsFor(s, overhead.OverheadFor(s.MemoryMiB), io2x2)
	if l.MemoryMax != (12288+40+48)*mib || l.CPUQuota != 400000 || l.CPUWeight != 400 {
		t.Errorf("4x12 limits %+v", l)
	}
}

func TestExitReason(t *testing.T) {
	for _, tc := range []struct {
		before, after MemEvents
		want          string
	}{
		{MemEvents{}, MemEvents{OOM: 1, OOMKill: 1}, "oom"},
		{MemEvents{}, MemEvents{OOM: 1}, "oom"},
		{MemEvents{OOM: 2, OOMKill: 2}, MemEvents{OOM: 2, OOMKill: 3}, "host_oom"},
		{MemEvents{}, MemEvents{OOMKill: 1}, "host_oom"},
		{MemEvents{OOM: 1, OOMKill: 1}, MemEvents{OOM: 1, OOMKill: 1}, ""},
		{MemEvents{}, MemEvents{}, ""},
	} {
		if got := ExitReason(tc.before, tc.after); got != tc.want {
			t.Errorf("ExitReason(%+v, %+v) = %q, want %q", tc.before, tc.after, got, tc.want)
		}
	}
}

func TestLimitsRefused(t *testing.T) {
	fakeSys(t)
	for name, l := range map[string]Limits{
		"negative memory":  {MemoryMax: -1},
		"quota no period":  {CPUQuota: 100000},
		"weight too big":   {CPUWeight: 10001},
		"device with path": {IOMax: []IOMax{{Dev: "../sdb", RBps: 1}}},
		"unknown device":   {IOMax: []IOMax{{Dev: "sdz", RBps: 1}}},
		"odd quota":        {CPUQuota: 33333, CPUPeriod: 100000},
	} {
		_, ferr := l.files()
		_, perr := l.properties()
		if ferr == nil || perr == nil {
			t.Errorf("%s: files error %v, properties error %v, want both refused", name, ferr,
				perr)
		}
	}
}

func TestScopeCommand(t *testing.T) {
	fakeSys(t)
	s := VMScope("s7", limits2x2())
	if s.Unit != "bugnet-vm-s7.scope" || s.Slice != "bugnet-vms.slice" {
		t.Fatalf("scope %+v", s)
	}
	if s.Rel() != "bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope" {
		t.Errorf("Rel %q", s.Rel())
	}
	if s.Group().Path != "/sys/fs/cgroup/bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope" {
		t.Errorf("Group %q", s.Group().Path)
	}
	argv, err := s.Command([]string{"/opt/bugnet/host/current/bugnet-host", "waiter"})
	if err != nil {
		t.Fatal(err)
	}
	line := strings.Join(argv, "\x00")
	for _, want := range []string{"/usr/bin/systemd-run\x00--scope\x00--quiet\x00--collect",
		"--unit=bugnet-vm-s7.scope", "--slice=bugnet-vms.slice", "--property=Delegate=yes",
		"--property=MemoryMax=2197815296", "--property=MemorySwapMax=0",
		"--property=IOWriteIOPSMax=/dev/sdb 200",
		"\x00--\x00/opt/bugnet/host/current/bugnet-host\x00waiter"} {
		if !strings.Contains(line, want) {
			t.Errorf("argv lacks %q:\n%q", want, argv)
		}
	}
	if !strings.HasSuffix(line, "--\x00/opt/bugnet/host/current/bugnet-host\x00waiter") {
		t.Errorf("argv does not end with the command:\n%q", argv)
	}
	for _, bad := range []Scope{{Unit: "x.service", Slice: VMSlice}, {Unit: "../a.scope",
		Slice: VMSlice}, {Unit: "a.scope", Slice: "a/b.slice"}} {
		if _, err := bad.Command([]string{"true"}); err == nil {
			t.Errorf("Command took the scope %+v", bad)
		}
	}
	if _, err := s.Command(nil); err == nil {
		t.Error("Command took an empty argv")
	}
}

func TestSlicePath(t *testing.T) {
	for in, want := range map[string]string{"-.slice": "", "bugnet.slice": "bugnet.slice",
		"bugnet-vms.slice": "bugnet.slice/bugnet-vms.slice",
		"a-b-c.slice":      "a.slice/a-b.slice/a-b-c.slice"} {
		if got := slicePath(in); got != want {
			t.Errorf("slicePath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCacheScope(t *testing.T) {
	a := hostcfg.Admission{TemplateBudgetMiB: 1280, OriginCacheMiB: 2048}
	s := CacheScope(a)
	if s.Unit != "bugnet-host-cache.scope" || s.Slice != "-.slice" || s.Rel() != s.Unit {
		t.Fatalf("cache scope %+v at %q", s, s.Rel())
	}
	want := Limits{MemoryMin: 1280 * mib, MemoryLow: (1280 + 2048) * mib}
	if !reflect.DeepEqual(s.Limits, want) {
		t.Errorf("cache limits %+v, want %+v", s.Limits, want)
	}
	props, err := s.Limits.properties()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(props, []string{"MemorySwapMax=0", "MemoryMin=1342177280",
		"MemoryLow=3489660928"}) {
		t.Errorf("cache properties %q", props)
	}
}

// fakeGroup makes a folder that reads like a cgroup with the given files
func fakeGroup(t *testing.T, files map[string]string) *Group {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return &Group{Path: dir}
}

func TestGroupReads(t *testing.T) {
	g := fakeGroup(t, map[string]string{
		"cgroup.events":  "populated 1\nfrozen 0\n",
		"memory.current": "7864320\n",
		"memory.events":  "low 0\nhigh 0\nmax 12\noom 2\noom_kill 3\noom_group_kill 0\n",
	})
	if p, err := g.Populated(); err != nil || !p {
		t.Errorf("Populated %v %v", p, err)
	}
	if c, err := g.Current(); err != nil || c != 7864320 {
		t.Errorf("Current %d %v", c, err)
	}
	if e, err := g.Events(); err != nil || e != (MemEvents{OOM: 2, OOMKill: 3}) {
		t.Errorf("Events %+v %v", e, err)
	}
	bad := fakeGroup(t, map[string]string{"cgroup.events": "frozen 0\n",
		"memory.events": "oom 1\n", "memory.current": "x\n"})
	if _, err := bad.Populated(); err == nil {
		t.Error("Populated read a file with no populated line")
	}
	if _, err := bad.Events(); err == nil {
		t.Error("Events read a file with no oom_kill line")
	}
	if _, err := bad.Current(); err == nil {
		t.Error("Current read a word")
	}
	gone := &Group{Path: filepath.Join(t.TempDir(), "gone")}
	if p, err := gone.Populated(); err != nil || p {
		t.Errorf("a gone group reads populated %v, %v", p, err)
	}
	if err := gone.Kill(); err != nil {
		t.Errorf("Kill of a gone group: %v", err)
	}
	if err := gone.Remove(); err != nil {
		t.Errorf("Remove of a gone group: %v", err)
	}
	if _, err := gone.Events(); err == nil {
		t.Error("Events of a gone group read nothing as no event")
	}
}

func TestKillWritesOne(t *testing.T) {
	g := fakeGroup(t, map[string]string{"cgroup.events": "populated 0\n", "cgroup.kill": ""})
	if err := g.Kill(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(g.Path, "cgroup.kill")); string(b) != "1" {
		t.Errorf("cgroup.kill holds %q", b)
	}
	old := killWait
	killWait = 0
	defer func() { killWait = old }()
	stuck := fakeGroup(t, map[string]string{"cgroup.events": "populated 1\n", "cgroup.kill": ""})
	if err := stuck.Kill(); err == nil {
		t.Error("Kill of a group that stays populated reported success")
	}
}

// A killed VMM ends only once its disk's dirty pages reach the spinning pool disk
func TestKillWaitsOutADiskFlush(t *testing.T) {
	if killWait < 30*time.Second {
		t.Errorf("killWait %v ends before a measured 18 s flush has room to finish", killWait)
	}
}

func TestAddThreads(t *testing.T) {
	g := fakeGroup(t, map[string]string{"cgroup.procs": ""})
	if err := g.AddThreads([]int{41, 42}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(g.Path, "cgroup.procs")); string(b) != "42" {
		t.Errorf("the last write was %q, each tid is its own write", b)
	}
	if err := g.AddThreads([]int{0}); err == nil {
		t.Error("AddThreads took tid 0")
	}
}

func TestCreateWritesFiles(t *testing.T) {
	fakeSys(t)
	parent := fakeGroup(t, map[string]string{"cgroup.subtree_control": "memory\n"})
	g, err := Create(parent.Path, "vm", limits2x2())
	if err != nil {
		t.Fatal(err)
	}
	if g.Path != filepath.Join(parent.Path, "vm") {
		t.Errorf("path %q", g.Path)
	}
	// a plain folder keeps only the last write, which names the controllers not yet on
	if b, _ := os.ReadFile(filepath.Join(parent.Path, "cgroup.subtree_control")); string(b) !=
		"+pids +cpu +io" {
		t.Errorf("subtree_control got %q", b)
	}
	for name, want := range map[string]string{"memory.max": "2197815296",
		"memory.swap.max": "0", "cpu.max": "200000 100000", "pids.max": "64",
		"io.max":    "8:16 rbps=50000000 wbps=50000000 riops=200 wiops=200",
		"io.weight": "default 100", "cpu.weight": "200"} {
		if b, err := os.ReadFile(filepath.Join(g.Path, name)); err != nil || string(b) != want {
			t.Errorf("%s holds %q (%v), want %q", name, b, err, want)
		}
	}
	if _, err := Create(parent.Path, "vm", limits2x2()); err == nil {
		t.Error("Create took a group that exists")
	}
	for _, name := range []string{"", ".", "..", "a/b"} {
		if _, err := Create(parent.Path, name, Limits{}); err == nil {
			t.Errorf("Create took the name %q", name)
		}
	}
}

func TestGoneCoversARemovedGroup(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&os.PathError{Op: "read", Path: "cgroup.events", Err: syscall.ENODEV}, true},
		{&os.PathError{Op: "open", Path: "cgroup.events", Err: syscall.ENOENT}, true},
		{&os.PathError{Op: "rmdir", Path: "vm", Err: syscall.EBUSY}, false},
		{nil, false},
	} {
		if got := gone(tc.err); got != tc.want {
			t.Errorf("gone(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestCPUReadsUsage(t *testing.T) {
	g := &Group{Path: t.TempDir()}
	if err := os.WriteFile(filepath.Join(g.Path, "cpu.stat"),
		[]byte("usage_usec 2500000\nuser_usec 2000000\nsystem_usec 500000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := g.CPU(); err != nil || got != 2500*time.Millisecond {
		t.Errorf("CPU = %v, %v, want 2.5s", got, err)
	}
	if err := os.WriteFile(filepath.Join(g.Path, "cpu.stat"), []byte("user_usec 1\n"),
		0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CPU(); err == nil {
		t.Error("a cpu.stat without usage_usec read")
	}
}

func TestKVMThreadsByName(t *testing.T) {
	dir := t.TempDir()
	old := procDir
	t.Cleanup(func() { procDir = old })
	procDir = dir
	// a kernel thread's flags carry PF_KTHREAD 0x200000, a user process's never
	const kthread, user = "2129984", "4194560"
	for pid, task := range map[string][2]string{
		"12":   {"kvm-pit/1", kthread},
		"13":   {"kvm-nx-lpage-recovery-4401", kthread},
		"14":   {"firecracker", user},
		"15":   {"kvm", kthread},
		"self": {"kvm-pit/9", kthread},
		"16":   {"kvm-pit-not/1", kthread},
		// a user process that named itself as KVM's thread, which the core would move
		"17": {"kvm-pit/4242", user},
		"18": {"kvm-pit/7", ""},
	} {
		if err := os.MkdirAll(filepath.Join(dir, pid), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, pid, "comm"), []byte(task[0]+"\n"),
			0o644); err != nil {
			t.Fatal(err)
		}
		if task[1] == "" {
			continue
		}
		stat := fmt.Sprintf("%s (%s) S 2 0 0 0 -1 %s 0 0 0 0 0 0 0 0 20 0 1 0 5 0 0\n", pid,
			task[0]+") (x", task[1])
		if err := os.WriteFile(filepath.Join(dir, pid, "stat"), []byte(stat), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := KVMThreads()
	if err != nil || !slices.Equal(got, []int{12, 13}) {
		t.Errorf("KVMThreads = %v, %v, want [12 13]", got, err)
	}
}
