//go:build linux

package cgroup

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

func live(t *testing.T) {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
}

func randName(t *testing.T) string {
	t.Helper()
	b := make([]byte, 5)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// sdb is the thin pool's disk, which the [io] section of host.toml names
func sdbNumber(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("/sys/class/block/sdb/dev")
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// heldScope starts a scope of the test's own with an idle holder and removes it after the test
func heldScope(t *testing.T, s Scope) *Group {
	t.Helper()
	g, err := s.Hold()
	t.Cleanup(func() {
		if err := s.Remove(); err != nil {
			t.Errorf("remove %s: %v", s.Unit, err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func procs(t *testing.T, g *Group) []int {
	t.Helper()
	var out []int
	for _, f := range strings.Fields(readFile(t, filepath.Join(g.Path, "cgroup.procs"))) {
		pid, err := strconv.Atoi(f)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, pid)
	}
	return out
}

// status reads one line of /proc/<pid>/status, such as Uid or CapEff
func status(t *testing.T, pid int, key string) string {
	t.Helper()
	for _, line := range strings.Split(readFile(t, "/proc/"+strconv.Itoa(pid)+"/status"),
		"\n") {
		if k, v, ok := strings.Cut(line, ":"); ok && k == key {
			return strings.Join(strings.Fields(v), " ")
		}
	}
	t.Fatalf("pid %d has no %s line", pid, key)
	return ""
}

func wantLimitFiles(t *testing.T, dir string) {
	t.Helper()
	for name, want := range map[string]string{
		"memory.max":      "2197815296",
		"memory.swap.max": "0",
		"cpu.max":         "200000 100000",
		"cpu.weight":      "200",
		"pids.max":        "64",
		"io.max":          sdbNumber(t) + " rbps=50000000 wbps=50000000 riops=200 wiops=200",
		"io.weight":       "default 100",
	} {
		if got := readFile(t, filepath.Join(dir, name)); got != want {
			t.Errorf("%s/%s reads %q, want %q", dir, name, got, want)
		}
	}
}

func TestCgroupScopeKeepsLimits(t *testing.T) {
	live(t)
	s := VMScope("t"+randName(t), limits2x2())
	g := heldScope(t, s)
	if g.Path != filepath.Join(Root, "bugnet.slice/bugnet-vms.slice", s.Unit) {
		t.Fatalf("scope cgroup %s", g.Path)
	}
	wantLimitFiles(t, g.Path)
	holders := procs(t, g)
	if len(holders) != 1 {
		t.Fatalf("scope holds %v, want one holder", holders)
	}
	h := holders[0]
	if uid := status(t, h, "Uid"); uid != "65534 65534 65534 65534" {
		t.Errorf("holder uid %s", uid)
	}
	if groups := status(t, h, "Groups"); groups != "" {
		t.Errorf("holder keeps groups %q", groups)
	}
	if capEff := status(t, h, "CapEff"); capEff != "0000000000000000" {
		t.Errorf("holder CapEff %s", capEff)
	}
	if out, err := exec.Command(systemctl, "daemon-reload").CombinedOutput(); err != nil {
		t.Fatalf("daemon-reload: %v: %s", err, out)
	}
	wantLimitFiles(t, g.Path)
	if again, err := s.Hold(); err != nil || again.Path != g.Path {
		t.Fatalf("a second Hold: %v at %v", err, again)
	}
	if now := procs(t, g); len(now) != 1 || now[0] != h {
		t.Errorf("a second Hold changed the holders from %d to %v", h, now)
	}
	if err := s.Remove(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(g.Path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the scope's cgroup stays after Remove: %v", err)
	}
	out, _ := exec.Command(systemctl, "show", "-P", "LoadState", s.Unit).Output()
	if state := strings.TrimSpace(string(out)); state != "not-found" {
		t.Errorf("the unit stays %q after Remove", state)
	}
}

// delegated makes a scope whose holder sits in a leaf, so groups can be made beside it
func delegated(t *testing.T) *Group {
	t.Helper()
	s := VMScope("t"+randName(t), Limits{MemoryMax: 1 << 30, PidsMax: 64})
	g := heldScope(t, s)
	hold := filepath.Join(g.Path, "hold")
	if err := os.Mkdir(hold, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, pid := range procs(t, g) {
		if err := os.WriteFile(filepath.Join(hold, "cgroup.procs"),
			[]byte(strconv.Itoa(pid)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return g
}

func TestCgroupCreateWritesLimits(t *testing.T) {
	live(t)
	parent := delegated(t)
	g, err := Create(parent.Path, "vm", limits2x2())
	if err != nil {
		t.Fatal(err)
	}
	wantLimitFiles(t, g.Path)
	if _, err := Create(parent.Path, "vm", limits2x2()); err == nil {
		t.Error("Create took a group that exists")
	}
	if err := g.Remove(); err != nil {
		t.Fatal(err)
	}
}

func TestCgroupKillEndsAll(t *testing.T) {
	live(t)
	parent := delegated(t)
	g, err := Create(parent.Path, "vm", Limits{MemoryMax: 256 << 20, PidsMax: 64})
	if err != nil {
		t.Fatal(err)
	}
	var cmds []*exec.Cmd
	for range 3 {
		cmd := exec.Command("/usr/bin/sleep", "300")
		if err := g.Start(cmd); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	if got := procs(t, g); len(got) != 3 {
		t.Fatalf("group holds %v, want three", got)
	}
	if p, err := g.Populated(); err != nil || !p {
		t.Fatalf("Populated %v, %v", p, err)
	}
	if c, err := g.Current(); err != nil || c <= 0 {
		t.Errorf("Current %d, %v", c, err)
	}
	if e, err := g.Events(); err != nil || e != (MemEvents{}) {
		t.Errorf("Events %+v, %v", e, err)
	}
	if err := g.Kill(); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range cmds {
		err := cmd.Wait()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Errorf("pid %d ended %v, want SIGKILL", cmd.Process.Pid, err)
		}
	}
	if p, err := g.Populated(); err != nil || p {
		t.Errorf("Populated after Kill %v, %v", p, err)
	}
	if err := g.Remove(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(g.Path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Remove left %s: %v", g.Path, err)
	}
}

func TestCgroupCacheHoldsPreRead(t *testing.T) {
	live(t)
	a := hostcfg.Admission{TemplateBudgetMiB: 64, OriginCacheMiB: 64}
	s := CacheScope(a)
	s.Unit = "bugnet-host-cache-t" + randName(t) + ".scope"
	g := heldScope(t, s)
	if g.Path != filepath.Join(Root, s.Unit) {
		t.Fatalf("the cache is not top level: %s", g.Path)
	}
	if mn, low := readFile(t, filepath.Join(g.Path, "memory.min")),
		readFile(t, filepath.Join(g.Path, "memory.low")); mn != "67108864" ||
		low != "134217728" {
		t.Errorf("memory.min %s, memory.low %s", mn, low)
	}

	dir, err := os.MkdirTemp("/var/tmp", "bugnet-cgroup-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "template")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 32<<20)); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	before := fileBytes(t, g)
	if err := g.Run(exec.Command("/usr/bin/cat", path)); err != nil {
		t.Fatal(err)
	}
	if got := fileBytes(t, g) - before; got < 30<<20 {
		t.Errorf("the read charged %d bytes of page cache to the cache, want 32 MiB", got)
	}

	s.Limits.MemoryLow = 192 << 20
	holder := procs(t, g)
	if _, err := s.Hold(); err != nil {
		t.Fatal(err)
	}
	if low := readFile(t, filepath.Join(g.Path, "memory.low")); low != "201326592" {
		t.Errorf("a second Hold left memory.low at %s", low)
	}
	if now := procs(t, g); len(now) != 1 || now[0] != holder[0] {
		t.Errorf("a second Hold changed the holder from %v to %v", holder, now)
	}
}

// fileBytes reads the page cache a group holds from memory.stat
func fileBytes(t *testing.T, g *Group) int64 {
	t.Helper()
	for _, line := range strings.Split(readFile(t, filepath.Join(g.Path, "memory.stat")), "\n") {
		if k, v, ok := strings.Cut(line, " "); ok && k == "file" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("memory.stat has no file line")
	return 0
}
