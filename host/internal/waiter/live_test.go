//go:build linux

package waiter

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
)

// The test's own jail and waiter uids sit at the end of their ranges, apart from any VM's
const (
	testJailUID   = 200999
	testWaiterUID = 202999
)

// TestMain also runs this binary as the waiter and as the stand-ins the live tests need
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		args := os.Args[2:]
		switch os.Args[1] {
		case "waiter":
			os.Exit(Main(args))
		case "stand-in-jailer":
			os.Exit(standInJailer(args))
		case "stand-in-vmm":
			os.Exit(standInVMM(args))
		case "spawner":
			os.Exit(spawner(args))
		case "stand-in-core":
			os.Exit(standInCore(args))
		}
	}
	os.Exit(m.Run())
}

// standInJailer forks twice and starts the VMM in a new PID namespace, as the real jailer does
func standInJailer(args []string) int {
	dir, mode, forks := args[0], args[1], 2
	if len(args) > 2 {
		forks, _ = strconv.Atoi(args[2])
	}
	exe, err := os.Executable()
	if err != nil {
		return 1
	}
	cmd := exec.Command(exe, "stand-in-vmm", dir, mode)
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID, Setsid: true}
	if forks > 0 {
		cmd = exec.Command(exe, "stand-in-jailer", dir, mode, strconv.Itoa(forks-1))
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if forks > 0 {
		return 0
	}
	if writeAtomic(filepath.Join(dir, "vmm.pid"), strconv.Itoa(cmd.Process.Pid)) != nil {
		return 1
	}
	return 0
}

// hogged keeps what the hog stand-in touched, so none of it is freed
var hogged [][]byte

// standInVMM waits for an exit code in <dir>/exit, or under hog fills memory until it is killed
func standInVMM(args []string) int {
	dir, mode := args[0], args[1]
	if mode == "hog" {
		for {
			b := make([]byte, 8<<20)
			for i := 0; i < len(b); i += 4096 {
				b[i] = 1
			}
			hogged = append(hogged, b)
		}
	}
	for {
		if b, err := os.ReadFile(filepath.Join(dir, "exit")); err == nil {
			code, _ := strconv.Atoi(strings.TrimSpace(string(b)))
			return code
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// spawner spawns a waiter as the core would, prints its pid and exits
func spawner(args []string) int {
	var c spawnConf
	if err := json.Unmarshal([]byte(args[0]), &c); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	pid, err := c.spawn()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println(pid)
	return 0
}

// spawnConf is one waiter's spawn, passed whole to a process that spawns it
type spawnConf struct {
	Exe    string
	Scope  cgroup.Scope
	Jailer []string
	Status string
	UID    int
}

func (c spawnConf) spawn() (int, error) {
	f, err := os.OpenFile(c.Status, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	e, err := os.OpenFile(c.Status+".err", os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return 0, err
	}
	defer func() { _ = e.Close() }()
	return Spawn(c.Exe, c.Scope, c.Jailer, f, e, c.UID)
}

func writeAtomic(path, body string) error {
	if err := os.WriteFile(path+".tmp", []byte(body), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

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

func exe(t *testing.T) string {
	t.Helper()
	p, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// standIn is one waiter over the stand-in jailer, with the files the test reads
type standIn struct {
	conf   spawnConf
	dir    string
	waiter int
	vmm    int
}

// newStandIn prepares a waiter's scope, status file and stand-in jailer, removed after the test
func newStandIn(t *testing.T, mode string, memMiB int64) *standIn {
	t.Helper()
	dir := t.TempDir()
	status := filepath.Join(dir, "vm.exit")
	f, err := os.OpenFile(status, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	scope := cgroup.VMScope("t"+randName(t), cgroup.Limits{MemoryMax: memMiB << 20,
		CPUQuota: 100000, CPUPeriod: 100000, PidsMax: 64})
	t.Cleanup(func() {
		if err := scope.Remove(); err != nil {
			t.Errorf("remove %s: %v", scope.Unit, err)
		}
	})
	return &standIn{dir: dir, conf: spawnConf{Exe: exe(t), Scope: scope,
		Jailer: []string{exe(t), "stand-in-jailer", dir, mode}, Status: status,
		UID: testWaiterUID}}
}

// started reads the VMM stand-in's pid once its jailer wrote it
func (s *standIn) started(t *testing.T) {
	t.Helper()
	b := waitFile(t, filepath.Join(s.dir, "vmm.pid"), 10*time.Second)
	pid, err := strconv.Atoi(string(b))
	if err != nil {
		t.Fatal(err)
	}
	s.vmm = pid
}

func waitFile(t *testing.T, path string, d time.Duration) []byte {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		b, err := os.ReadFile(path)
		if err == nil {
			return b
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear in %v: %v", path, d, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitStatus reads the status file until the waiter has written it
func waitStatus(t *testing.T, path string) Status {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, ok, err := Read(path)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatal("the waiter wrote no status in 10s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func alive(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

func procStatus(t *testing.T, pid int, key string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok && k == key {
			return strings.Join(strings.Fields(v), " ")
		}
	}
	t.Fatalf("pid %d has no %s line", pid, key)
	return ""
}

func procFile(t *testing.T, pid int, name string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// noFDTo fails if pid holds a descriptor to path
func noFDTo(t *testing.T, pid int, path string) {
	t.Helper()
	fds, err := os.ReadDir("/proc/" + strconv.Itoa(pid) + "/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, fd := range fds {
		target, _ := os.Readlink("/proc/" + strconv.Itoa(pid) + "/fd/" + fd.Name())
		if target == path || strings.HasPrefix(target, "pipe:") {
			t.Errorf("pid %d holds fd %s to %s", pid, fd.Name(), target)
		}
	}
}

func TestWaiterOutlivesItsParent(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	conf, err := json.Marshal(s.conf)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe(t), "spawner", string(conf))
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("spawner: %v", err)
	}
	if s.waiter, err = strconv.Atoi(strings.TrimSpace(string(out))); err != nil {
		t.Fatal(err)
	}
	s.started(t)
	if alive(cmd.Process.Pid) {
		t.Fatalf("the spawner %d still runs", cmd.Process.Pid)
	}
	if !alive(s.waiter) || !alive(s.vmm) {
		t.Fatalf("waiter %d alive %v, VMM %d alive %v", s.waiter, alive(s.waiter), s.vmm,
			alive(s.vmm))
	}
	if ppid := procStatus(t, s.waiter, "PPid"); ppid == strconv.Itoa(cmd.Process.Pid) {
		t.Errorf("the waiter's parent is still the spawner")
	}
	rel := s.conf.Scope.Rel()
	if got := procFile(t, s.waiter, "cgroup"); got != "0::/"+rel+"/waiter" {
		t.Errorf("waiter cgroup %s", got)
	}
	if got := procFile(t, s.vmm, "cgroup"); got != "0::/"+rel+"/vmm" {
		t.Errorf("VMM cgroup %s", got)
	}
	noFDTo(t, s.vmm, s.conf.Status)
	if _, ok, err := Read(s.conf.Status); ok || err != nil {
		t.Fatalf("the status reads %v, %v while the VMM runs", ok, err)
	}
	if err := writeAtomic(filepath.Join(s.dir, "exit"), "3"); err != nil {
		t.Fatal(err)
	}
	st := waitStatus(t, s.conf.Status)
	if st.PID != s.vmm || st.Code != 3 || st.Signaled || st.Signal != 0 {
		t.Errorf("status %+v, want the VMM %d with code 3", st, s.vmm)
	}
	if time.Since(st.At) > time.Minute || time.Since(st.At) < 0 {
		t.Errorf("status time %v", st.At)
	}
	time.Sleep(200 * time.Millisecond)
	if !alive(s.waiter) {
		t.Error("the waiter left its scope, so memory.events can no longer be read")
	}
	if _, err := s.conf.Scope.Group().Events(); err != nil {
		t.Errorf("memory.events after the end: %v", err)
	}
}

// spawnHere spawns the waiter from the test process itself
func (s *standIn) spawnHere(t *testing.T) {
	t.Helper()
	pid, err := s.conf.spawn()
	if err != nil {
		t.Fatal(err)
	}
	s.waiter = pid
	s.started(t)
}

func TestWaiterRecordsSignal(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	s.spawnHere(t)
	if err := syscall.Kill(s.vmm, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	st := waitStatus(t, s.conf.Status)
	if st.PID != s.vmm || !st.Signaled || st.Signal != 9 || st.Code != 0 {
		t.Errorf("status %+v, want the VMM %d with signal 9", st, s.vmm)
	}
}

func TestWaiterDropsRoot(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	s.spawnHere(t)
	uid := strconv.Itoa(testWaiterUID)
	for key, want := range map[string]string{
		"Uid":        strings.Repeat(uid+" ", 3) + uid,
		"Gid":        strings.Repeat(uid+" ", 3) + uid,
		"Groups":     "",
		"CapInh":     "0000000000000000",
		"CapPrm":     "0000000000000000",
		"CapEff":     "0000000000000000",
		"CapAmb":     "0000000000000000",
		"NoNewPrivs": "1",
	} {
		if got := procStatus(t, s.waiter, key); got != want {
			t.Errorf("waiter %s %q, want %q", key, got, want)
		}
	}
	if adj := procFile(t, s.waiter, "oom_score_adj"); adj != "-1000" {
		t.Errorf("waiter oom_score_adj %s", adj)
	}
	if adj := procFile(t, s.vmm, "oom_score_adj"); adj != "500" {
		t.Errorf("VMM oom_score_adj %s, want the VMM's 500", adj)
	}
	noFDTo(t, s.vmm, s.conf.Status)
}

func TestWaiterOutlivesVMMOOM(t *testing.T) {
	live(t)
	s := newStandIn(t, "hog", 96)
	s.spawnHere(t)
	st := waitStatus(t, s.conf.Status)
	if st.PID != s.vmm || !st.Signaled || st.Signal != 9 {
		t.Errorf("status %+v, want the VMM %d killed by signal 9", st, s.vmm)
	}
	if !alive(s.waiter) {
		t.Fatal("the OOM killer took the waiter")
	}
	ev, err := s.conf.Scope.Group().Events()
	if err != nil {
		t.Fatal(err)
	}
	if r := cgroup.ExitReason(cgroup.MemEvents{}, ev); r != "oom" {
		t.Errorf("events %+v read as %q, want oom", ev, r)
	}
}

// coreConf is what the stand-in core of TestWaiterScopeSurvivesCoreRestart spawns
type coreConf struct {
	Spawn spawnConf
	Jail  jail.Spec
	State string
}

// coreState is what the stand-in core saw, written once per start
type coreState struct {
	CorePID   int
	Cgroup    string
	WaiterPID int
	VMMPID    int
	Err       string
}

// standInCore spawns a waiter over the real jailer on its first start, then waits for SIGTERM
func standInCore(args []string) int {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	var c coreConf
	b, err := os.ReadFile(args[0])
	if err == nil {
		err = json.Unmarshal(b, &c)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	cg, _ := os.ReadFile("/proc/self/cgroup")
	st := coreState{CorePID: os.Getpid(), Cgroup: strings.TrimSpace(string(cg))}
	first := filepath.Join(c.State, "first.json")
	name := "second.json"
	if _, err := os.Stat(first); err != nil {
		name = "first.json"
		if err := st.start(c); err != nil {
			st.Err = err.Error()
		}
	}
	out, _ := json.Marshal(st)
	if err := writeAtomic(filepath.Join(c.State, name), string(out)); err != nil {
		return 1
	}
	<-sig
	return 0
}

// start spawns the waiter and reads Firecracker's pid through the jail handle
func (st *coreState) start(c coreConf) error {
	pid, err := c.Spawn.spawn()
	if err != nil {
		return err
	}
	st.WaiterPID = pid
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if pid, err := firecrackerPID(c.Jail); err == nil {
			if _, err := os.Stat(filepath.Join(c.Jail.Root(), jail.APISocket)); err == nil {
				st.VMMPID = pid
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("firecracker did not open %s in 10s", jail.APISocket)
}

func firecrackerPID(s jail.Spec) (int, error) {
	root, err := os.Open(s.Root())
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	f, err := jail.OpenBeneath(root, s.PIDFile(), unix.O_RDONLY)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	b := make([]byte, 32)
	n, _ := f.Read(b)
	return strconv.Atoi(strings.TrimSpace(string(b[:n])))
}

func startTime(t *testing.T, pid int) string {
	t.Helper()
	f := strings.Fields(procFile(t, pid, "stat"))
	return f[21]
}

func run(t *testing.T, argv ...string) string {
	t.Helper()
	out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %v: %s", argv, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestWaiterScopeSurvivesCoreRestart(t *testing.T) {
	live(t)
	bin := os.Getenv("BUGNET_HOST_BIN")
	if bin == "" {
		t.Fatal("BUGNET_HOST_BIN names no folder with jailer and firecracker")
	}
	name := randName(t)
	dir := t.TempDir()
	netns := "bnt" + name[:6]
	run(t, "/usr/sbin/ip", "netns", "add", netns)
	t.Cleanup(func() { _ = exec.Command("/usr/sbin/ip", "netns", "del", netns).Run() })
	base := filepath.Join("/run/bugnet-host/jail", "t"+name)
	if err := os.Mkdir(base, 0o711); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })

	size := hostcfg.Size{Name: "canary", VCPU: 1, MemoryMiB: 512, DiskGiB: 4}
	adm := hostcfg.Admission{OverheadBaseMiB: 40, OverheadDivisor: 256}
	io := hostcfg.IO{Device: "sdb", ReadBps: 50_000_000, WriteBps: 50_000_000, ReadIOPS: 200,
		WriteIOPS: 200, Weight: 100}
	scope := cgroup.VMScope("t"+name, cgroup.LimitsFor(size, adm.OverheadFor(size.MemoryMiB), io))
	t.Cleanup(func() {
		if err := scope.Remove(); err != nil {
			t.Errorf("remove %s: %v", scope.Unit, err)
		}
	})
	spec := jail.Spec{ID: "t" + name, UID: testJailUID, GID: testJailUID, ChrootBase: base,
		NetNS: netns, ParentCgroup: VMMCgroup(scope),
		ExecFile: filepath.Join(bin, "firecracker")}
	if err := spec.Check(); err != nil {
		t.Fatal(err)
	}
	status := filepath.Join(dir, "vm.exit")
	f, err := os.OpenFile(status, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	conf := coreConf{Jail: spec, State: dir, Spawn: spawnConf{Exe: exe(t), Scope: scope,
		Jailer: append([]string{filepath.Join(bin, "jailer")}, jail.JailerArgs(spec)...),
		Status: status, UID: testWaiterUID}}
	b, err := json.Marshal(conf)
	if err != nil {
		t.Fatal(err)
	}
	confPath := filepath.Join(dir, "core.json")
	if err := os.WriteFile(confPath, b, 0o600); err != nil {
		t.Fatal(err)
	}

	unit := "bugnet-host-testcore-" + name + ".service"
	unitPath := filepath.Join("/run/systemd/system", unit)
	body := fmt.Sprintf("[Unit]\nDescription=bugnet-host live test core\n\n[Service]\n"+
		"Type=simple\nExecStart=%s stand-in-core %s\nDelegate=yes\nKillMode=process\n",
		exe(t), confPath)
	if err := os.WriteFile(unitPath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = exec.Command("/usr/bin/systemctl", "stop", unit).Run()
		_ = os.Remove(unitPath)
		_ = exec.Command("/usr/bin/systemctl", "daemon-reload").Run()
		_ = exec.Command("/usr/bin/systemctl", "reset-failed", unit).Run()
	})
	run(t, "/usr/bin/systemctl", "daemon-reload")
	run(t, "/usr/bin/systemctl", "start", unit)

	var first, second coreState
	if err := json.Unmarshal(waitFile(t, filepath.Join(dir, "first.json"), 30*time.Second),
		&first); err != nil {
		t.Fatal(err)
	}
	if first.Err != "" {
		t.Fatalf("the core's first start: %s", first.Err)
	}
	unitCgroup := "0::/system.slice/" + unit
	if first.Cgroup != unitCgroup {
		t.Fatalf("the core runs in %s, not %s", first.Cgroup, unitCgroup)
	}
	vmmCgroup := procFile(t, first.VMMPID, "cgroup")
	if vmmCgroup != "0::/"+scope.Rel()+"/"+VMMLeaf {
		t.Fatalf("firecracker runs in %s", vmmCgroup)
	}
	memMax := procFileAt(t, scope.Group().Path, "memory.max")
	if want := strconv.FormatInt((512+42)<<20, 10); memMax != want {
		t.Fatalf("memory.max %s, want %s", memMax, want)
	}
	started := startTime(t, first.VMMPID)
	if procStatus(t, first.VMMPID, "Uid") != strings.Repeat(strconv.Itoa(testJailUID)+" ", 3)+
		strconv.Itoa(testJailUID) {
		t.Errorf("firecracker uid %s", procStatus(t, first.VMMPID, "Uid"))
	}

	run(t, "/usr/bin/systemctl", "restart", unit)
	if err := json.Unmarshal(waitFile(t, filepath.Join(dir, "second.json"), 15*time.Second),
		&second); err != nil {
		t.Fatal(err)
	}
	if state := run(t, "/usr/bin/systemctl", "show", "-P", "ActiveState", unit); state != "active" {
		t.Errorf("the core unit is %s after its restart", state)
	}
	if second.CorePID == first.CorePID || second.Cgroup != unitCgroup {
		t.Errorf("the restarted core is %d in %s, first %d", second.CorePID, second.Cgroup,
			first.CorePID)
	}
	if !alive(first.VMMPID) || startTime(t, first.VMMPID) != started {
		t.Fatal("firecracker did not survive the core's restart")
	}
	if !alive(first.WaiterPID) {
		t.Fatal("the waiter did not survive the core's restart")
	}
	if got := procFileAt(t, scope.Group().Path, "memory.max"); got != memMax {
		t.Errorf("memory.max %s after the restart, was %s", got, memMax)
	}
	if got := procFile(t, first.VMMPID, "cgroup"); got != vmmCgroup {
		t.Errorf("firecracker moved to %s", got)
	}

	if err := syscall.Kill(first.VMMPID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	st := waitStatus(t, status)
	if st.PID != first.VMMPID || !st.Signaled || st.Signal != 9 {
		t.Errorf("status %+v, want firecracker %d killed by signal 9", st, first.VMMPID)
	}
}

func procFileAt(t *testing.T, dir, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func TestWaiterSpawnLeavesAnotherScope(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	g, err := s.conf.Scope.Hold()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(s.conf.Status, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	e, err := os.CreateTemp(s.dir, "err-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	if _, err := Spawn(s.conf.Exe, s.conf.Scope, s.conf.Jailer, f, e, s.conf.UID); err == nil {
		t.Fatal("a waiter spawned into a scope that already runs")
	}
	if p, err := g.Populated(); err != nil || !p {
		t.Errorf("the failed spawn ended the scope that ran before it: %v, %v", p, err)
	}
}

func TestWaiterRecordsAFailedJailer(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	s.conf.Jailer = []string{"/usr/bin/false"}
	pid, err := s.conf.spawn()
	if err != nil {
		t.Fatal(err)
	}
	st := waitStatus(t, s.conf.Status)
	if st.Signaled || st.Code != 1 || st.PID == pid {
		t.Errorf("status %+v, want the jailer's exit 1", st)
	}
	if !alive(pid) {
		t.Error("the waiter left its scope after a failed jailer")
	}
}

func TestWaiterKeepsWhatItsJailerSaysAfterOK(t *testing.T) {
	live(t)
	s := newStandIn(t, "wait", 256)
	s.conf.Jailer = []string{"/bin/sh", "-c", "sleep 0.2; echo jailer says no >&2; exit 3"}
	if _, err := s.conf.spawn(); err != nil {
		t.Fatal(err)
	}
	st := waitStatus(t, s.conf.Status)
	if st.Signaled || st.Code != 3 {
		t.Errorf("status %+v, want the jailer's exit 3", st)
	}
	b, err := os.ReadFile(s.conf.Status + ".err")
	if err != nil || !strings.Contains(string(b), "jailer says no") {
		t.Errorf("the core's error file holds %q, %v, want the jailer's words (R28)", b, err)
	}
}
