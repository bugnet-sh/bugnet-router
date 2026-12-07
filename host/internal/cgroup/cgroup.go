// Package cgroup makes and reads the cgroup v2 groups of the VMs, the helpers and the cache
// A VM and the template cache each run in a transient systemd scope outside the core's unit (R7)
package cgroup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Root is where the cgroup v2 hierarchy is mounted
const Root = "/sys/fs/cgroup"

// VMSlice holds every VM's scope, so no VM's cgroup sits under bugnet-host.service (R7)
const VMSlice = "bugnet-vms.slice"

// RootSlice is systemd's top slice, so a scope in it needs no protection on an ancestor
const RootSlice = "-.slice"

// CacheUnit is the top-level scope whose cgroup holds the pre-read templates and base images
const CacheUnit = "bugnet-host-cache.scope"

// The VM's cgroup values of spec 3.1, cpu.max at the size's vCPUs and cpu.weight in proportion
const (
	VMPidsMax     = 64
	CPUPeriod     = 100000
	WeightPerVCPU = 100
)

// The tools and folders the package reads, variables so tests can point them elsewhere
var (
	sysBlock   = "/sys/class/block"
	systemdRun = "/usr/bin/systemd-run"
	systemctl  = "/usr/bin/systemctl"
	// holder keeps a scope alive with no work of its own, as nobody with no groups
	holder = []string{"/usr/bin/setpriv", "--reuid=65534", "--regid=65534", "--clear-groups",
		"--no-new-privs", "--", "/usr/bin/sleep", "infinity"}
	// holderComm is the holder's name once systemd-run and setpriv have run it
	holderComm = "sleep"
	// killWait bounds Kill's wait, past a VMM's last close of its disk that flushes it to the pool
	killWait = 60 * time.Second
	// holdWait bounds how long Hold waits for systemd to start a scope
	holdWait = 10 * time.Second
)

// Limits is what a group may use, a zero value leaves the kernel's default in place
type Limits struct {
	MemoryMax            int64
	MemoryMin, MemoryLow int64
	CPUQuota, CPUPeriod  int64
	CPUWeight, PidsMax   int
	IOMax                []IOMax
	IOWeight             int
}

// IOMax is one io.max line, Dev a block device name such as sdb, a zero value unlimited
type IOMax struct {
	Dev                      string
	RBps, WBps, RIOps, WIOps int64
}

// MemEvents is the part of memory.events that says why a VM's VMM was killed
type MemEvents struct{ OOM, OOMKill int64 }

// Group is one cgroup directory
type Group struct{ Path string }

// LimitsFor is a VM's cgroup values for its size, overheadMiB from Admission.OverheadFor (R9)
func LimitsFor(s hostcfg.Size, overheadMiB int64, io hostcfg.IO) Limits {
	return Limits{
		MemoryMax: (int64(s.MemoryMiB) + overheadMiB) << 20,
		CPUQuota:  int64(s.VCPU) * CPUPeriod,
		CPUPeriod: CPUPeriod,
		CPUWeight: s.VCPU * WeightPerVCPU,
		PidsMax:   VMPidsMax,
		IOMax: []IOMax{{Dev: io.Device, RBps: io.ReadBps, WBps: io.WriteBps,
			RIOps: io.ReadIOPS, WIOps: io.WriteIOPS}},
		IOWeight: io.Weight,
	}
}

// ExitReason says why a VMM died from memory.events read before and after its end
func ExitReason(before, after MemEvents) string {
	switch {
	case after.OOM > before.OOM:
		return records.EndOOM
	case after.OOMKill > before.OOMKill:
		return records.EndHostOOM
	}
	return ""
}

var (
	devRE    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$`)
	devNumRE = regexp.MustCompile(`^[0-9]+:[0-9]+$`)
	nameRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	unitRE   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,200}\.scope$`)
	sliceRE  = regexp.MustCompile(`^(-|[a-z0-9]+(-[a-z0-9]+)*)\.slice$`)
)

func (l Limits) check() error {
	if l.MemoryMax < 0 || l.MemoryMin < 0 || l.MemoryLow < 0 || l.CPUQuota < 0 ||
		l.PidsMax < 0 {
		return fmt.Errorf("limits hold a negative value: %+v", l)
	}
	if l.CPUQuota > 0 && (l.CPUPeriod < 1000 || l.CPUPeriod > 1000000) {
		return fmt.Errorf("cpu period %d is not 1000 to 1000000 us", l.CPUPeriod)
	}
	if l.CPUQuota > 0 && l.CPUQuota*100%l.CPUPeriod != 0 {
		return fmt.Errorf("cpu quota %d is no whole percent of the period %d", l.CPUQuota,
			l.CPUPeriod)
	}
	for _, w := range []int{l.CPUWeight, l.IOWeight} {
		if w < 0 || w > 10000 {
			return fmt.Errorf("weight %d is not 1 to 10000", w)
		}
	}
	for _, m := range l.IOMax {
		if !devRE.MatchString(m.Dev) {
			return fmt.Errorf("io device %q is no block device name", m.Dev)
		}
		if m.RBps < 0 || m.WBps < 0 || m.RIOps < 0 || m.WIOps < 0 {
			return fmt.Errorf("io limits of %s hold a negative value", m.Dev)
		}
	}
	return nil
}

// devNumber reads a block device's major:minor from sysfs
func devNumber(name string) (string, error) {
	b, err := os.ReadFile(filepath.Join(sysBlock, name, "dev"))
	if err != nil {
		return "", fmt.Errorf("block device %s: %w", name, err)
	}
	n := strings.TrimSpace(string(b))
	if !devNumRE.MatchString(n) {
		return "", fmt.Errorf("block device %s has the number %q", name, n)
	}
	return n, nil
}

// devPath checks a block device exists and names its node for systemd
func devPath(name string) (string, error) {
	if _, err := devNumber(name); err != nil {
		return "", err
	}
	return "/dev/" + name, nil
}

// file is one control file and what Create writes to it
type file struct{ name, value string }

func limitWord(n int64) string {
	if n == 0 {
		return "max"
	}
	return strconv.FormatInt(n, 10)
}

// files lists the control files Create writes in order, memory.swap.max 0 always
func (l Limits) files() ([]file, error) {
	if err := l.check(); err != nil {
		return nil, err
	}
	out := []file{{"memory.swap.max", "0"}}
	add := func(name string, n int64) {
		if n > 0 {
			out = append(out, file{name, strconv.FormatInt(n, 10)})
		}
	}
	add("memory.max", l.MemoryMax)
	add("memory.min", l.MemoryMin)
	add("memory.low", l.MemoryLow)
	if l.CPUQuota > 0 {
		out = append(out, file{"cpu.max", fmt.Sprintf("%d %d", l.CPUQuota, l.CPUPeriod)})
	}
	add("cpu.weight", int64(l.CPUWeight))
	add("pids.max", int64(l.PidsMax))
	for _, m := range l.IOMax {
		n, err := devNumber(m.Dev)
		if err != nil {
			return nil, err
		}
		out = append(out, file{"io.max", fmt.Sprintf("%s rbps=%s wbps=%s riops=%s wiops=%s",
			n, limitWord(m.RBps), limitWord(m.WBps), limitWord(m.RIOps), limitWord(m.WIOps))})
	}
	if l.IOWeight > 0 {
		out = append(out, file{"io.weight", fmt.Sprintf("default %d", l.IOWeight)})
	}
	return out, nil
}

// properties are the same limits as systemd unit properties, MemorySwapMax 0 always
func (l Limits) properties() ([]string, error) {
	if err := l.check(); err != nil {
		return nil, err
	}
	out := []string{"MemorySwapMax=0"}
	add := func(name string, n int64) {
		if n > 0 {
			out = append(out, fmt.Sprintf("%s=%d", name, n))
		}
	}
	add("MemoryMax", l.MemoryMax)
	add("MemoryMin", l.MemoryMin)
	add("MemoryLow", l.MemoryLow)
	if l.CPUQuota > 0 {
		out = append(out, fmt.Sprintf("CPUQuota=%d%%", l.CPUQuota*100/l.CPUPeriod),
			fmt.Sprintf("CPUQuotaPeriodSec=%dus", l.CPUPeriod))
	}
	add("CPUWeight", int64(l.CPUWeight))
	add("TasksMax", int64(l.PidsMax))
	for _, m := range l.IOMax {
		dev, err := devPath(m.Dev)
		if err != nil {
			return nil, err
		}
		for _, p := range []struct {
			name string
			n    int64
		}{{"IOReadBandwidthMax", m.RBps}, {"IOWriteBandwidthMax", m.WBps},
			{"IOReadIOPSMax", m.RIOps}, {"IOWriteIOPSMax", m.WIOps}} {
			if p.n > 0 {
				out = append(out, fmt.Sprintf("%s=%s %d", p.name, dev, p.n))
			}
		}
	}
	add("IOWeight", int64(l.IOWeight))
	return out, nil
}

// controllers names the controllers a group with these limits needs from its parent
func (l Limits) controllers() []string {
	out := []string{"memory", "pids"}
	if l.CPUQuota > 0 || l.CPUWeight > 0 {
		out = append(out, "cpu")
	}
	if len(l.IOMax) > 0 || l.IOWeight > 0 {
		out = append(out, "io")
	}
	return out
}

// Create makes a group under a parent the caller may write to and writes its limits
func Create(parent, name string, l Limits) (*Group, error) {
	if !nameRE.MatchString(name) || name == "." || name == ".." {
		return nil, fmt.Errorf("cgroup name %q", name)
	}
	files, err := l.files()
	if err != nil {
		return nil, err
	}
	if err := enable(parent, l.controllers()); err != nil {
		return nil, err
	}
	g := &Group{Path: filepath.Join(parent, name)}
	if err := os.Mkdir(g.Path, 0o755); err != nil {
		return nil, err
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(g.Path, f.name), []byte(f.value), 0o644); err != nil {
			_ = syscall.Rmdir(g.Path)
			return nil, fmt.Errorf("%s %s: %w", g.Path, f.name, err)
		}
	}
	return g, nil
}

// enable turns on in parent's subtree_control the controllers it does not have yet
func enable(parent string, want []string) error {
	p := filepath.Join(parent, "cgroup.subtree_control")
	b, err := os.ReadFile(p)
	if err != nil {
		return err
	}
	on := strings.Fields(string(b))
	var add []string
	for _, c := range want {
		if !slices.Contains(on, c) {
			add = append(add, "+"+c)
		}
	}
	if len(add) == 0 {
		return nil
	}
	if err := os.WriteFile(p, []byte(strings.Join(add, " ")), 0o644); err != nil {
		return fmt.Errorf("%s %s: %w", p, strings.Join(add, " "), err)
	}
	return nil
}

// keyed reads a flat keyed file such as cgroup.events, a gone group as fs.ErrNotExist
func (g *Group) keyed(name string, keys ...string) (map[string]int64, error) {
	b, err := os.ReadFile(filepath.Join(g.Path, name))
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s/%s: %q", g.Path, name, line)
		}
		out[k] = n
	}
	for _, k := range keys {
		if _, ok := out[k]; !ok {
			return nil, fmt.Errorf("%s/%s has no %s line", g.Path, name, k)
		}
	}
	return out, nil
}

// gone says an error means the group is not there, ENODEV when it went between open and read
func gone(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENODEV)
}

// Populated says whether any process lives in the group or below, a gone group holds none
func (g *Group) Populated() (bool, error) {
	m, err := g.keyed("cgroup.events", "populated")
	if gone(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return m["populated"] != 0, nil
}

// Current reads memory.current in bytes
func (g *Group) Current() (int64, error) {
	b, err := os.ReadFile(filepath.Join(g.Path, "memory.current"))
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s/memory.current: %q", g.Path, b)
	}
	return n, nil
}

// Events reads the oom and oom_kill counts of memory.events, which count the whole subtree
func (g *Group) Events() (MemEvents, error) {
	m, err := g.keyed("memory.events", "oom", "oom_kill")
	if err != nil {
		return MemEvents{}, err
	}
	return MemEvents{OOM: m["oom"], OOMKill: m["oom_kill"]}, nil
}

// Kill writes 1 to cgroup.kill and waits up to killWait for the group to empty
func (g *Group) Kill() error {
	err := os.WriteFile(filepath.Join(g.Path, "cgroup.kill"), []byte("1"), 0o644)
	if gone(err) {
		return nil
	}
	if err != nil {
		return err
	}
	deadline := time.Now().Add(killWait)
	for {
		p, err := g.Populated()
		if err != nil || !p {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s still holds processes %v after cgroup.kill", g.Path, killWait)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// CPU reads the group's CPU time so far, usage_usec of cpu.stat
func (g *Group) CPU() (time.Duration, error) {
	m, err := g.keyed("cpu.stat", "usage_usec")
	if err != nil {
		return 0, err
	}
	return time.Duration(m["usage_usec"]) * time.Microsecond, nil
}

// KVMThreadPrefixes name the kernel threads KVM makes for a VM outside its VMM's cgroup
var KVMThreadPrefixes = []string{"kvm-pit/", "kvm-nx-lpage-recovery-"}

// procDir is where KVMThreads lists processes, a variable for the test
var procDir = "/proc"

// pfKthread is PF_KTHREAD of a task's flags, which no user process can set on itself
const pfKthread = 0x00200000

// KVMThreads lists KVM's kernel threads by name and PF_KTHREAD, a user process never counting
func KVMThreads() ([]int, error) {
	es, err := os.ReadDir(procDir)
	if err != nil {
		return nil, err
	}
	var out []int
	for _, e := range es {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		b, err := os.ReadFile(filepath.Join(procDir, e.Name(), "comm"))
		if err != nil {
			continue
		}
		name := strings.TrimSpace(string(b))
		if !slices.ContainsFunc(KVMThreadPrefixes, func(p string) bool {
			return strings.HasPrefix(name, p)
		}) || !kernelThread(filepath.Join(procDir, e.Name(), "stat")) {
			continue
		}
		out = append(out, pid)
	}
	slices.Sort(out)
	return out, nil
}

// kernelThread reads a task's stat and says whether its flags carry PF_KTHREAD
func kernelThread(stat string) bool {
	b, err := os.ReadFile(stat)
	if err != nil {
		return false
	}
	// the name in parentheses may hold spaces and parentheses, the fields follow the last one
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return false
	}
	// state, ppid, pgrp, session, tty_nr, tpgid, then flags
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 7 {
		return false
	}
	flags, err := strconv.ParseUint(f[6], 10, 64)
	return err == nil && flags&pfKthread != 0
}

// AddThreads moves each process, such as a VM's kvm-pit kernel thread, into the group
func (g *Group) AddThreads(tids []int) error {
	for _, tid := range tids {
		if tid <= 0 {
			return fmt.Errorf("thread id %d", tid)
		}
		if err := os.WriteFile(filepath.Join(g.Path, "cgroup.procs"),
			[]byte(strconv.Itoa(tid)), 0o644); err != nil {
			return fmt.Errorf("move %d into %s: %w", tid, g.Path, err)
		}
	}
	return nil
}

// Remove removes the group and the groups below it, deepest first, a gone group is no error
func (g *Group) Remove() error {
	return removeTree(g.Path)
}

func removeTree(dir string) error {
	entries, err := os.ReadDir(dir)
	if gone(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			if err := removeTree(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	if err := syscall.Rmdir(dir); err != nil && !gone(err) {
		return fmt.Errorf("remove %s: %w", dir, err)
	}
	return nil
}

// Scope is a transient systemd scope, its cgroup and the limits systemd keeps on it
type Scope struct {
	Unit, Slice string
	Limits      Limits
}

// VMScope is the scope of one VM in the VM slice, made with its waiter at slot build (R7)
func VMScope(name string, l Limits) Scope {
	return Scope{Unit: "bugnet-vm-" + name + ".scope", Slice: VMSlice, Limits: l}
}

// CacheScope is the cache's top-level scope, whose memory.min keeps the templates' pages (R5)
func CacheScope(a hostcfg.Admission) Scope {
	return Scope{Unit: CacheUnit, Slice: RootSlice, Limits: Limits{
		MemoryMin: a.TemplateBudgetMiB << 20,
		// memory.low counts from zero, so it adds the base images' share to the templates' (R13)
		MemoryLow: (a.TemplateBudgetMiB + a.OriginCacheMiB) << 20,
	}}
}

// slicePath turns a slice name into its cgroup path, a-b.slice is a.slice/a-b.slice
func slicePath(slice string) string {
	if slice == RootSlice {
		return ""
	}
	parts := strings.Split(strings.TrimSuffix(slice, ".slice"), "-")
	var dirs []string
	for i := range parts {
		dirs = append(dirs, strings.Join(parts[:i+1], "-")+".slice")
	}
	return path.Join(dirs...)
}

func (s Scope) check() error {
	if !unitRE.MatchString(s.Unit) {
		return fmt.Errorf("scope unit %q", s.Unit)
	}
	if !sliceRE.MatchString(s.Slice) {
		return fmt.Errorf("slice %q", s.Slice)
	}
	return nil
}

// Rel is the scope's cgroup path under Root, as /proc/<pid>/cgroup names it without the slash
func (s Scope) Rel() string {
	return path.Join(slicePath(s.Slice), s.Unit)
}

// Group is the scope's cgroup
func (s Scope) Group() *Group {
	return &Group{Path: filepath.Join(Root, s.Rel())}
}

// Command is the systemd-run argv that starts the scope with argv as its first process
func (s Scope) Command(argv []string) ([]string, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	if len(argv) == 0 || !filepath.IsAbs(argv[0]) {
		return nil, fmt.Errorf("scope %s needs a command named by an absolute path", s.Unit)
	}
	props, err := s.Limits.properties()
	if err != nil {
		return nil, err
	}
	out := []string{systemdRun, "--scope", "--quiet", "--collect", "--unit=" + s.Unit,
		"--slice=" + s.Slice, "--property=Delegate=yes"}
	for _, p := range props {
		out = append(out, "--property="+p)
	}
	return append(append(out, "--"), argv...), nil
}

// systemctlRun runs systemctl and returns its exit code with what it printed
func systemctlRun(args ...string) (int, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, systemctl, args...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode(), strings.TrimSpace(out.String()), nil
	}
	return 0, strings.TrimSpace(out.String()), err
}

// Stop stops the scope's unit and waits for it, a unit systemd no longer knows is no error
func (s Scope) Stop() error {
	if err := s.check(); err != nil {
		return err
	}
	code, out, err := systemctlRun("stop", "--quiet", s.Unit)
	if err != nil {
		return err
	}
	// 5 is systemctl's exit code for a unit that is not loaded
	if code != 0 && code != 5 {
		return fmt.Errorf("systemctl stop %s: exit %d: %s", s.Unit, code, out)
	}
	return nil
}

// Remove ends every process in the scope, stops its unit and removes what is left of its cgroup
func (s Scope) Remove() error {
	if err := s.check(); err != nil {
		return err
	}
	g := s.Group()
	if err := g.Kill(); err != nil {
		return err
	}
	if err := s.Stop(); err != nil {
		return err
	}
	return g.Remove()
}

// Hold starts the scope with an idle holder that keeps its cgroup, or sets its limits again
func (s Scope) Hold() (*Group, error) {
	g := s.Group()
	if p, err := g.Populated(); err != nil {
		return nil, err
	} else if p {
		return g, s.setProperties()
	}
	if err := s.Stop(); err != nil {
		return nil, err
	}
	argv, err := s.Command(holder)
	if err != nil {
		return nil, err
	}
	// systemd-run's errors go to a file with no name, which the holder keeps and nobody reads
	out, err := os.CreateTemp("", "bugnet-host-scope-")
	if err != nil {
		return nil, err
	}
	_ = os.Remove(out.Name())
	defer func() { _ = out.Close() }()
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	deadline := time.Now().Add(holdWait)
	for {
		select {
		case err := <-done:
			b := make([]byte, 2048)
			n, _ := out.ReadAt(b, 0)
			return nil, fmt.Errorf("scope %s ended at once: %v: %s", s.Unit, err,
				strings.TrimSpace(string(b[:n])))
		default:
		}
		if inScope(cmd.Process.Pid, s) && comm(cmd.Process.Pid) == holderComm {
			return g, nil
		}
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			return nil, fmt.Errorf("scope %s did not start in %v", s.Unit, holdWait)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// setProperties writes the scope's limits to its running unit, for this boot only
func (s Scope) setProperties() error {
	props, err := s.Limits.properties()
	if err != nil {
		return err
	}
	code, out, err := systemctlRun(append([]string{"set-property", "--runtime", s.Unit},
		props...)...)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("systemctl set-property %s: exit %d: %s", s.Unit, code, out)
	}
	return nil
}

// inScope says whether pid runs in the scope's cgroup itself
func inScope(pid int, s Scope) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cgroup")
	return err == nil && strings.TrimSpace(string(b)) == "0::/"+s.Rel()
}

// comm reads a process's name, empty once it is gone
func comm(pid int) string {
	b, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/comm")
	return strings.TrimSpace(string(b))
}

// InScope says whether pid runs in the scope's cgroup or a group below it
func InScope(pid int, s Scope) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cgroup")
	if err != nil {
		return false
	}
	cg := strings.TrimSpace(string(b))
	return cg == "0::/"+s.Rel() || strings.HasPrefix(cg, "0::/"+s.Rel()+"/")
}
