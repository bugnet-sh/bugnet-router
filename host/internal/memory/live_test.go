//go:build linux

package memory

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// testUID is a jail uid at the end of the range, so a live test never shares one with a VM
const testUID = 200999

// jailBase is where the core's jails live, a tmpfs whose mounts reach each jail's namespace
const jailBase = "/run/bugnet-host/jail"

// TestMain also runs this binary as way C's copier, as bugnet-host runs its memcopy kind
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == CopyKind {
		os.Exit(CopyMain(os.Args[2:]))
	}
	os.Exit(m.Run())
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

// dataRanges are where newTemplate writes bytes into its 64 MiB file, the rest holes
var dataRanges = [][2]int64{{0, 1 << 20}, {16 << 20, 18 << 20}, {40 << 20, 40<<20 + 4096}}

// newTemplate makes a sparse root-only template on the root disk, as a template build leaves it
func newTemplate(t *testing.T) (Template, []byte) {
	t.Helper()
	base, err := os.MkdirTemp("/var/tmp", "bugnet-memory-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	dir := filepath.Join(base, "2x2")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, MemFile), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Truncate(64 << 20); err != nil {
		t.Fatal(err)
	}
	var nonZero int64
	for _, r := range dataRanges {
		b := make([]byte, r[1]-r[0])
		if _, err := rand.Read(b); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(b, r[0]); err != nil {
			t.Fatal(err)
		}
		nonZero += r[1] - r[0]
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	state := make([]byte, 4096)
	if _, err := rand.Read(state); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, StateFile), state, 0o644); err != nil {
		t.Fatal(err)
	}
	return Template{ID: "test/2x2", Dir: dir, NonZeroBytes: nonZero}, state
}

// newJail makes a jail root owned by the test's jail uid in the jail tmpfs, removed after
func newJail(t *testing.T) (*os.File, string) {
	t.Helper()
	base := filepath.Join(jailBase, "t"+randName(t))
	if err := os.Mkdir(base, 0o711); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "root")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(dir, testUID, testUID); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := Release(f); err != nil {
			t.Errorf("release %s: %v", dir, err)
		}
		_ = f.Close()
		if err := os.RemoveAll(base); err != nil {
			t.Errorf("remove %s: %v", base, err)
		}
	})
	return f, dir
}

// vmGroup is a VM's scope with an idle holder, which way C's copy is charged to
func vmGroup(t *testing.T) *cgroup.Group {
	t.Helper()
	s := cgroup.VMScope("t"+randName(t), cgroup.Limits{MemoryMax: 512 << 20,
		CPUQuota: cgroup.CPUPeriod, CPUPeriod: cgroup.CPUPeriod, PidsMax: cgroup.VMPidsMax})
	g, err := s.Hold()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Remove(); err != nil {
			t.Errorf("remove %s: %v", s.Unit, err)
		}
	})
	return g
}

// asJailUID runs argv as the jail uid, as a VMM that broke out of its guest would, and says how
func asJailUID(argv ...string) error {
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: testUID,
		Gid: testUID}}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(strings.TrimSpace(string(out)))
	}
	return nil
}

// mountsUnder lists the mount points in this namespace at or under dir
func mountsUnder(t *testing.T, dir string) []string {
	t.Helper()
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && (f[4] == dir || strings.HasPrefix(f[4], dir+"/")) {
			out = append(out, f[4])
		}
	}
	return out
}

// statOf stats a path in the jail without following a last symlink
func statOf(t *testing.T, p string) unix.Stat_t {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(p, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// readOnlyMount fails unless p sits on a read-only mount with nosuid, nodev and noexec
func readOnlyMount(t *testing.T, p string) {
	t.Helper()
	var fs unix.Statfs_t
	if err := unix.Statfs(p, &fs); err != nil {
		t.Fatal(err)
	}
	want := int64(unix.ST_RDONLY | unix.ST_NOSUID | unix.ST_NODEV | unix.ST_NOEXEC)
	if fs.Flags&want != want {
		t.Errorf("%s mounted with flags %#x, want ro, nosuid, nodev and noexec", p, fs.Flags)
	}
}

// writesFail fails if the jail uid can write, extend, chmod or remove the file at p
func writesFail(t *testing.T, p string) {
	t.Helper()
	for _, argv := range [][]string{
		{"/usr/bin/dd", "if=/dev/zero", "of=" + p, "bs=4096", "count=1", "conv=notrunc"},
		{"/usr/bin/truncate", "-s", "1", p},
		{"/usr/bin/chmod", "0666", p},
		{"/usr/bin/rm", "-f", p},
		{"/usr/bin/mv", p, p + ".moved"},
	} {
		if err := asJailUID(argv...); err == nil {
			t.Errorf("the jail uid ran %v", argv)
		}
	}
}

func TestSharedMountIsReadOnly(t *testing.T) {
	live(t)
	tpl, state := newTemplate(t)
	jailDir, dir := newJail(t)
	p, err := Prepare(Shared, tpl, jailDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.MemPath != "/"+MemFile || p.StatePath != "/"+StateFile || p.ChargeMiB != 0 {
		t.Errorf("prepared %+v", p)
	}
	mem := filepath.Join(dir, MemFile)
	got, want := statOf(t, mem), statOf(t, filepath.Join(tpl.Dir, MemFile))
	if got.Dev != want.Dev || got.Ino != want.Ino {
		t.Errorf("the jail's mem is inode %d on %d, not the template's %d on %d", got.Ino,
			got.Dev, want.Ino, want.Dev)
	}
	if got.Uid != 0 || got.Gid != 0 || got.Mode&0o777 != 0o644 {
		t.Errorf("the jail's mem is %d:%d mode %o, want root's 0644", got.Uid, got.Gid,
			got.Mode&0o777)
	}
	readOnlyMount(t, mem)
	writesFail(t, mem)
	b, err := os.ReadFile(filepath.Join(dir, StateFile))
	if err != nil || !bytes.Equal(b, state) {
		t.Errorf("the jail's vmstate reads %d bytes, %v, not the template's", len(b), err)
	}
	readOnlyMount(t, filepath.Join(dir, StateFile))
	writesFail(t, filepath.Join(dir, StateFile))
	if err := asJailUID("/usr/bin/cat", mem); err != nil {
		t.Errorf("the jail uid cannot read the template, so its VMM cannot map it: %v", err)
	}
	if err := p.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

// memStat reads one key of a group's memory.stat
func memStat(t *testing.T, g *cgroup.Group, key string) int64 {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(g.Path, "memory.stat"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == key {
			n, err := strconv.ParseInt(f[1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatalf("memory.stat of %s has no %s", g.Path, key)
	return 0
}

func TestPrivateCopyIsSparse(t *testing.T) {
	live(t)
	tpl, state := newTemplate(t)
	jailDir, dir := newJail(t)
	g := vmGroup(t)
	before := memStat(t, g, "file")
	p, err := Prepare(Private, tpl, jailDir, g)
	if err != nil {
		t.Fatal(err)
	}
	if p.MemPath != "/"+MemFile || p.StatePath != "/"+StateFile {
		t.Errorf("prepared %+v", p)
	}
	if want := (tpl.NonZeroBytes + 1<<20 - 1) >> 20; p.ChargeMiB != want {
		t.Errorf("charge %d MiB, want the template's non-zero %d MiB", p.ChargeMiB, want)
	}
	mem := filepath.Join(dir, MemFile)
	got, src := statOf(t, mem), statOf(t, filepath.Join(tpl.Dir, MemFile))
	if got.Ino == src.Ino && got.Dev == src.Dev {
		t.Fatal("the jail's mem is the template itself, not a private copy")
	}
	if got.Dev != src.Dev {
		t.Errorf("the copy is on device %d, not the template's filesystem %d", got.Dev, src.Dev)
	}
	if got.Nlink != 0 || got.Uid != 0 || got.Mode&0o777 != 0o444 || got.Size != src.Size {
		t.Errorf("the copy has %d links, owner %d, mode %o, size %d", got.Nlink, got.Uid,
			got.Mode&0o777, got.Size)
	}
	if alloc := got.Blocks * 512; alloc < tpl.NonZeroBytes-1<<20 ||
		alloc > tpl.NonZeroBytes+1<<20 {
		t.Errorf("the copy holds %d bytes, not within 1 MiB of the template's non-zero %d",
			alloc, tpl.NonZeroBytes)
	}
	a, err := os.ReadFile(mem)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(tpl.Dir, MemFile))
	if err != nil || !bytes.Equal(a, b) {
		t.Errorf("the copy's bytes differ from the template's: %v", err)
	}
	if grew := memStat(t, g, "file") - before; grew < tpl.NonZeroBytes-64<<10 {
		t.Errorf("the VM's cgroup was charged %d bytes of page cache, want the copy's %d", grew,
			tpl.NonZeroBytes)
	}
	readOnlyMount(t, mem)
	writesFail(t, mem)
	if s, err := os.ReadFile(filepath.Join(dir, StateFile)); err != nil || !bytes.Equal(s, state) {
		t.Errorf("the jail's vmstate reads %d bytes, %v", len(s), err)
	}
	left, err := filepath.Glob(filepath.Join(tpl.Dir, CopyPrefix+"*"))
	if err != nil || len(left) != 0 {
		t.Errorf("the copy kept a name in the template folder: %q %v", left, err)
	}
	if err := p.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestCleanupRemoves(t *testing.T) {
	live(t)
	for _, w := range []Way{Shared, Private} {
		t.Run(string(w), func(t *testing.T) {
			tpl, _ := newTemplate(t)
			jailDir, dir := newJail(t)
			p, err := Prepare(w, tpl, jailDir, vmGroup(t))
			if err != nil {
				t.Fatal(err)
			}
			if m := mountsUnder(t, dir); len(m) != 2 {
				t.Errorf("mounts under the jail %q, want mem and vmstate", m)
			}
			if err := p.Cleanup(); err != nil {
				t.Fatal(err)
			}
			if m := mountsUnder(t, dir); len(m) != 0 {
				t.Errorf("Cleanup left mounts %q", m)
			}
			for _, name := range []string{MemFile, StateFile} {
				if _, err := os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("Cleanup left %s in the jail: %v", name, err)
				}
			}
			if err := p.Cleanup(); err != nil {
				t.Errorf("a second Cleanup: %v", err)
			}
			entries, err := os.ReadDir(tpl.Dir)
			if err != nil || len(entries) != 2 {
				t.Errorf("the template folder holds %d entries after Cleanup, %v", len(entries),
					err)
			}
		})
	}
}

func TestReleaseAfterACoreRestart(t *testing.T) {
	live(t)
	tpl, _ := newTemplate(t)
	jailDir, dir := newJail(t)
	p, err := Prepare(Private, tpl, jailDir, vmGroup(t))
	if err != nil {
		t.Fatal(err)
	}
	// A restarted core has no Cleanup, only a fresh handle on the jail
	again, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = again.Close() }()
	if err := Release(again); err != nil {
		t.Fatal(err)
	}
	if m := mountsUnder(t, dir); len(m) != 0 {
		t.Errorf("Release left mounts %q", m)
	}
	if err := p.Cleanup(); err != nil {
		t.Errorf("Cleanup after Release: %v", err)
	}
}

func TestPrepareRefusesAPlantedTarget(t *testing.T) {
	live(t)
	tpl, _ := newTemplate(t)
	for name, plant := range map[string][]string{
		"file":    {"/usr/bin/touch", MemFile},
		"symlink": {"/usr/bin/ln", "-s", "/etc/shadow", MemFile},
		"state":   {"/usr/bin/ln", "-s", "/etc/shadow", StateFile},
	} {
		t.Run(name, func(t *testing.T) {
			jailDir, dir := newJail(t)
			plant[len(plant)-1] = filepath.Join(dir, plant[len(plant)-1])
			if err := asJailUID(plant...); err != nil {
				t.Fatal(err)
			}
			if _, err := Prepare(Shared, tpl, jailDir, nil); err == nil {
				t.Fatal("Prepare used a target the jail uid made")
			}
			if m := mountsUnder(t, dir); len(m) != 0 {
				t.Errorf("a refused Prepare left mounts %q", m)
			}
		})
	}
}

func TestPrepareRefusesAnUnsafeTemplate(t *testing.T) {
	live(t)
	for name, edit := range map[string]func(dir string) error{
		"writable": func(dir string) error { return os.Chmod(filepath.Join(dir, MemFile), 0o666) },
		"unreadable": func(dir string) error {
			return os.Chmod(filepath.Join(dir, MemFile), 0o600)
		},
		"not root's": func(dir string) error {
			return os.Chown(filepath.Join(dir, StateFile), testUID, testUID)
		},
		"symlink": func(dir string) error {
			if err := os.Remove(filepath.Join(dir, MemFile)); err != nil {
				return err
			}
			return os.Symlink("/etc/hostname", filepath.Join(dir, MemFile))
		},
		"missing": func(dir string) error { return os.Remove(filepath.Join(dir, StateFile)) },
	} {
		t.Run(name, func(t *testing.T) {
			tpl, _ := newTemplate(t)
			if err := edit(tpl.Dir); err != nil {
				t.Fatal(err)
			}
			jailDir, dir := newJail(t)
			for _, w := range []Way{Shared, Private} {
				if _, err := Prepare(w, tpl, jailDir, vmGroup(t)); err == nil {
					t.Errorf("way %s used the template", w)
				}
				if m := mountsUnder(t, dir); len(m) != 0 {
					t.Errorf("way %s left mounts %q", w, m)
				}
				entries, _ := os.ReadDir(dir)
				if len(entries) != 0 {
					t.Errorf("way %s left %d files in the jail", w, len(entries))
				}
			}
		})
	}
}
