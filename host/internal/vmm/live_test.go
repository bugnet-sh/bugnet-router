//go:build linux

package vmm

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
)

// The test's jail and waiter uids sit at the end of their ranges, apart from any VM's
const (
	testJailUID   = 200999
	testWaiterUID = 202999
)

// labRootfs is the Alpine lab disk whose init answers ping and runs commands on vsock port 52
const labRootfs = "/opt/lab/img/alpine-nft.ext4"

// testSize is the smallest guest the lab image boots well in
var testSize = hostcfg.Size{Name: "t256", VCPU: 1, MemoryMiB: 256, DiskGiB: 1}

// TestMain also runs this binary as the waiter and the copier, as bugnet-host runs those kinds
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "waiter":
			os.Exit(waiter.Main(os.Args[2:]))
		case memory.CopyKind:
			os.Exit(memory.CopyMain(os.Args[2:]))
		}
	}
	os.Exit(m.Run())
}

func live(t *testing.T) string {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
	bin := os.Getenv("BUGNET_HOST_BIN")
	if bin == "" {
		t.Fatal("BUGNET_HOST_BIN names no folder with jailer, firecracker and vmlinux")
	}
	return bin
}

func randName(t *testing.T) string {
	t.Helper()
	b := make([]byte, 5)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func run(t *testing.T, argv ...string) string {
	t.Helper()
	out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %v: %s", argv, err, out)
	}
	return strings.TrimSpace(string(out))
}

// slot is one jailed Firecracker under its waiter, in a netns with tap0, as a pooled slot is
type slot struct {
	name   string
	netns  string
	spec   jail.Spec
	scope  cgroup.Scope
	dir    *os.File
	pid    int
	status string
	fifos  []*os.File
}

// newSlot starts a Firecracker at its API socket, everything it made removed after the test
func newSlot(t *testing.T, bin string) *slot {
	t.Helper()
	name := randName(t)
	s := &slot{name: name, netns: "bnt" + name[:6]}
	run(t, "/usr/sbin/ip", "netns", "add", s.netns)
	t.Cleanup(func() { _ = exec.Command("/usr/sbin/ip", "netns", "del", s.netns).Run() })
	uid := strconv.Itoa(testJailUID)
	run(t, "/usr/sbin/ip", "-n", s.netns, "tuntap", "add", "dev", TapName, "mode", "tap",
		"user", uid, "group", uid)
	run(t, "/usr/sbin/ip", "-n", s.netns, "addr", "add", HostAddr+"/30", "dev", TapName)
	run(t, "/usr/sbin/ip", "-n", s.netns, "link", "set", TapName, "up")

	base := filepath.Join("/run/bugnet-host/jail", "t"+name)
	if err := os.Mkdir(base, 0o711); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Errorf("remove %s: %v", base, err)
		}
	})
	adm := hostcfg.Admission{OverheadBaseMiB: 40, OverheadDivisor: 256}
	io := hostcfg.IO{Device: "sdb", ReadBps: 50_000_000, WriteBps: 50_000_000, ReadIOPS: 200,
		WriteIOPS: 200, Weight: 100}
	s.scope = cgroup.VMScope("t"+name, cgroup.LimitsFor(testSize,
		adm.OverheadFor(testSize.MemoryMiB), io))
	t.Cleanup(func() {
		if err := s.scope.Remove(); err != nil {
			t.Errorf("remove %s: %v", s.scope.Unit, err)
		}
	})
	s.spec = jail.Spec{ID: "t" + name, UID: testJailUID, GID: testJailUID, ChrootBase: base,
		NetNS: s.netns, ParentCgroup: waiter.VMMCgroup(s.scope),
		ExecFile: filepath.Join(bin, "firecracker")}
	if err := s.spec.Check(); err != nil {
		t.Fatal(err)
	}
	s.status = filepath.Join(t.TempDir(), "vm.exit")
	f, err := os.OpenFile(s.status, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	e, err := os.OpenFile(s.status+".err", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	argv := append([]string{filepath.Join(bin, "jailer")}, jail.JailerArgs(s.spec)...)
	if _, err := waiter.Spawn(exe, s.scope, argv, f, e, testWaiterUID); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.pid == 0 {
		if time.Now().After(deadline) {
			t.Fatal("firecracker did not open its API socket in 10s")
		}
		time.Sleep(20 * time.Millisecond)
		dir, err := os.Open(s.spec.Root())
		if err != nil {
			continue
		}
		pid, err := pidOf(dir, s.spec.PIDFile())
		_, serr := os.Stat(filepath.Join(s.spec.Root(), jail.APISocket))
		if err != nil || serr != nil {
			_ = dir.Close()
			continue
		}
		s.dir, s.pid = dir, pid
	}
	t.Cleanup(func() {
		if t.Failed() {
			s.diag(t)
		}
		s.kill(t)
		if err := memory.Release(s.dir); err != nil {
			t.Errorf("release the memory files of %s: %v", s.name, err)
		}
		for _, rel := range []string{"vmlinux", "rootfs"} {
			if err := unbind(s.dir, rel); err != nil {
				t.Errorf("unbind %s of %s: %v", rel, s.name, err)
			}
		}
		for _, f := range s.fifos {
			_ = f.Close()
		}
		_ = s.dir.Close()
	})
	return s
}

func pidOf(dir *os.File, rel string) (int, error) {
	f, err := jail.OpenBeneath(dir, rel, unix.O_RDONLY)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	b := make([]byte, 32)
	n, _ := f.Read(b)
	return strconv.Atoi(strings.TrimSpace(string(b[:n])))
}

// diag logs how the slot's Firecracker ended, if it did, and what its log pipes hold
func (s *slot) diag(t *testing.T) {
	t.Helper()
	var st waiter.Status
	var ok bool
	var err error
	for range 100 {
		if st, ok, err = waiter.Read(s.status); ok || unix.Kill(s.pid, 0) == nil {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	ev, _ := os.ReadFile(filepath.Join(s.scope.Group().Path, "memory.events"))
	t.Logf("%s: VMM %d alive %v, status %+v %v %v, memory.events %q", s.name, s.pid,
		unix.Kill(s.pid, 0) == nil, st, ok, err, ev)
	for _, f := range s.fifos {
		b := make([]byte, 64<<10)
		n, _ := f.Read(b)
		t.Logf("%s %s:\n%s", s.name, f.Name(), b[:max(n, 0)])
	}
}

// kill ends the slot's Firecracker and waits for its waiter to write how it ended
func (s *slot) kill(t *testing.T) {
	t.Helper()
	if err := unix.Kill(s.pid, unix.SIGKILL); err != nil && !errors.Is(err, unix.ESRCH) {
		t.Errorf("kill %d: %v", s.pid, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok, err := waiter.Read(s.status); err == nil && ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("the waiter of %s wrote no status in 10s", s.name)
}

// logs makes the VMM's log and metrics pipes and holds their read ends first, as S5 says
func (s *slot) logs(t *testing.T, c *Client) {
	t.Helper()
	for _, name := range []string{"fc.log", "fc.metrics"} {
		if err := unix.Mknodat(int(s.dir.Fd()), name, unix.S_IFIFO|0o600, 0); err != nil {
			t.Fatal(err)
		}
		if err := unix.Fchownat(int(s.dir.Fd()), name, testJailUID, testJailUID,
			unix.AT_SYMLINK_NOFOLLOW); err != nil {
			t.Fatal(err)
		}
		f, err := jail.OpenBeneath(s.dir, name, unix.O_RDONLY|unix.O_NONBLOCK)
		if err != nil {
			t.Fatal(err)
		}
		s.fifos = append(s.fifos, f)
	}
	if err := c.ConfigureLogs(context.Background(), "/fc.log", "/fc.metrics"); err != nil {
		t.Fatal(err)
	}
}

// bindInto binds a host file at rel in the jail, read-only unless rw
func bindInto(t *testing.T, dir *os.File, rel, src string, rw bool) {
	t.Helper()
	tgt, err := jail.OpenBeneath(dir, rel, unix.O_CREAT|unix.O_EXCL|unix.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tgt.Close() }()
	tree, err := unix.OpenTree(unix.AT_FDCWD, src, unix.OPEN_TREE_CLONE|unix.O_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(tree) }()
	attr := unix.MountAttr{Attr_set: unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV |
		unix.MOUNT_ATTR_NOEXEC, Propagation: unix.MS_PRIVATE}
	if !rw {
		attr.Attr_set |= unix.MOUNT_ATTR_RDONLY
	}
	if err := unix.MountSetattr(tree, "", unix.AT_EMPTY_PATH, &attr); err != nil {
		t.Fatal(err)
	}
	if err := unix.MoveMount(tree, "", int(tgt.Fd()), "",
		unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		t.Fatalf("bind %s at %s: %v", src, rel, err)
	}
}

// unbind detaches a bind of bindInto and removes its target
func unbind(dir *os.File, rel string) error {
	for range 4 {
		f, err := jail.OpenBeneath(dir, rel, unix.O_PATH)
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		if err != nil {
			return err
		}
		err = unix.Unmount("/proc/self/fd/"+strconv.Itoa(int(f.Fd())), unix.MNT_DETACH)
		_ = f.Close()
		if errors.Is(err, unix.EINVAL) {
			break
		}
		if err != nil {
			return err
		}
	}
	err := unix.Unlinkat(int(dir.Fd()), rel, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}

// guest runs one line through the lab agent on vsock port 52 and returns what it printed
func (s *slot) guest(line string, d time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	c, err := jail.Connect(ctx, s.dir, jail.VsockSocket, s.pid)
	if err != nil {
		return "", err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(d))
	if _, err := io.WriteString(c, "CONNECT 52\n"); err != nil {
		return "", err
	}
	r := bufio.NewReader(c)
	ok, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(ok, "OK ") {
		return "", fmt.Errorf("vsock connect said %q: %v", ok, err)
	}
	if _, err := io.WriteString(c, line+"\n"); err != nil {
		return "", err
	}
	out, err := io.ReadAll(r)
	return string(out), err
}

// ping waits up to d for the guest agent's pong
func (s *slot) ping(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		out, err := s.guest("ping", time.Second)
		if err == nil && out == "pong\n" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no pong from %s in %v: %q %v", s.name, d, out, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// netReaches fails unless the guest answers ICMP on its fixed address from its slot's netns
func (s *slot) netReaches(t *testing.T) {
	t.Helper()
	out, err := exec.Command("/usr/sbin/ip", "netns", "exec", s.netns, "/usr/bin/ping", "-c",
		"1", "-W", "3", GuestAddr).CombinedOutput()
	if err != nil {
		t.Errorf("the guest of %s did not answer on %s: %v: %s", s.name, GuestAddr, err, out)
	}
}

// labDisk copies the lab disk with /sbin/bugnet-init leading to its init, owned by the jail uid
func labDisk(t *testing.T, dir, name string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	run(t, "/usr/bin/cp", "--sparse=always", labRootfs, p)
	run(t, "/usr/sbin/debugfs", "-w", "-R", "symlink /sbin/bugnet-init /sbin/lab-init", p)
	if err := os.Chown(p, testJailUID, testJailUID); err != nil {
		t.Fatal(err)
	}
	return p
}

// digInto writes the non-zero pages of src to a new sparse file dst, root's and readable by all
func digInto(t *testing.T, src, dst string) int64 {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	st, err := in.Stat()
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	if err := out.Truncate(st.Size()); err != nil {
		t.Fatal(err)
	}
	buf, zero := make([]byte, 1<<20), make([]byte, 4096)
	for off := int64(0); off < st.Size(); off += int64(len(buf)) {
		n, err := in.ReadAt(buf, off)
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		for p := 0; p < n; p += 4096 {
			page := buf[p:min(p+4096, n)]
			if bytes.Equal(page, zero[:len(page)]) {
				continue
			}
			if _, err := out.WriteAt(page, off+int64(p)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := out.Sync(); err != nil {
		t.Fatal(err)
	}
	var ost unix.Stat_t
	if err := unix.Fstat(int(out.Fd()), &ost); err != nil {
		t.Fatal(err)
	}
	return ost.Blocks * 512
}

// memStat reads one key of a group's memory.stat
func memStat(t *testing.T, path, key string) int64 {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(path, "memory.stat"))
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
	t.Fatalf("%s/memory.stat has no %s", path, key)
	return 0
}

func TestDialChecksTheVMMPeer(t *testing.T) {
	bin := live(t)
	s := newSlot(t, bin)
	ctx := context.Background()
	if err := Dial(s.dir, s.pid+1).ConfigureLogs(ctx, "/a", "/b"); !errors.Is(err,
		jail.ErrPeerMismatch) {
		t.Errorf("a client of another pid: %v, want ErrPeerMismatch", err)
	}
	c := Dial(s.dir, s.pid)
	s.logs(t, c)
	// Firecracker refuses a second logger, which shows the first call reached it
	err := c.ConfigureLogs(ctx, "/fc.log", "/fc.metrics")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 400 {
		t.Errorf("a second logger: %v, want Firecracker's 400", err)
	}
}

func TestBootSnapshotAndRestoreBothWays(t *testing.T) {
	bin := live(t)
	ctx := context.Background()
	work, err := os.MkdirTemp("/var/tmp", "bugnet-vmm-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(work) })
	disk := labDisk(t, work, "rootfs.ext4")

	// A template build, cold boot to a snapshot after the guest CRNG is ready (R11)
	a := newSlot(t, bin)
	ca := Dial(a.dir, a.pid)
	a.logs(t, ca)
	bindInto(t, a.dir, "vmlinux", filepath.Join(bin, "vmlinux"), false)
	bindInto(t, a.dir, "rootfs", disk, true)
	if err := ca.Boot(ctx, BootSpec{KernelPath: "/vmlinux", RootPath: "/rootfs",
		VCPUs: testSize.VCPU, MemoryMiB: testSize.MemoryMiB}); err != nil {
		t.Fatal(err)
	}
	a.ping(t, 30*time.Second)
	a.netReaches(t)
	if out, err := a.guest("cat /proc/cmdline", 5*time.Second); err != nil ||
		!strings.Contains(out, BootArgs) {
		t.Errorf("the guest booted with %q, %v, not BootArgs", out, err)
	}
	// With no init_on_free the balloon is active, so a target is accepted at once (R6)
	if err := ca.SetBalloon(ctx, 32); err != nil {
		t.Errorf("balloon on a booted guest: %v", err)
	}
	if err := ca.SetBalloon(ctx, 0); err != nil {
		t.Errorf("deflate: %v", err)
	}
	if _, err := a.guest("head -c 1 /dev/random >/dev/null", 10*time.Second); err != nil {
		t.Fatalf("the guest CRNG: %v", err)
	}
	if err := ca.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	// In the jail's tmpfs the memory file is shmem charged to the VM, which then dies of OOM
	snap := filepath.Join(work, "snap")
	if err := os.Mkdir(snap, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{memory.StateFile, memory.MemFile} {
		p := filepath.Join(snap, name)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(p, testJailUID, testJailUID); err != nil {
			t.Fatal(err)
		}
		bindInto(t, a.dir, name, p, true)
	}
	if err := ca.Snapshot(ctx, "/"+memory.StateFile, "/"+memory.MemFile); err != nil {
		t.Fatal(err)
	}
	snapped := time.Now()
	tplDir := filepath.Join(work, "tpl", testSize.Name)
	if err := os.MkdirAll(tplDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(tplDir), 0o700); err != nil {
		t.Fatal(err)
	}
	nonZero := digInto(t, filepath.Join(snap, memory.MemFile), filepath.Join(tplDir,
		memory.MemFile))
	run(t, "/usr/bin/cp", filepath.Join(snap, memory.StateFile), filepath.Join(tplDir,
		memory.StateFile))
	if err := os.Chmod(filepath.Join(tplDir, memory.StateFile), 0o644); err != nil {
		t.Fatal(err)
	}
	tpl := memory.Template{ID: "test/" + testSize.Name, Dir: tplDir, NonZeroBytes: nonZero}
	t.Logf("template %d MiB guest, %d bytes non-zero", testSize.MemoryMiB, nonZero)
	a.kill(t)
	// Each restore gets the disk as the snapshot left it
	disks := map[memory.Way]string{}
	for _, w := range []memory.Way{memory.Shared, memory.Private} {
		disks[w] = filepath.Join(work, "rootfs-"+string(w)+".ext4")
		run(t, "/usr/bin/cp", "--sparse=always", "--preserve=ownership", disk, disks[w])
	}
	// The clock check below needs the template to be older than its bound
	time.Sleep(time.Until(snapped.Add(8 * time.Second)))

	for _, w := range []memory.Way{memory.Shared, memory.Private} {
		t.Run(string(w), func(t *testing.T) {
			s := newSlot(t, bin)
			c := Dial(s.dir, s.pid)
			s.logs(t, c)
			bindInto(t, s.dir, "rootfs", disks[w], true)
			vmm := &cgroup.Group{Path: s.scope.Group().Path + "/" + waiter.VMMLeaf}
			before := memStat(t, vmm.Path, "file")
			p, err := memory.Prepare(w, tpl, s.dir, vmm)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.LoadSnapshot(ctx, LoadSpec{StatePath: p.StatePath, MemPath: p.MemPath,
				ClockRealtime: true}); err != nil {
				t.Fatal(err)
			}
			r := RatesFor(hostcfg.Network{VMMbit: 100, VMPPS: 20_000})
			if err := c.SetNetLimits(ctx, IfaceID, r, r); err != nil {
				t.Fatal(err)
			}
			if err := c.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			s.ping(t, 5*time.Second)
			s.netReaches(t)
			out, err := s.guest("date +%s", 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			at, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
			if err != nil {
				t.Fatalf("guest date %q: %v", out, err)
			}
			if d := at - time.Now().Unix(); d < -3 || d > 3 {
				t.Errorf("the restored guest's clock is %d s off a template %v old (R6)", d,
					time.Since(snapped).Round(time.Second))
			}
			if err := c.Pause(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := s.guest("ping", 500*time.Millisecond); err == nil {
				t.Error("a paused guest answered")
			}
			if err := c.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			s.ping(t, 5*time.Second)
			if err := c.SetBalloon(ctx, 32); err != nil {
				t.Errorf("balloon on a restored guest: %v", err)
			}
			if w == memory.Private {
				if p.ChargeMiB < (nonZero>>20) || p.ChargeMiB > (nonZero>>20)+1 {
					t.Errorf("charge %d MiB for %d non-zero bytes", p.ChargeMiB, nonZero)
				}
				if grew := memStat(t, vmm.Path, "file") - before; grew < nonZero-1<<20 {
					t.Errorf("the VMM's cgroup holds %d bytes more page cache, want the "+
						"copy's %d", grew, nonZero)
				}
			}
			s.kill(t)
			if err := p.Cleanup(); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		})
	}
}
