//go:build linux

package disk

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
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
)

// testRoot is where host-test.sh runs live tests, every scratch file of this package goes below
const testRoot = "/var/tmp/bugnet-host-test"

// TestMain also runs this binary as the pre-read helper the live tests start in a cache cgroup
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == PreReadKind {
		os.Exit(PreReadMain(os.Args[2:]))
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

func randHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// cache holds a cache scope of the test's own, as cgroup.CacheScope makes the core's (R13)
func cache(t *testing.T) *cgroup.Group {
	t.Helper()
	s := cgroup.CacheScope(hostcfg.Admission{TemplateBudgetMiB: 64, OriginCacheMiB: 256})
	s.Unit = "bugnet-host-cache-t" + randHex(t, 5) + ".scope"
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

// scratch is a pool of dataMiB over loop devices under testRoot, removed after the test
func scratch(t *testing.T, dataMiB int64) (*Scratch, *cgroup.Group) {
	t.Helper()
	if err := os.MkdirAll(testRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(testRoot, "disk-")
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewScratch(dir, "bugnet-thin-t"+randHex(t, 4), 64<<20, dataMiB<<20)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("scratch close: %v", err)
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the scratch folder %s is left: %v", dir, err)
		}
	})
	g := cache(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s.PreRead = CachePreRead(g, exe)
	return s, g
}

// base writes a random base file of n bytes in the scratch folder and returns it with its sum
func base(t *testing.T, s *Scratch, n int) (string, string) {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.Dir(), "base-"+randHex(t, 3)+".ext4")
	if err := os.WriteFile(path, b, 0o444); err != nil {
		t.Fatal(err)
	}
	return path, sum(t, path)
}

func sum(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// dropCache writes back and drops a file's or a device's page cache, so reads go to the disk
func dropCache(t *testing.T, f *os.File) {
	t.Helper()
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		t.Fatal(err)
	}
}

func readAt(t *testing.T, f *os.File, off int64, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatalf("read %s at %d: %v", f.Name(), off, err)
	}
	return b
}

func writeAt(t *testing.T, f *os.File, off int64, b []byte) {
	t.Helper()
	if _, err := f.WriteAt(b, off); err != nil {
		t.Fatalf("write %s at %d: %v", f.Name(), off, err)
	}
}

func openDev(t *testing.T, dev string, flag int) *os.File {
	t.Helper()
	f, err := os.OpenFile(dev, flag, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func zero(b []byte) bool {
	return bytes.Count(b, []byte{0}) == len(b)
}

func TestThinFromOriginReadsBase(t *testing.T) {
	live(t)
	s, _ := scratch(t, 1024)
	file, before := base(t, s, 32<<20)
	origin, err := s.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	if ro, err := os.ReadFile("/sys/block/" + filepath.Base(origin) + "/ro"); err != nil ||
		strings.TrimSpace(string(ro)) != "1" {
		t.Fatalf("the origin %s is not read-only: %q %v", origin, ro, err)
	}
	// root may open a read-only block device for writing, the kernel refuses the write itself
	if f, err := os.OpenFile(origin, os.O_WRONLY, 0); err == nil {
		_, werr := f.WriteAt([]byte{1}, 0)
		_ = f.Close()
		if !errors.Is(werr, unix.EPERM) {
			t.Fatalf("a write to the origin %s answered %v, want EPERM", origin, werr)
		}
	}

	id, dev, err := s.NewFromOrigin(10, origin)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.ops.sectors(dev); err != nil || n != 10<<21 {
		t.Fatalf("the volume holds %d sectors %v, want 10 GiB", n, err)
	}
	src, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()
	thin := openDev(t, dev, os.O_RDWR)
	if !bytes.Equal(readAt(t, thin, 0, 64<<10), readAt(t, src, 0, 64<<10)) {
		t.Fatal("the volume's first block is not the base's")
	}
	if !bytes.Equal(readAt(t, thin, 31<<20, 1<<20), readAt(t, src, 31<<20, 1<<20)) {
		t.Fatal("the volume's last base block is not the base's")
	}
	if !zero(readAt(t, thin, 5<<30, 1<<20)) {
		t.Fatal("past the base's end the volume does not read zero")
	}

	writes := map[int64][]byte{0: nil, 16<<20 + 4096: nil, 9 << 30: nil}
	for off := range writes {
		b := make([]byte, 1<<20)
		if _, err := rand.Read(b); err != nil {
			t.Fatal(err)
		}
		writes[off] = b
		writeAt(t, thin, off, b)
	}
	dropCache(t, thin)
	for off, b := range writes {
		if !bytes.Equal(readAt(t, thin, off, len(b)), b) {
			t.Errorf("the write at %d did not read back", off)
		}
	}
	if !bytes.Equal(readAt(t, thin, 1<<20, 64<<10), readAt(t, src, 1<<20, 64<<10)) {
		t.Error("a block the volume never wrote stopped reading the base")
	}
	if after := sum(t, file); after != before {
		t.Fatalf("writes to the volume reached the base: sha256 %s, was %s", after, before)
	}

	_ = thin.Close()
	if err := s.Delete(id); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.ops.exists(s.devName(id)); ok || err != nil {
		t.Fatalf("the deleted volume's device is still there: %v", err)
	}
	if len(s.Volumes()) != 0 {
		t.Fatalf("volumes after the delete %+v", s.Volumes())
	}
}

func TestSnapshotIsZeroed(t *testing.T) {
	live(t)
	// 2,048 blocks of 64 KiB, so the snapshot below has to take blocks the deleted volume wrote
	s, _ := scratch(t, 128)
	file, _ := base(t, s, 1<<20)
	origin, err := s.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	table, err := s.ops.table(s.st.Name)
	if err != nil || strings.Contains(table, "skip_block_zeroing") {
		t.Fatalf("the pool does not zero new blocks: %q %v", table, err)
	}

	old, dev, err := s.NewFromOrigin(1, origin)
	if err != nil {
		t.Fatal(err)
	}
	mark := bytes.Repeat([]byte{0xab}, 1<<20)
	w := openDev(t, dev, os.O_RDWR)
	// 96 MiB of whole blocks past the base's end, 1,536 of the 2,048
	for off := int64(1 << 20); off < 97<<20; off += 1 << 20 {
		writeAt(t, w, off, mark)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := s.Delete(old); err != nil {
		t.Fatal(err)
	}

	tpl, _, err := s.NewFromOrigin(1, origin)
	if err != nil {
		t.Fatal(err)
	}
	snap, dev, err := s.Snapshot(tpl)
	if err != nil {
		t.Fatal(err)
	}
	f := openDev(t, dev, os.O_RDWR)
	// 4 KiB at the head of 1,920 blocks, more than the 512 blocks the old volume never held
	head := bytes.Repeat([]byte{0x5a}, 4096)
	const blocks = 1920
	for i := int64(0); i < blocks; i++ {
		writeAt(t, f, 1<<20+i*64<<10, head)
	}
	dropCache(t, f)
	h, err := s.Health()
	if err != nil {
		t.Fatal(err)
	}
	if h.DataPct < 90 {
		t.Fatalf("the snapshot took %.1f%% of the pool, too little to reuse the old blocks",
			h.DataPct)
	}
	stale := 0
	for i := int64(0); i < blocks; i++ {
		b := readAt(t, f, 1<<20+i*64<<10, 64<<10)
		if !bytes.Equal(b[:4096], head) {
			t.Fatalf("block %d lost its own write", i)
		}
		if !zero(b[4096:]) {
			stale++
		}
	}
	if stale > 0 {
		t.Fatalf("%d of %d new blocks of snapshot %d show bytes the deleted volume wrote", stale,
			blocks, snap)
	}
}

func TestAttachOriginPreReadsInCache(t *testing.T) {
	live(t)
	s, g := scratch(t, 256)
	file, _ := base(t, s, 64<<20)
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	dropCache(t, f)
	_ = f.Close()
	if n := resident(t, file); n > 1<<20 {
		t.Fatalf("%d bytes of the base stayed in the page cache before the attach", n)
	}
	before := fileBytes(t, g)
	if _, err := s.AttachOrigin(file); err != nil {
		t.Fatal(err)
	}
	if got := fileBytes(t, g) - before; got < 60<<20 {
		t.Fatalf("the pre-read charged %d bytes of page cache to the cache cgroup, want 64 MiB, "+
			"%d bytes of the base are cached", got, resident(t, file))
	}
	if n := resident(t, file); n < 60<<20 {
		t.Fatalf("%d bytes of the base are in the page cache after the attach, want 64 MiB", n)
	}
}

func fileBytes(t *testing.T, g *cgroup.Group) int64 {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(g.Path, "memory.stat"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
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

// resident counts the bytes of a file that sit in the page cache, as fincore reads them
func resident(t *testing.T, path string) int64 {
	t.Helper()
	out, err := exec.Command("fincore", "--bytes", "--noheadings", "--output", "RES", path).Output()
	if err != nil {
		t.Fatalf("fincore %s: %v", path, err)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		t.Fatalf("fincore %s printed %q", path, out)
	}
	return n
}

func TestOpenAfterReboot(t *testing.T) {
	live(t)
	s, _ := scratch(t, 512)
	file, _ := base(t, s, 8<<20)
	origin, err := s.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	tpl, dev, err := s.NewFromOrigin(2, origin)
	if err != nil {
		t.Fatal(err)
	}
	mark := bytes.Repeat([]byte{0x3c}, 64<<10)
	w := openDev(t, dev, os.O_RDWR)
	writeAt(t, w, 0, mark)
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := s.Deactivate(tpl); err != nil {
		t.Fatal(err)
	}

	// what a reboot leaves, no pool device and no loop device over the base
	if err := s.ops.remove(s.st.Name); err != nil {
		t.Fatal(err)
	}
	if err := s.ops.detachLoop(origin); err != nil {
		t.Fatal(err)
	}
	p, err := Open(s.Dir())
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := p.ops.exists(p.st.Name); !ok || err != nil {
		t.Fatalf("Open left the pool inactive: %v", err)
	}
	if _, _, err := p.Snapshot(tpl); err == nil {
		t.Fatal("a snapshot whose origin is not attached was made")
	}
	if got := p.Origins(); len(got) != 1 || got[0] != file {
		t.Fatalf("origins %v, want %s", got, file)
	}
	p.PreRead = s.PreRead
	if _, err := p.AttachOrigin(file); err != nil {
		t.Fatal(err)
	}
	_, dev, err = p.Snapshot(tpl)
	if err != nil {
		t.Fatal(err)
	}
	snap := openDev(t, dev, os.O_RDONLY)
	src, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()
	if !bytes.Equal(readAt(t, snap, 0, 64<<10), mark) {
		t.Fatal("the snapshot after the reboot lost the template's write")
	}
	if !bytes.Equal(readAt(t, snap, 64<<10, 64<<10), readAt(t, src, 64<<10, 64<<10)) {
		t.Fatal("the snapshot after the reboot does not read the base")
	}
	if _, err := Open(s.Dir()); err != nil {
		t.Fatalf("a second Open over the live pool: %v", err)
	}
}

func TestDeleteBusyStaysPending(t *testing.T) {
	live(t)
	s, _ := scratch(t, 256)
	file, _ := base(t, s, 1<<20)
	origin, err := s.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	id, dev, err := s.NewFromOrigin(1, origin)
	if err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(dev)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(id); !errors.Is(err, ErrBusy) {
		_ = held.Close()
		t.Fatalf("a delete of an open volume answered %v", err)
	}
	if v := s.Volumes(); len(v) != 1 || !v[0].Deleting {
		t.Fatalf("the busy volume is not pending: %+v", v)
	}
	next, _, err := s.NewFromOrigin(1, origin)
	if err != nil || next == id {
		t.Fatalf("a create while %d is pending gave %d %v", id, next, err)
	}
	_ = held.Close()
	if err := s.Delete(id); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.ops.exists(s.devName(id)); ok || err != nil {
		t.Fatalf("the deleted volume's device is still there: %v", err)
	}
}

func TestHealthOnScratch(t *testing.T) {
	live(t)
	s, _ := scratch(t, 256)
	h, err := s.Health()
	if err != nil {
		t.Fatal(err)
	}
	if h.Failed || h.ReadOnly || h.OutOfData || h.OutOfMeta || h.NeedsCheck || h.IOErrors != 0 {
		t.Fatalf("a new pool reads %+v", h)
	}
	if h.MetaPct <= 0 || h.MetaPct >= 50 || h.DataPct != 0 {
		t.Fatalf("a new pool reads meta %.2f%% and data %.2f%%", h.MetaPct, h.DataPct)
	}
}

func TestIOErrorsFollowPartitions(t *testing.T) {
	live(t)
	read := func() int64 {
		b, err := os.ReadFile("/sys/block/sdb/device/ioerr_cnt")
		if err != nil {
			t.Fatal(err)
		}
		n, err := parseCount(string(b))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// sdb's first partition, whichever the pool's layout made, since ship-host.sh wipes sdb
	parts, err := filepath.Glob("/sys/block/sdb/sdb[0-9]*")
	if err != nil || len(parts) == 0 {
		t.Skipf("sdb has no partition (%v)", err)
	}
	part := "/dev/" + filepath.Base(parts[0])
	before := read()
	got, err := sysDM{}.ioErrors(part, "/dev/sdb")
	after := read()
	if err != nil || got < before || got > after {
		t.Fatalf("%s and sdb read %d errors %v, sdb's counter is %d to %d", part, got, err,
			before, after)
	}
}

func TestInitRefusesUsedDevice(t *testing.T) {
	live(t)
	if err := os.MkdirAll(testRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(testRoot, "disk-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	var loops []string
	defer func() {
		for _, l := range loops {
			_ = sysDM{}.detachLoop(l)
		}
	}()
	for _, name := range []string{"meta", "data"} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(path, 128<<20); err != nil {
			t.Fatal(err)
		}
		if name == "data" {
			out, err := exec.Command("mkfs.ext4", "-q", "-F", path).CombinedOutput()
			if err != nil {
				t.Fatalf("mkfs: %v: %s", err, out)
			}
		}
		out, err := exec.Command(losetup, "--find", "--show", path).Output()
		if err != nil {
			t.Fatal(err)
		}
		loops = append(loops, strings.TrimSpace(string(out)))
	}
	name := "bugnet-thin-t" + randHex(t, 4)
	if err := InitAt(dir, name, loops[0], loops[1]); err == nil {
		_ = sysDM{}.remove(name)
		t.Fatal("a pool was made over a device that holds a filesystem")
	}
	if ok, _ := (sysDM{}).exists(name); ok {
		_ = sysDM{}.remove(name)
		t.Fatal("the refused init left a pool device")
	}
	if _, err := os.Stat(filepath.Join(dir, StateFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused init left %s: %v", StateFile, err)
	}
	// a device another holder claims, as a mount or a pool would
	held, err := os.OpenFile(loops[0], os.O_RDONLY|unix.O_EXCL, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := (sysDM{}).checkBlank(loops[0]); err == nil {
		_ = held.Close()
		t.Fatal("a claimed device was taken as blank")
	}
	_ = held.Close()
	if err := (sysDM{}).checkBlank(loops[0]); err != nil {
		t.Fatalf("an unclaimed blank device was refused: %v", err)
	}
}

func TestUdevNeverProbesThinDevices(t *testing.T) {
	live(t)
	s, _ := scratch(t, 256)
	file, _ := base(t, s, 1<<20)
	origin, err := s.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	_, dev, err := s.NewFromOrigin(1, origin)
	if err != nil {
		t.Fatal(err)
	}
	// a guest that writes a filesystem and closes its disk, which the udev watch would follow
	if out, err := exec.Command("mkfs.ext4", "-q", "-F", dev).CombinedOutput(); err != nil {
		t.Fatalf("mkfs: %v: %s", err, out)
	}
	if out, err := exec.Command("udevadm", "settle", "--timeout=10").CombinedOutput(); err != nil {
		t.Fatalf("udevadm settle: %v: %s", err, out)
	}
	out, err := exec.Command("udevadm", "info", "--query=property", dev).Output()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out, []byte("ID_FS_TYPE=")) {
		t.Fatalf("udev probed the guest's bytes on %s as root:\n%s", dev, out)
	}
	if !bytes.Contains(out, []byte("DM_UDEV_DISABLE_DISK_RULES_FLAG=1")) {
		t.Fatalf("the udev rule for bugnet-thin devices did not apply to %s:\n%s", dev, out)
	}
}

func TestPreReadHasADeadline(t *testing.T) {
	live(t)
	g := cache(t)
	dir := t.TempDir()
	slow := filepath.Join(dir, "slow")
	if err := os.WriteFile(slow, []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	old := preReadWait
	t.Cleanup(func() { preReadWait = old })
	preReadWait = 300 * time.Millisecond
	start := time.Now()
	err := CachePreRead(g, slow)(filepath.Join(dir, "base"))
	if err == nil || !strings.Contains(err.Error(), "deadline") {
		t.Errorf("a stalled pre-read gave %v, want its deadline", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("the stalled pre-read held the caller %v", d)
	}
}
