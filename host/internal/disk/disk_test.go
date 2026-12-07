package disk

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestParseStatus(t *testing.T) {
	h, err := ParseStatus("0 1953125 thin-pool 1 406/262144 52/1953125 - rw no_discard_passdown " +
		"queue_if_no_space - 1024")
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(h.MetaPct-0.155) > 0.001 {
		t.Errorf("meta %.4f%%, want 0.15%%", h.MetaPct)
	}
	if math.Abs(h.DataPct-0.0027) > 0.0001 {
		t.Errorf("data %.6f%%, want 0.0027%%", h.DataPct)
	}
	if h.Failed || h.ReadOnly || h.OutOfData || h.OutOfMeta || h.NeedsCheck {
		t.Errorf("a healthy pool reads %+v", h)
	}

	for _, tc := range []struct {
		line string
		want Health
	}{
		{"0 1953125 thin-pool Fail", Health{Failed: true}},
		{"0 1953125 thin-pool Error", Health{Failed: true}},
		{"0 2097152 thin-pool 3 1649/16384 9/16384 - ro no_discard_passdown error_if_no_space " +
			"needs_check 1024", Health{ReadOnly: true, NeedsCheck: true}},
		{"0 2097152 thin-pool 3 1649/16384 16384/16384 - out_of_data_space no_discard_passdown " +
			"error_if_no_space - 1024", Health{OutOfData: true}},
		{"0 2097152 thin-pool 3 16384/16384 9/16384 - ro no_discard_passdown error_if_no_space " +
			"- 1024", Health{ReadOnly: true, OutOfMeta: true}},
	} {
		got, err := ParseStatus(tc.line)
		if err != nil {
			t.Errorf("%q: %v", tc.line, err)
			continue
		}
		got.MetaPct, got.DataPct = 0, 0
		if got != tc.want {
			t.Errorf("%q reads %+v, want %+v", tc.line, got, tc.want)
		}
	}

	for _, bad := range []string{
		"",
		"0 2097152 thin 1 2",
		"0 2097152 thin-pool 3 1649/16384",
		"0 2097152 thin-pool 3 1649/0 9/16384 - rw",
		"0 2097152 thin-pool 3 x/16384 9/16384 - rw",
		"0 2097152 thin-pool 3 1649/16384 9/16384 - sideways",
	} {
		if h, err := ParseStatus(bad); err == nil {
			t.Errorf("%q parsed as %+v", bad, h)
		}
	}
}

// A pool partition carries its GPT entry, which blkid prints, and that alone is no data
func TestBlkidFoundSkipsThePartitionEntry(t *testing.T) {
	entry := "DEVNAME=/dev/disk/by-id/bugnet-thin-meta\nPART_ENTRY_SCHEME=gpt\n" +
		"PART_ENTRY_NAME=bugnet-thin-meta\nPART_ENTRY_NUMBER=1\nPART_ENTRY_DISK=8:16"
	for _, c := range []struct{ out, want string }{
		{entry, ""},
		{"", ""},
		{entry + "\nUUID=f63c\nTYPE=ext4\nUSAGE=filesystem",
			"UUID=f63c TYPE=ext4 USAGE=filesystem"},
		{"DEVNAME=/dev/loop3\nPTUUID=ab12\nPTTYPE=gpt", "PTUUID=ab12 PTTYPE=gpt"},
		{entry + "\nTYPE=LVM2_member", "TYPE=LVM2_member"},
	} {
		if got := blkidFound(c.out); got != c.want {
			t.Errorf("blkidFound(%q) = %q, want %q", c.out, got, c.want)
		}
	}
}

func TestParseIOErrors(t *testing.T) {
	for in, want := range map[string]int64{"0xf6\n": 246, "0x0": 0, "17": 17} {
		got, err := parseCount(in)
		if err != nil || got != want {
			t.Errorf("%q reads %d %v, want %d", in, got, err, want)
		}
	}
	if _, err := parseCount("lots"); err == nil {
		t.Error("a count that is not a number parsed")
	}
}

// fakeDM keeps thin ids, active devices and loops in memory and logs each call
type fakeDM struct {
	thins     map[uint32]bool
	active    map[string]string
	loops     map[string]string
	busy      map[string]bool
	failMsg   map[string]error
	failMake  map[string]error
	calls     []string
	statusOut string
}

func newFakeDM() *fakeDM {
	return &fakeDM{thins: map[uint32]bool{}, active: map[string]string{},
		loops: map[string]string{}, busy: map[string]bool{}, failMsg: map[string]error{},
		failMake: map[string]error{}}
}

func (f *fakeDM) log(format string, a ...any) {
	f.calls = append(f.calls, fmt.Sprintf(format, a...))
}

func (f *fakeDM) create(name, table string) error {
	f.log("create %s", name)
	if err := f.failMake[name]; err != nil {
		return err
	}
	if _, ok := f.active[name]; ok {
		return errors.New("exists")
	}
	f.active[name] = table
	return nil
}

func (f *fakeDM) remove(name string) error {
	f.log("remove %s", name)
	if f.busy[name] {
		return ErrBusy
	}
	delete(f.active, name)
	return nil
}

func (f *fakeDM) message(_, msg string) error {
	f.log("message %s", msg)
	verb, args, _ := strings.Cut(msg, " ")
	if err := f.failMsg[verb]; err != nil {
		return err
	}
	var a, b uint32
	switch verb {
	case "create_thin":
		_, _ = fmt.Sscan(args, &a)
		if f.thins[a] {
			return errExists
		}
		f.thins[a] = true
	case "create_snap":
		_, _ = fmt.Sscan(args, &a, &b)
		if !f.thins[b] {
			return errNoData
		}
		if f.thins[a] {
			return errExists
		}
		f.thins[a] = true
	case "delete":
		_, _ = fmt.Sscan(args, &a)
		if !f.thins[a] {
			return errNoData
		}
		delete(f.thins, a)
	}
	return nil
}

func (f *fakeDM) suspend(name string) error { f.log("suspend %s", name); return nil }
func (f *fakeDM) resume(name string) error  { f.log("resume %s", name); return nil }

func (f *fakeDM) exists(name string) (bool, error) {
	_, ok := f.active[name]
	return ok, nil
}

// table names devices by their major and minor numbers, as a live table does
func (f *fakeDM) table(name string) (string, error) {
	var out []string
	for _, w := range strings.Fields(f.active[name]) {
		if strings.HasPrefix(w, "/dev/loop") {
			w, _ = f.devNumber(w)
		}
		out = append(out, w)
	}
	return strings.Join(out, " "), nil
}

func (f *fakeDM) status(string) (string, error) { return f.statusOut, nil }
func (f *fakeDM) sectors(string) (int64, error) { return 1 << 21, nil }
func (f *fakeDM) devNumber(dev string) (string, error) {
	return "7:" + strings.TrimPrefix(filepath.Base(dev), "loop"), nil
}

func (f *fakeDM) findLoop(base string) (string, error) { return f.loops[base], nil }

func (f *fakeDM) attachLoop(base string) (string, error) {
	f.log("attach %s", base)
	dev := fmt.Sprintf("/dev/loop%d", 10+len(f.loops))
	f.loops[base] = dev
	return dev, nil
}

func (f *fakeDM) detachLoop(dev string) error {
	f.log("detach %s", dev)
	for b, d := range f.loops {
		if d == dev {
			delete(f.loops, b)
		}
	}
	return nil
}

func (f *fakeDM) loopBacking(dev string) (string, bool, error) {
	for b, d := range f.loops {
		if d == dev {
			return b, true, nil
		}
	}
	return "", false, fmt.Errorf("%s is not a loop device", dev)
}

func (f *fakeDM) ioErrors(...string) (int64, error) { return 0, nil }
func (f *fakeDM) checkBlank(string) error           { return nil }
func (f *fakeDM) zeroHead(string) error             { return nil }
func (f *fakeDM) discard(dev string, sectors int64) error {
	f.log("discard %s %d", dev, sectors)
	return nil
}

// testPool is a pool over the fake with its thin.json in a temp folder, a base already attached
func testPool(t *testing.T) (*Pool, *fakeDM, string) {
	t.Helper()
	f := newFakeDM()
	dir := t.TempDir()
	if err := initWith(f, dir, "bugnet-thin-unit", "/dev/loop1", "/dev/loop2"); err != nil {
		t.Fatal(err)
	}
	p, err := openWith(f, dir)
	if err != nil {
		t.Fatal(err)
	}
	p.PreRead = func(string) error { return nil }
	dev, err := p.AttachOrigin(writeBase(t))
	if err != nil {
		t.Fatal(err)
	}
	return p, f, dev
}

func writeBase(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "base.ext4")
	if err := os.WriteFile(path, make([]byte, 4096), 0o444); err != nil {
		t.Fatal(err)
	}
	return path
}

func ids(p *Pool) []uint32 {
	var out []uint32
	for _, v := range p.Volumes() {
		out = append(out, v.ID)
	}
	return out
}

func TestIDsNeverReused(t *testing.T) {
	p, f, origin := testPool(t)
	var got []uint32
	for range 3 {
		id, _, err := p.NewFromOrigin(10, origin)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if !slices.Equal(got, []uint32{1, 2, 3}) {
		t.Fatalf("ids %v, want 1 2 3, never 0", got)
	}

	f.busy[p.devName(2)] = true
	if err := p.Delete(2); !errors.Is(err, ErrBusy) {
		t.Fatalf("a delete of a busy volume answered %v", err)
	}
	reopened, err := openWith(f, p.dir)
	if err != nil {
		t.Fatal(err)
	}
	if v := reopened.Volumes(); len(v) != 3 || !v[1].Deleting {
		t.Fatalf("the pending delete did not survive a reopen: %+v", v)
	}

	// the cursor wraps past the last id, and skips every id still live or pending
	p.st.Next = MaxID - 1
	var wrapped []uint32
	for range 3 {
		id, _, err := p.Snapshot(1)
		if err != nil {
			t.Fatal(err)
		}
		wrapped = append(wrapped, id)
	}
	if !slices.Equal(wrapped, []uint32{MaxID - 1, MaxID, 4}) {
		t.Fatalf("ids after the wrap %v, want %d %d 4", wrapped, MaxID-1, MaxID)
	}

	f.busy[p.devName(2)] = false
	if err := p.Delete(2); err != nil {
		t.Fatal(err)
	}
	if f.thins[2] || slices.Contains(ids(p), 2) {
		t.Fatal("the finished delete left id 2")
	}
	p.st.Next = 2
	if id, _, err := p.NewFromOrigin(10, origin); err != nil || id != 2 {
		t.Fatalf("id 2 once its delete finished: %d %v", id, err)
	}
}

func TestConcurrentSnapshots(t *testing.T) {
	p, _, origin := testPool(t)
	tpl, _, err := p.NewFromOrigin(10, origin)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan uint32, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			id, _, err := p.Snapshot(tpl)
			if err != nil {
				t.Error(err)
			}
			got <- id
		})
	}
	wg.Wait()
	close(got)
	seen := map[uint32]bool{}
	for id := range got {
		if seen[id] || id == tpl {
			t.Fatalf("id %d given twice", id)
		}
		seen[id] = true
	}
	s, err := loadState(p.dir)
	if err != nil || len(s.Volumes) != 17 {
		t.Fatalf("thin.json holds %d volumes %v, want 17", len(s.Volumes), err)
	}
}

func TestDeleteAgainIsDone(t *testing.T) {
	p, f, origin := testPool(t)
	id, _, err := p.NewFromOrigin(4, origin)
	if err != nil {
		t.Fatal(err)
	}
	// a crash after the delete message and before thin.json was written
	delete(f.thins, id)
	if err := p.Delete(id); err != nil {
		t.Fatalf("a delete of a thin the pool no longer has: %v", err)
	}
	if err := p.Delete(id); err != nil {
		t.Fatalf("a delete of an id the pool never knew: %v", err)
	}
	if len(p.Volumes()) != 0 {
		t.Fatalf("volumes left %+v", p.Volumes())
	}
}

// A VM's end discards its volume, so the pool never writes pages the delete throws away
func TestDiscardTakesOnlyAnActiveVolume(t *testing.T) {
	p, f, origin := testPool(t)
	id, dev, err := p.NewFromOrigin(4, origin)
	if err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if err := p.Discard(id); err != nil {
		t.Fatal(err)
	}
	if want := []string{fmt.Sprintf("discard %s %d", dev, int64(4)<<21)}; !slices.Equal(f.calls,
		want) {
		t.Errorf("calls %q, want %q", f.calls, want)
	}
	f.calls = nil
	if err := p.Discard(id + 1); err != nil || len(f.calls) != 0 {
		t.Errorf("a discard of an unknown id made %q, %v", f.calls, err)
	}
	if err := p.Deactivate(id); err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if err := p.Discard(id); err != nil || len(f.calls) != 0 {
		t.Errorf("a discard of a volume with no device made %q, %v", f.calls, err)
	}
}

func TestFailedCreateLeavesNothing(t *testing.T) {
	p, f, origin := testPool(t)
	f.failMake[p.devName(1)] = errors.New("table refused")
	if _, _, err := p.NewFromOrigin(10, origin); err == nil {
		t.Fatal("a create whose device failed answered no error")
	}
	if len(f.thins) != 0 || len(p.Volumes()) != 0 {
		t.Fatalf("a failed create left thins %v and volumes %+v", f.thins, p.Volumes())
	}

	f.failMsg["create_thin"] = errExists
	if _, _, err := p.NewFromOrigin(10, origin); err == nil {
		t.Fatal("a create over an id the pool already had answered no error")
	}
	if len(p.Volumes()) != 0 {
		t.Fatalf("volumes left %+v", p.Volumes())
	}
	if id, _, err := p.Snapshot(1); err == nil {
		t.Fatalf("a snapshot of an unknown id answered %d", id)
	}
}

func TestNewFromOriginWantsAnAttachedBase(t *testing.T) {
	p, _, _ := testPool(t)
	if _, _, err := p.NewFromOrigin(10, "/dev/sdb"); err == nil {
		t.Fatal("a volume over a device AttachOrigin never gave was made")
	}
	if _, _, err := p.NewFromOrigin(0, "/dev/loop10"); err == nil {
		t.Fatal("a volume of 0 GiB was made")
	}
}

func TestThinTables(t *testing.T) {
	p, f, origin := testPool(t)
	pool := f.active["bugnet-thin-unit"]
	if pool != "0 2097152 thin-pool /dev/loop1 /dev/loop2 128 3276 2 error_if_no_space "+
		"no_discard_passdown" {
		t.Errorf("pool table %q", pool)
	}
	if strings.Contains(pool, "skip_block_zeroing") {
		t.Error("the pool skips block zeroing")
	}
	id, dev, err := p.NewFromOrigin(10, origin)
	if err != nil {
		t.Fatal(err)
	}
	if dev != "/dev/mapper/bugnet-thin-unit-1" {
		t.Errorf("device %s", dev)
	}
	want := "0 20971520 thin /dev/mapper/bugnet-thin-unit 1 " + origin
	if got := f.active["bugnet-thin-unit-1"]; got != want {
		t.Errorf("thin table %q, want %q", got, want)
	}
	snap, _, err := p.Snapshot(id)
	if err != nil {
		t.Fatal(err)
	}
	// a snapshot names the same external origin as its source
	if got := f.active[p.devName(snap)]; got != "0 20971520 thin /dev/mapper/bugnet-thin-unit "+
		"2 "+origin {
		t.Errorf("snapshot table %q", got)
	}
}

func TestSnapshotSuspendsAnActiveSource(t *testing.T) {
	p, f, origin := testPool(t)
	id, _, err := p.NewFromOrigin(10, origin)
	if err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if _, _, err := p.Snapshot(id); err != nil {
		t.Fatal(err)
	}
	want := []string{"suspend bugnet-thin-unit-1", "message create_snap 2 1",
		"resume bugnet-thin-unit-1", "create bugnet-thin-unit-2"}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls %q, want %q", f.calls, want)
	}

	if err := p.Deactivate(id); err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if _, _, err := p.Snapshot(id); err != nil {
		t.Fatal(err)
	}
	if want := []string{"message create_snap 3 1", "create bugnet-thin-unit-3"}; !slices.Equal(
		f.calls, want) {
		t.Fatalf("calls on an inactive source %q, want %q", f.calls, want)
	}
}

func TestSnapshotWantsItsOriginAttached(t *testing.T) {
	p, f, origin := testPool(t)
	id, _, err := p.NewFromOrigin(10, origin)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Deactivate(id); err != nil {
		t.Fatal(err)
	}
	if err := p.DetachOrigin(p.Origins()[0]); err == nil {
		t.Fatal("an origin a volume uses was detached")
	}
	// as after a reboot, the loop device is gone
	f.loops = map[string]string{}
	if _, _, err := p.Snapshot(id); err == nil {
		t.Fatal("a snapshot whose origin is not attached was made")
	}
	if _, err := p.AttachOrigin(p.Origins()[0]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.Snapshot(id); err != nil {
		t.Fatal(err)
	}
}

func TestAttachOriginPreReads(t *testing.T) {
	p, f, origin := testPool(t)
	base := p.Origins()
	if len(base) != 0 {
		t.Fatalf("origins before any volume %v", base)
	}
	var read []string
	p.PreRead = func(path string) error {
		read = append(read, path)
		return nil
	}
	file, _, _ := f.loopBacking(origin)
	again, err := p.AttachOrigin(file)
	if err != nil {
		t.Fatal(err)
	}
	if again != origin || len(f.loops) != 1 {
		t.Fatalf("a second attach of %s gave %s, loops %v", file, again, f.loops)
	}
	if !slices.Equal(read, []string{file}) {
		t.Fatalf("pre-read %v, want %s", read, file)
	}

	p.PreRead = nil
	if _, err := p.AttachOrigin(file); err == nil {
		t.Fatal("an attach with no pre-read answered no error (R13)")
	}
	for _, bad := range []string{"base.ext4", "/dev/null", filepath.Dir(file)} {
		p.PreRead = func(string) error { return nil }
		if _, err := p.AttachOrigin(bad); err == nil {
			t.Errorf("%s was attached as a base", bad)
		}
	}
}

func TestStateFile(t *testing.T) {
	p, _, origin := testPool(t)
	if _, _, err := p.NewFromOrigin(10, origin); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(p.dir, StateFile)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("thin.json mode %v", fi.Mode().Perm())
	}
	left, err := filepath.Glob(filepath.Join(p.dir, ".thin.json.*"))
	if err != nil || len(left) != 0 {
		t.Errorf("temp files left %v %v", left, err)
	}
	crash := filepath.Join(p.dir, ".thin.json.123")
	if err := os.WriteFile(crash, []byte(`{"name":`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openWith(newFakeDM(), p.dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(crash); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Open left the cut temp file: %v", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(string(b), `"next":2`, `"next":0`, 1),
		strings.Replace(string(b), `"block_sectors":128`, `"block_sectors":100`, 1),
		strings.Replace(string(b), `"name":"bugnet-thin-unit"`, `"name":"../x"`, 1),
		strings.Replace(string(b), `{"name"`, `{"extra":1,"name"`, 1),
		strings.Replace(string(b), `"1":{`, `"0":{`, 1),
	} {
		if bad == string(b) {
			t.Fatalf("the edit did not apply to %s", b)
		}
		if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openWith(newFakeDM(), p.dir); err == nil {
			t.Errorf("a bad thin.json opened: %s", bad)
		}
	}
}

func TestInitRefusesTwice(t *testing.T) {
	f := newFakeDM()
	dir := t.TempDir()
	if err := initWith(f, dir, "bugnet-thin-unit", "/dev/loop1", "/dev/loop1"); err == nil {
		t.Fatal("one device as both metadata and data was taken")
	}
	if err := initWith(f, dir, "bugnet-thin-unit", "/dev/loop1", "/dev/loop2"); err != nil {
		t.Fatal(err)
	}
	if err := initWith(f, dir, "bugnet-thin-unit", "/dev/loop3", "/dev/loop4"); err == nil {
		t.Fatal("a second init over an existing thin.json was taken")
	}
	if err := initWith(f, t.TempDir(), "bugnet-thin-unit", "/dev/loop3", "/dev/loop4"); err == nil {
		t.Fatal("a second pool of a live pool's name was made")
	}
}

func TestOpenChecksALivePool(t *testing.T) {
	f := newFakeDM()
	dir := t.TempDir()
	if err := initWith(f, dir, "bugnet-thin-unit", "/dev/loop1", "/dev/loop2"); err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if _, err := openWith(f, dir); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 0 {
		t.Errorf("an open over the live pool made %q", f.calls)
	}
	delete(f.active, "bugnet-thin-unit")
	if _, err := openWith(f, dir); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.calls, []string{"create bugnet-thin-unit"}) {
		t.Errorf("an open after a reboot made %q", f.calls)
	}
	f.active["bugnet-thin-unit"] = "0 2097152 thin-pool 7:3 7:4 128 3276 2 error_if_no_space " +
		"no_discard_passdown"
	if _, err := openWith(f, dir); err == nil {
		t.Error("a live pool over other devices was taken")
	}
	f.active["bugnet-thin-unit"] = "0 2097152 thin-pool 7:1 7:2 128 3276 3 error_if_no_space " +
		"no_discard_passdown skip_block_zeroing"
	if _, err := openWith(f, dir); err == nil {
		t.Error("a live pool that skips block zeroing was taken")
	}
}

func TestHealthReadsStatus(t *testing.T) {
	p, f, _ := testPool(t)
	f.statusOut = "0 2097152 thin-pool 0 1649/16384 1105/16384 - rw no_discard_passdown " +
		"error_if_no_space - 1024"
	h, err := p.Health()
	if err != nil {
		t.Fatal(err)
	}
	if h.ReadOnly || h.Failed || math.Abs(h.DataPct-6.744) > 0.01 {
		t.Errorf("health %+v", h)
	}
}

// TestUdevRuleCoversThePool ties the shipped udev rule to the device names the pool makes
func TestUdevRuleCoversThePool(t *testing.T) {
	b, err := os.ReadFile("../../../deploy/host/56-bugnet-thin.rules")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `ENV{DM_NAME}=="`+DefaultName+`*"`) {
		t.Fatalf("the udev rule does not cover devices named %s*:\n%s", DefaultName, b)
	}
	p := &Pool{st: state{Name: DefaultName}}
	if name := p.devName(MaxID); !strings.HasPrefix(name, DefaultName) {
		t.Fatalf("a volume device %s falls outside the rule", name)
	}
}

func TestKernelIOError(t *testing.T) {
	names := []string{"sdb", "sdb2"}
	for line, want := range map[string]bool{
		"blk_update_request: I/O error, dev sdb, sector 2048 op 0x1:(WRITE) flags 0x800": true,
		"I/O error, dev sdb2, sector 9 op 0x0:(READ) flags 0x0 phys_seg 1 prio class 2":  true,
		"critical medium error, dev sdb, sector 77 op 0x0:(READ) flags 0x0":              true,
		"I/O error, dev sda, sector 2048 op 0x1:(WRITE) flags 0x800":                     false,
		"I/O error, dev sdb22, sector 1 op 0x0:(READ)":                                   false,
		"Buffer I/O error on dev dm-4, logical block 0, async page read":                 false,
		"timeout error, dev sdb, sector 1 op 0x0:(READ)":                                 false,
		"EXT4-fs (sdb2): I/O error, dev sdb3, sector 1":                                  false,
		"": false,
	} {
		if got := KernelIOError(line, names); got != want {
			t.Errorf("KernelIOError(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestKmsgWatcherKeepsTheFirstError(t *testing.T) {
	w := NewKmsgWatcher([]string{"sdb"})
	if line, ok := w.Seen(); ok {
		t.Fatalf("a fresh watcher saw %q", line)
	}
	w.Feed("6,1,2,-;sd 1:0:0:0: [sdb] Attached SCSI disk")
	w.Feed("3,2,3,-;I/O error, dev sdb, sector 8 op 0x0:(READ) flags 0x0")
	w.Feed("3,3,4,-;I/O error, dev sdb, sector 16 op 0x0:(READ) flags 0x0")
	line, ok := w.Seen()
	if !ok || !strings.Contains(line, "sector 8") {
		t.Fatalf("the watcher saw %q %v, want the first error", line, ok)
	}
	w.Feed("not a record")
	if line2, _ := w.Seen(); line2 != line {
		t.Errorf("a later line replaced the first error with %q", line2)
	}
}
