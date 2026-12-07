package records

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

func open(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func running(key string) Record {
	return Record{
		ID: VMID("self-client", "main", key), Key: key, Deployment: "main",
		Client: "self-client", Labels: map[string]string{"placement": key}, Size: "2x2",
		ImageVersion: "2026.12.1", Slot: 7, UID: 200007, CreatedAt: t0,
		ExpiresAt: t0.Add(time.Hour), State: StateRunning,
	}
}

func gone(key string, endedAt time.Time) Record {
	r := running(key)
	r.State, r.EndReason, r.EndedAt = StateGone, EndDestroyed, endedAt
	return r
}

// names lists the entries of a folder
func names(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

func TestVMIDBindsIdentity(t *testing.T) {
	key := strings.Repeat("7f", 16)
	prod := VMID("self-client", "main", key)
	dev := VMID("dev-client", "dev", key)
	if prod == dev {
		t.Fatalf("one key under two identities gives one id %s", prod)
	}
	shape := regexp.MustCompile(`^vm-[0-9a-f]{20}$`)
	for _, id := range []string{prod, dev} {
		if !shape.MatchString(id) {
			t.Errorf("id %q is not vm- plus 20 hex", id)
		}
	}
	if VMID("self-client", "main", key) != prod {
		t.Error("the same triple gives another id")
	}
	if VMID("self-client", "mai", "n"+key) == prod || VMID("self-clien", "tmain", key) == prod {
		t.Error("moving a byte between parts keeps the id")
	}
	for id, want := range map[string]bool{prod: true, dev: true, "vm-" + key[:19]: false,
		"vm-../../etc/passwd": false, strings.ToUpper(prod): false, prod + "\n": false} {
		if ValidID(id) != want {
			t.Errorf("ValidID(%q) = %v", id, !want)
		}
	}
}

func TestPutIsAtomic(t *testing.T) {
	s, dir := open(t)
	old := running("k1")
	if err := s.Put(old); err != nil {
		t.Fatal(err)
	}
	crash := errors.New("crash after the temp write")
	s.afterTemp = func() error { return crash }
	next := gone("k1", t0.Add(time.Minute))
	if err := s.Put(next); !errors.Is(err, crash) {
		t.Fatalf("the fault hook did not stop Put: %v", err)
	}
	got, ok, err := s.Get(old.ID)
	if err != nil || !ok || got.State != StateRunning || !got.EndedAt.IsZero() {
		t.Fatalf("after the cut Get reads %+v %v %v, want the old record", got, ok, err)
	}
	if n := names(t, filepath.Join(dir, "vms")); !slices.Equal(n, []string{old.ID + ".json"}) {
		t.Errorf("vms/ holds %v, want only the old record", n)
	}
	if n := names(t, filepath.Join(dir, "vms.tmp")); len(n) != 1 {
		t.Errorf("the cut write left %v in vms.tmp, want its temp file", n)
	}

	// A restart clears what the cut write left and keeps the record
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if n := names(t, filepath.Join(dir, "vms.tmp")); len(n) != 0 {
		t.Errorf("Open left %v in vms.tmp", n)
	}
	if got, ok, err := s.Get(old.ID); err != nil || !ok || got.State != StateRunning {
		t.Errorf("after a restart Get reads %+v %v %v", got, ok, err)
	}
	if err := s.Put(next); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := s.Get(old.ID); got.State != StateGone || !got.EndedAt.Equal(next.EndedAt) {
		t.Errorf("the next Put reads back %+v", got)
	}
}

func TestOpenKeepsFoldersPrivate(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "vms"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{"vms", "vms.tmp"} {
		fi, err := os.Stat(filepath.Join(dir, d))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o700 {
			t.Errorf("%s is %v, want 0700", d, fi.Mode().Perm())
		}
	}
}

func TestPutRoundTrip(t *testing.T) {
	s, _ := open(t)
	r := running("k2")
	r.TemplateID, r.Jail, r.Cgroup, r.ThinID = "tpl-2x2", "/run/bugnet-host/jail/x", "bn7", 41
	r.PID, r.PIDStartTime, r.HostBootID, r.RouteTokenHash = 4242, 99887766, "boot-1", "ab12"
	r.Paused, r.LastPing = true, t0.Add(10*time.Second)
	r.Evidence = json.RawMessage(`{"distinct":301}`)
	if err := s.Put(r); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.Get(r.ID)
	if err != nil || !ok {
		t.Fatalf("Get %v %v", ok, err)
	}
	gb, _ := json.Marshal(got)
	rb, _ := json.Marshal(r)
	if string(gb) != string(rb) {
		t.Errorf("read back\n%s\nwant\n%s", gb, rb)
	}
	if _, ok, err := s.Get(VMID("self-client", "main", "none")); ok || err != nil {
		t.Errorf("a missing id reads %v %v", ok, err)
	}
}

func TestRecordFieldNames(t *testing.T) {
	b, err := json.Marshal(gone("k3", t0))
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"id", "key", "deployment", "client", "labels", "size",
		"image_version", "slot", "uid", "created_at", "expires_at", "state", "end_reason",
		"ended_at", "paused"} {
		if !strings.Contains(string(b), `"`+k+`":`) {
			t.Errorf("%s lacks %q", b, k)
		}
	}
	r := running("k3")
	r.ThinID, r.PIDStartTime, r.RouteTokenHash, r.HostBootID = 1, 2, "h", "b"
	r.PID, r.TemplateID, r.Jail, r.Cgroup, r.LastPing = 3, "t", "j", "c", t0
	r.Evidence = json.RawMessage(`{}`)
	b, _ = json.Marshal(r)
	for _, k := range []string{"template_id", "jail", "cgroup", "thin_id", "pid",
		"pid_start_time", "evidence", "host_boot_id", "route_token_hash", "last_ping"} {
		if !strings.Contains(string(b), `"`+k+`":`) {
			t.Errorf("%s lacks %q", b, k)
		}
	}
}

func TestPutRefusesBadRecords(t *testing.T) {
	s, dir := open(t)
	bad := running("k4")
	bad.ID = "../vm-0000000000"
	noEnd := gone("k4", time.Time{})
	noReason := gone("k4", t0)
	noReason.EndReason = ""
	unknown := running("k4")
	unknown.State = "paused"
	// An id that is not VMID of the record's own identity, deployment and key (R28)
	other := running("k4")
	other.ID = VMID("dev-client", "dev", "k4")
	moved := running("k4")
	moved.Key = "k5"
	// An end reason outside the fifteen of spec 3.9 (R28)
	stray := gone("k4", t0)
	stray.EndReason = "provider_failed"
	for _, r := range []Record{bad, noEnd, noReason, unknown, other, moved, stray} {
		if err := s.Put(r); err == nil {
			t.Errorf("Put accepts %+v", r)
		}
	}
	if n := names(t, filepath.Join(dir, "vms")); len(n) != 0 {
		t.Errorf("refused records left %v", n)
	}
	if _, _, err := s.Get("../heartbeat"); err == nil {
		t.Error("Get reads outside vms/")
	}
}

func TestAllIgnoresExitFiles(t *testing.T) {
	s, dir := open(t)
	a, b := running("ka"), running("kb")
	for _, r := range []Record{b, a} {
		if err := s.Put(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(s.ExitPath(a.ID), []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if s.ExitPath(a.ID) != filepath.Join(dir, "vms", a.ID+".exit") {
		t.Errorf("exit path %s", s.ExitPath(a.ID))
	}
	all, err := s.All()
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range all {
		ids = append(ids, r.ID)
	}
	want := []string{a.ID, b.ID}
	slices.Sort(want)
	if !slices.Equal(ids, want) {
		t.Errorf("All gives %v, want %v", ids, want)
	}
}

func TestPruneKeepsTombstones24h(t *testing.T) {
	s, _ := open(t)
	now := t0.Add(72 * time.Hour)
	kept := gone("kept", now.Add(-23*time.Hour-59*time.Minute))
	old := gone("old", now.Add(-24*time.Hour-time.Minute))
	live := running("live")
	degraded := running("degraded")
	degraded.State = StateDegraded
	creating := running("creating")
	creating.State = StateCreating
	for _, r := range []Record{kept, old, live, degraded, creating} {
		if err := s.Put(r); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{old.ID, kept.ID} {
		if err := os.WriteFile(s.ExitPath(id), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{old.ID, kept.ID} {
		if err := os.WriteFile(s.ErrPath(id), []byte("jailer: no"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// an id the caller still holds stays however old
	if ids, err := s.Prune(now, 24*time.Hour, old.ID); err != nil || len(ids) != 0 {
		t.Fatalf("Prune holding %s = %v, %v, want none", old.ID, ids, err)
	}
	ids, err := s.Prune(now, 24*time.Hour)
	if err != nil || !slices.Equal(ids, []string{old.ID}) {
		t.Fatalf("Prune = %v, %v, want [%s]", ids, err, old.ID)
	}
	if _, err := os.Stat(s.ErrPath(old.ID)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("its waiter error file stays: %v", err)
	}
	if _, err := os.Stat(s.ErrPath(kept.ID)); err != nil {
		t.Errorf("a kept tombstone lost its waiter error file: %v", err)
	}
	if _, ok, _ := s.Get(old.ID); ok {
		t.Error("a tombstone ended 24h01m ago stays")
	}
	if _, err := os.Stat(s.ExitPath(old.ID)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("its exit file stays: %v", err)
	}
	for _, r := range []Record{kept, live, degraded, creating} {
		if _, ok, _ := s.Get(r.ID); !ok {
			t.Errorf("%s (%s) went", r.Key, r.State)
		}
	}
	if _, err := os.Stat(s.ExitPath(kept.ID)); err != nil {
		t.Errorf("a kept tombstone lost its exit file: %v", err)
	}
}

func TestHeartbeat(t *testing.T) {
	dir := t.TempDir()
	h := NewHeartbeat(filepath.Join(dir, "heartbeat"))
	if _, err := h.Last(); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Last before a beat: %v", err)
	}
	at := time.Date(2026, 12, 4, 10, 11, 12, 987654321, time.FixedZone("x", 3600))
	if err := h.Beat(at); err != nil {
		t.Fatal(err)
	}
	got, err := h.Last()
	if err != nil {
		t.Fatal(err)
	}
	if want := at.Truncate(time.Second); !got.Equal(want) {
		t.Errorf("Last %v, want %v", got, want)
	}
	if err := h.Beat(at.Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.Last(); !got.Equal(at.Add(10 * time.Second).Truncate(time.Second)) {
		t.Errorf("a second beat reads %v", got)
	}
	if n := names(t, dir); !slices.Equal(n, []string{"heartbeat"}) {
		t.Errorf("beats left %v", n)
	}
}

func TestEveryEndReasonIsKnown(t *testing.T) {
	want := []string{EndDestroyed, EndLifetime, EndGuestExit, EndVMMCrash, EndOOM, EndHostOOM,
		EndMemoryReclaim, EndHostReboot, EndDaemonLost, EndCreateFailed, EndDiskFailed,
		EndAbuseScan, EndAbuseFlood, EndAbuseMining, EndAbuseSpoof}
	if !slices.Equal(EndReasons(), want) {
		t.Errorf("EndReasons %v, want the fifteen of spec 3.9 %v", EndReasons(), want)
	}
	s, _ := open(t)
	for _, reason := range want {
		r := gone("k-"+reason, t0)
		r.EndReason = reason
		if err := s.Put(r); err != nil {
			t.Errorf("Put refuses %s: %v", reason, err)
		}
	}
}

func TestSlotFilesFollowTheVM(t *testing.T) {
	s, dir := open(t)
	vms := filepath.Join(dir, "vms")
	if got := s.SlotExitPath("bn3-0a1b2c3d"); got != filepath.Join(vms, "slot-bn3-0a1b2c3d.exit") {
		t.Errorf("slot exit path %s", got)
	}
	if got := s.SlotErrPath("bn3-0a1b2c3d"); got != filepath.Join(vms, "slot-bn3-0a1b2c3d.err") {
		t.Errorf("slot error path %s", got)
	}
	for _, p := range []string{s.SlotExitPath("bn3-0a1b2c3d"), s.SlotErrPath("bn3-0a1b2c3d")} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	r := running("k6")
	if err := s.BindSlotFiles("bn3-0a1b2c3d", r.ID); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{s.ExitPath(r.ID), s.ErrPath(r.ID)} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s after bind: %v", p, err)
		}
	}
	if err := s.BindSlotFiles("../x", r.ID); err == nil {
		t.Error("BindSlotFiles takes a slot name with a slash")
	}
	if err := s.Put(r); err != nil {
		t.Fatal(err)
	}
	if all, err := s.All(); err != nil || len(all) != 1 {
		t.Errorf("All reads %d records and %v beside the slot files", len(all), err)
	}
}

func TestSlotHoldTimes(t *testing.T) {
	r := running("k7")
	r.SlotAt, r.SlotFreedAt = t0.Add(time.Second), t0.Add(time.Hour)
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"slot_at", "slot_freed_at"} {
		if !strings.Contains(string(b), `"`+k+`":`) {
			t.Errorf("%s lacks %q", b, k)
		}
	}
	b, _ = json.Marshal(running("k8"))
	if strings.Contains(string(b), "slot_at") || strings.Contains(string(b), "slot_freed_at") {
		t.Errorf("a record with no slot hold names one: %s", b)
	}
}

func TestAllSkipsAPrunedFile(t *testing.T) {
	t.Run("a tombstone pruned between the listing and its read", func(t *testing.T) {
		s, _ := open(t)
		old, live := gone("old", t0), running("live")
		for _, r := range []Record{old, live} {
			if err := s.Put(r); err != nil {
				t.Fatal(err)
			}
		}
		// Prune takes the tombstone after All listed the folder and before it read the file
		pruned := false
		s.beforeRead = func(name string) {
			if name == old.ID+".json" && !pruned {
				pruned = true
				if _, err := s.Prune(t0.Add(48*time.Hour), 24*time.Hour); err != nil {
					t.Error(err)
				}
			}
		}
		all, err := s.All()
		if err != nil {
			t.Fatalf("All failed on a file Prune took: %v", err)
		}
		if len(all) != 1 || all[0].ID != live.ID {
			t.Errorf("All reads %v, want the live record alone", all)
		}
	})
	t.Run("All racing Prune never fails", func(t *testing.T) {
		s, _ := open(t)
		for i := range 40 {
			if err := s.Put(running("live" + strconv.Itoa(i))); err != nil {
				t.Fatal(err)
			}
		}
		for round := range 20 {
			for i := range 20 {
				if err := s.Put(gone("old"+strconv.Itoa(round)+"-"+strconv.Itoa(i),
					t0)); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan error, 1)
			go func() {
				_, err := s.Prune(t0.Add(48*time.Hour), 24*time.Hour)
				done <- err
			}()
			for range 5 {
				all, err := s.All()
				if err != nil {
					t.Fatalf("All racing Prune: %v", err)
				}
				if n := len(all); n < 40 {
					t.Fatalf("All racing Prune read %d records, the 40 live ones at least", n)
				}
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestRemoveSlotFiles(t *testing.T) {
	s, dir := open(t)
	r := running("k9")
	if err := s.Put(r); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{s.SlotExitPath("bn3-0a1b2c3d"), s.SlotErrPath("bn3-0a1b2c3d"),
		s.SlotExitPath("bn4-00000001"), s.ExitPath(r.ID), s.ErrPath(r.ID)} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.RemoveSlotFiles()
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := []string{"bn3-0a1b2c3d", "bn4-00000001"}; !slices.Equal(got, want) {
		t.Errorf("RemoveSlotFiles names %v, want %v", got, want)
	}
	// a VM's own files and its record stay
	want := []string{r.ID + ".err", r.ID + ".exit", r.ID + ".json"}
	if left := names(t, filepath.Join(dir, "vms")); !slices.Equal(left, want) {
		t.Errorf("the folder holds %v, want %v", left, want)
	}
	if got, err := s.RemoveSlotFiles(); err != nil || len(got) != 0 {
		t.Errorf("a second RemoveSlotFiles names %v, %v", got, err)
	}
}

func TestRemoveStrayFiles(t *testing.T) {
	s, dir := open(t)
	kept := running("kept")
	if err := s.Put(kept); err != nil {
		t.Fatal(err)
	}
	stray := running("stray").ID
	for _, p := range []string{s.ExitPath(kept.ID), s.ErrPath(kept.ID), s.ExitPath(stray),
		s.ErrPath(stray), s.SlotExitPath("bn3-0a1b2c3d")} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.RemoveStrayFiles()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{stray}) {
		t.Errorf("RemoveStrayFiles names %v, want %s", got, stray)
	}
	want := []string{"slot-bn3-0a1b2c3d.exit", kept.ID + ".err", kept.ID + ".exit",
		kept.ID + ".json"}
	if left := names(t, filepath.Join(dir, "vms")); !slices.Equal(left, want) {
		t.Errorf("the folder holds %v, want %v", left, want)
	}
}
