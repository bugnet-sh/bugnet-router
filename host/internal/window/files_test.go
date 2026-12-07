package window

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// files is a Files over a fresh folder, its reboot flag in it
func files(t *testing.T) Files {
	t.Helper()
	dir := t.TempDir()
	f := Files{Dir: dir, RebootFlag: filepath.Join(dir, "reboot-required")}
	// the core makes the release check's folder, which fcwatch alone writes in
	if err := os.Mkdir(f.ReleaseDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	return f
}

func put(t *testing.T, f Files, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.Dir, name), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCleanVersion(t *testing.T) {
	cases := map[string]string{
		"1.18.1":                "1.18.1",
		"v1.18.1":               "1.18.1",
		"Firecracker v1.18.1":   "1.18.1",
		" 1.18.1\n":             "1.18.1",
		"\tv1.18.1 \n\n":        "1.18.1",
		"  Firecracker v1.18.1": "1.18.1",
		"":                      "",
		"Firecracker 1.18.1":    "Firecracker 1.18.1",
		"vv1.18.1":              "v1.18.1",
	}
	for in, want := range cases {
		if got := CleanVersion(in); got != want {
			t.Errorf("CleanVersion(%q) = %q, want %q", in, got, want)
		}
	}
	for _, v := range []string{"1.18.1", "0.0.0"} {
		if !IsVersion(v) {
			t.Errorf("IsVersion(%q) is false", v)
		}
	}
	for _, v := range []string{"", "v", "1.18", " 1.18.1", "Firecracker v1.18.1"} {
		if IsVersion(v) {
			t.Errorf("IsVersion(%q) is true", v)
		}
	}
}

func TestPaddedShippedComparesEqual(t *testing.T) {
	for _, body := range []string{"1.18.1", "1.18.1\n", "  v1.18.1  \n", "Firecracker v1.18.1\n"} {
		f := files(t)
		put(t, f, ShippedFile, body)
		got, err := f.FCShipped()
		if err != nil || got != "1.18.1" {
			t.Errorf("fc-shipped %q reads %q, %v, want 1.18.1", body, got, err)
		}
		if c := CompareVersions(got, CleanVersion("v1.18.1")); c != 0 {
			t.Errorf("fc-shipped %q compares %d against v1.18.1", body, c)
		}
		put(t, f, SecurityFile, "1.18.1\n")
		if sec, err := f.SecurityFC(); err != nil || sec != "1.18.1" {
			t.Errorf("a mark of 1.18.1 under fc-shipped %q reads %q, %v", body, sec, err)
		}
		// every live VM on the shipped version leaves nothing pending, padded as it may be
		if Pending(false, " v1.18.1\n", []string{"Firecracker v1.18.1", got, "1.18.1\n"}) {
			t.Errorf("fc-shipped %q with every VM on it reads pending", body)
		}
	}
	for _, body := range []string{"", "\n", "main", "1.18", "1.18.1 1.18.2"} {
		f := files(t)
		put(t, f, ShippedFile, body)
		if got, err := f.FCShipped(); err == nil {
			t.Errorf("fc-shipped %q reads %q with no error", body, got)
		}
	}
	if _, err := files(t).FCShipped(); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing fc-shipped gives %v, want fs.ErrNotExist", err)
	}
}

func TestSecurityFCOnceShipped(t *testing.T) {
	cases := []struct {
		name, shipped, mark, want string
		fails                     bool
	}{
		{"no mark", "1.18.0", "", "", false},
		{"a mark not yet shipped", "1.18.0", "1.18.1", "", false},
		{"a mark shipped", "1.18.1", "1.18.1", "1.18.1", false},
		{"a mark below the shipped", "1.19.0", "v1.18.1\n", "1.18.1", false},
		{"a mark with no shipped version", "", "1.18.1", "", true},
		{"a mark that is no version", "1.18.1", "soon", "", true},
	}
	for _, c := range cases {
		f := files(t)
		if c.shipped != "" {
			put(t, f, ShippedFile, c.shipped+"\n")
		}
		if c.mark != "" {
			put(t, f, SecurityFile, c.mark)
		}
		got, err := f.SecurityFC()
		if (err != nil) != c.fails || got != c.want {
			t.Errorf("%s: SecurityFC = %q, %v, want %q and an error %v", c.name, got, err, c.want,
				c.fails)
		}
	}
}

func TestMarkSecurity(t *testing.T) {
	f := files(t)
	for _, v := range []string{"", "1.18", "main", "1.18.1; rm"} {
		if err := f.MarkSecurity(v); err == nil {
			t.Errorf("MarkSecurity(%q) took it", v)
		}
	}
	if _, err := os.Stat(filepath.Join(f.Dir, SecurityFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a refused mark left a file: %v", err)
	}
	if err := f.MarkSecurity("v1.18.1"); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(f.Dir, SecurityFile)); err != nil ||
		string(b) != "1.18.1\n" {
		t.Errorf("the mark reads %q, %v", b, err)
	}
	put(t, f, ShippedFile, "v1.18.1\n")
	if got, err := f.SecurityFC(); err != nil || got != "1.18.1" {
		t.Errorf("the shipped mark reads %q, %v", got, err)
	}
	leftovers(t, f.Dir)
}

func TestWriteReleaseByRename(t *testing.T) {
	f := files(t)
	r := Release{Latest: "v1.18.1", SeenAt: at(7, 16, 0, 0)}
	if err := f.WriteRelease(r); err != nil {
		t.Fatal(err)
	}
	got, err := f.FCRelease()
	if err != nil || got.Latest != r.Latest || !got.SeenAt.Equal(r.SeenAt) {
		t.Errorf("the written release reads %+v, %v", got, err)
	}
	// a link where the release goes is replaced by the rename, never written through
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.ReleaseDir(), ReleaseFile)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if err := f.WriteRelease(r); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(target); string(b) != "keep" {
		t.Errorf("the write went through the link: %q", b)
	}
	if fi, err := os.Lstat(path); err != nil || !fi.Mode().IsRegular() {
		t.Errorf("the release is %v, %v, want a regular file", fi, err)
	}
	for _, bad := range []Release{{Latest: "main", SeenAt: r.SeenAt}, {Latest: "v1.18.1"}} {
		if err := f.WriteRelease(bad); err == nil {
			t.Errorf("WriteRelease(%+v) took it", bad)
		}
	}
	var on Release
	b, _ := os.ReadFile(path)
	if err := json.Unmarshal(b, &on); err != nil || on.Latest != r.Latest {
		t.Errorf("a refused release changed the file to %q", b)
	}
	leftovers(t, f.Dir)
}

// leftovers fails the test on a temp file a write left in dir
func leftovers(t *testing.T, dir string) {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if strings.HasPrefix(e.Name(), ".") {
			t.Errorf("a write left %s", e.Name())
		}
	}
}

func TestReadReleaseRefusesALink(t *testing.T) {
	orig := writeFile(t, `{"latest": "v1.18.1", "seen_at": "2026-12-07T16:00:00Z"}`)
	link := filepath.Join(t.TempDir(), "fc-release.json")
	if err := os.Symlink(orig, link); err != nil {
		t.Fatal(err)
	}
	if r, err := ReadRelease(link); err == nil {
		t.Errorf("a link to a release reads %+v", r)
	}
	f := files(t)
	if err := os.Symlink(orig, filepath.Join(f.Dir, ShippedFile)); err != nil {
		t.Fatal(err)
	}
	if v, err := f.FCShipped(); err == nil {
		t.Errorf("a linked fc-shipped reads %q", v)
	}
}

func TestRebootRequired(t *testing.T) {
	f := files(t)
	if on, err := f.RebootRequired(); err != nil || on {
		t.Errorf("no flag reads %v, %v", on, err)
	}
	put(t, f, filepath.Base(f.RebootFlag), "*** System restart required ***\n")
	if on, err := f.RebootRequired(); err != nil || !on {
		t.Errorf("the flag reads %v, %v", on, err)
	}
	if got := HostFiles(); got.Dir != "/var/lib/bugnet-host" ||
		got.RebootFlag != "/run/reboot-required" {
		t.Errorf("HostFiles = %+v", got)
	}
}

func TestFilesSeenAtIsUTC(t *testing.T) {
	f := files(t)
	local := time.Date(2026, 12, 7, 17, 0, 0, 0, time.FixedZone("plus1", 3600))
	if err := f.WriteRelease(Release{Latest: "v1.18.1", SeenAt: local}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(f.ReleaseDir(), ReleaseFile))
	if err != nil || !strings.Contains(string(b), `"2026-12-07T16:00:00Z"`) {
		t.Errorf("the release reads %q, %v", b, err)
	}
}

func TestSavedWindow(t *testing.T) {
	dir := t.TempDir()
	s := SavedAt{Path: filepath.Join(dir, "window.json")}
	if v, err := s.LoadWindow(); err != nil || v.BootID != "" || !v.DrainBy.IsZero() {
		t.Errorf("no file reads %+v, %v", v, err)
	}
	local := time.Date(2026, 12, 8, 5, 0, 0, 0, time.FixedZone("plus1", 3600))
	if err := s.SaveWindow(Saved{BootID: "boot-1", DrainBy: local}); err != nil {
		t.Fatal(err)
	}
	v, err := s.LoadWindow()
	if err != nil || v.BootID != "boot-1" || !v.DrainBy.Equal(at(8, 4, 0, 0)) ||
		v.DrainBy.Location() != time.UTC {
		t.Errorf("the saved window reads %+v, %v", v, err)
	}
	// a link where the window goes is replaced by the rename and refused on a read
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte(`{"boot_id": "boot-9"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(s.Path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, s.Path); err != nil {
		t.Fatal(err)
	}
	if v, err := s.LoadWindow(); err == nil {
		t.Errorf("a linked window reads %+v", v)
	}
	if err := s.SaveWindow(Saved{BootID: "boot-2"}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(target); string(b) != `{"boot_id": "boot-9"}` {
		t.Errorf("the write went through the link: %q", b)
	}
	if v, err := s.LoadWindow(); err != nil || v.BootID != "boot-2" || !v.DrainBy.IsZero() {
		t.Errorf("the rewritten window reads %+v, %v", v, err)
	}
	if err := os.WriteFile(s.Path, []byte("tuesday"), 0o600); err != nil {
		t.Fatal(err)
	}
	if v, err := s.LoadWindow(); err == nil {
		t.Errorf("a window that is no JSON reads %+v", v)
	}
	leftovers(t, dir)
	if got := HostSaved(); got.Path != "/run/bugnet-host/window.json" {
		t.Errorf("HostSaved = %+v", got)
	}
}

func TestWritesDropOldTemps(t *testing.T) {
	f := files(t)
	old := filepath.Join(f.ReleaseDir(), "."+ReleaseFile+".tmp-crashed")
	young := filepath.Join(f.ReleaseDir(), "."+ReleaseFile+".tmp-writing")
	other := filepath.Join(f.Dir, "."+SecurityFile+".tmp-crashed")
	long := time.Now().Add(-2 * time.Hour)
	for _, p := range []string{old, young, other} {
		if err := os.WriteFile(p, []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{old, other} {
		if err := os.Chtimes(p, long, long); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.WriteRelease(Release{Latest: "v1.18.1", SeenAt: at(7, 16, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(old); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a crashed write's temp file stays: %v", err)
	}
	// a temp file a write may still hold, and one of another file, are left alone
	for _, p := range []string{young, other} {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("%s is gone: %v", filepath.Base(p), err)
		}
	}
}

// TestReleaseLivesInItsOwnFolder writes fc-release.json in the folder fcwatch alone may write
func TestReleaseLivesInItsOwnFolder(t *testing.T) {
	f := files(t)
	if got := f.ReleaseDir(); got != filepath.Join(f.Dir, "release") {
		t.Errorf("the release folder is %s", got)
	}
	if err := f.WriteRelease(Release{Latest: "v1.18.1", SeenAt: at(7, 16, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(f.ReleaseDir(), ReleaseFile)); err != nil {
		t.Errorf("the release is not in its folder: %v", err)
	}
	if es, _ := os.ReadDir(f.Dir); len(es) != 1 || es[0].Name() != "release" {
		t.Errorf("the state folder holds %v, want the release folder alone", es)
	}
	// fcwatch never makes its folder, which its unit binds in, so a missing one fails the write
	g := Files{Dir: t.TempDir()}
	if err := g.WriteRelease(Release{Latest: "v1.18.1", SeenAt: at(7, 16, 0, 0)}); err == nil {
		t.Error("a write with no release folder made one")
	}
	if es, _ := os.ReadDir(g.Dir); len(es) != 0 {
		t.Errorf("a failed write left %v", es)
	}
}

// TestSavedCordons reads back what was saved, a missing file as none and a bad one as an error
func TestSavedCordons(t *testing.T) {
	s := CordonsAt{Path: filepath.Join(t.TempDir(), CordonsName)}
	if v, err := s.LoadCordons(); err != nil || v.Operator != "" || v.Escape ||
		len(v.Escapes) != 0 {
		t.Fatalf("a missing file reads %+v, %v, want none", v, err)
	}
	want := Cordons{Operator: "disk swap", Escape: true,
		Escapes: []string{"escape suspected: VM vm-0123456789abcdef0123: peer pid 9"}}
	if err := s.SaveCordons(want); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadCordons()
	if err != nil || got.Operator != want.Operator || !got.Escape ||
		strings.Join(got.Escapes, "|") != strings.Join(want.Escapes, "|") {
		t.Errorf("the saved cordons read %+v, %v, want %+v", got, err, want)
	}
	if err := os.WriteFile(s.Path, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LoadCordons(); err == nil {
		t.Error("a file that does not parse reads with no error")
	}
}
