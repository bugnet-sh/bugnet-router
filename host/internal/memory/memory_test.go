package memory

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

func TestWayOf(t *testing.T) {
	if WayOf(true) != Shared || Shared != "S" {
		t.Errorf("WayOf(true) is %q, want S", WayOf(true))
	}
	if WayOf(false) != Private || Private != "C" {
		t.Errorf("WayOf(false) is %q, want C", WayOf(false))
	}
}

func TestPrepareRefuses(t *testing.T) {
	dir := t.TempDir()
	jailDir, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jailDir.Close() }()
	good := Template{ID: "2026.12.1/2x2", Dir: "/var/lib/bugnet-host/templates/2026.12.1/2x2",
		NonZeroBytes: 64 << 20}
	vm := &cgroup.Group{Path: "/sys/fs/cgroup/bugnet.slice/bugnet-vms.slice/x.scope/vmm"}
	for name, tc := range map[string]struct {
		w    Way
		t    Template
		jail *os.File
		vm   *cgroup.Group
	}{
		"unknown way":        {Way("A"), good, jailDir, vm},
		"empty way":          {Way(""), good, jailDir, vm},
		"relative dir":       {Shared, Template{Dir: "templates/x", NonZeroBytes: 1}, jailDir, vm},
		"unclean dir":        {Shared, Template{Dir: "/var/../x", NonZeroBytes: 1}, jailDir, vm},
		"negative non-zero":  {Private, Template{Dir: good.Dir, NonZeroBytes: -1}, jailDir, vm},
		"no jail":            {Shared, good, nil, vm},
		"private, no cgroup": {Private, good, jailDir, nil},
	} {
		if _, err := Prepare(tc.w, tc.t, tc.jail, tc.vm); err == nil {
			t.Errorf("%s: Prepare passed", name)
		}
	}
}

func TestChargeMiB(t *testing.T) {
	for _, tc := range []struct {
		w               Way
		nonZero, copied int64
		want            int64
	}{
		{Shared, 300 << 20, 0, 0},
		{Private, 64 << 20, 64 << 20, 64},
		{Private, 64<<20 + 1, 0, 65},
		{Private, 10 << 20, 12 << 20, 12},
		{Private, 0, 0, 0},
	} {
		if got := chargeMiB(tc.w, tc.nonZero, tc.copied); got != tc.want {
			t.Errorf("chargeMiB(%s, %d, %d) is %d, want %d", tc.w, tc.nonZero, tc.copied, got,
				tc.want)
		}
	}
}

func TestSweep(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{CopyPrefix + "0123abcd", CopyPrefix + "ffff", MemFile,
		StateFile, "copy-1"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, CopyPrefix+"dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Sweep(dir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, e := range entries {
		left = append(left, e.Name())
	}
	want := []string{CopyPrefix + "dir", "copy-1", MemFile, StateFile}
	slices.Sort(want)
	if !slices.Equal(left, want) {
		t.Errorf("Sweep left %q, want %q", left, want)
	}
	if err := Sweep(filepath.Join(dir, "missing")); err != nil {
		t.Errorf("Sweep of a missing folder: %v", err)
	}
}
