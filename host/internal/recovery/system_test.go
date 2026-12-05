package recovery

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// mountinfo is a slice of the server's /proc/self/mountinfo, the jail tmpfs mounted twice
var mountinfo = strings.Join([]string{
	"22 1 8:4 / / rw,relatime shared:1 - ext4 /dev/sda4 rw",
	"31 22 0:26 / /run rw,nosuid,nodev,noexec shared:5 - tmpfs tmpfs rw,size=1634136k,mode=755",
	"480 31 0:50 / /run/bugnet-host/jail rw,nosuid,relatime shared:250 - tmpfs tmpfs " +
		"rw,size=1048576k,mode=711,inode64",
	"481 480 0:51 / /run/bugnet-host/jail rw,nosuid,relatime shared:251 - tmpfs tmpfs " +
		"rw,size=12582912k,mode=711,inode64",
	`490 31 0:52 / /run/a\040b rw,relatime - tmpfs tmpfs rw`,
}, "\n") + "\n"

func TestReadMountInfo(t *testing.T) {
	m, err := parseMountInfo(strings.NewReader(mountinfo), "/run/bugnet-host/jail")
	if err != nil {
		t.Fatal(err)
	}
	if m.FSType != "tmpfs" {
		t.Errorf("the jail mount is %s", m.FSType)
	}
	// the mount on top is the one a path reaches, its own options and its filesystem's alike
	for _, o := range []string{"nosuid", "relatime", "size=12582912k", "mode=711"} {
		if !slices.Contains(m.Options, o) {
			t.Errorf("the jail mount's options %v lack %s", m.Options, o)
		}
	}
	if slices.Contains(m.Options, "size=1048576k") {
		t.Errorf("the options %v are the hidden mount's", m.Options)
	}
	if m, err := parseMountInfo(strings.NewReader(mountinfo), "/run/a b"); err != nil ||
		m.FSType != "tmpfs" {
		t.Errorf("an escaped mount point reads %+v, %v", m, err)
	}
	if _, err := parseMountInfo(strings.NewReader(mountinfo), "/run/bugnet-host"); err == nil {
		t.Error("a folder with nothing mounted on it read as a mount")
	}
}

func TestParseSynced(t *testing.T) {
	for in, want := range map[string]bool{"yes\n": true, "no\n": false} {
		if got, err := parseSynced(in); err != nil || got != want {
			t.Errorf("%q reads %v, %v", in, got, err)
		}
	}
	if _, err := parseSynced("maybe\n"); err == nil {
		t.Error("an answer that is neither yes nor no read as one")
	}
}

func TestSystemPartsLists(t *testing.T) {
	dir := t.TempDir()
	p := SystemParts{VMSlice: filepath.Join(dir, "slice"), NetnsDir: filepath.Join(dir, "netns"),
		JailDir: filepath.Join(dir, "jail"), HelpersCgroup: filepath.Join(dir, "helpers")}
	// every folder missing lists nothing and fails nothing
	for name, list := range map[string]func() ([]string, error){"scopes": p.Scopes,
		"netns": p.Netns, "jails": p.Jails, "helpers": p.Helpers} {
		if got, err := list(); err != nil || len(got) != 0 {
			t.Errorf("%s of missing folders read %v, %v", name, got, err)
		}
	}
	for _, d := range []string{"slice/bugnet-vm-bn1-0000000a.scope", "slice/cgroup.procs.d",
		"jail/bn1-0000000a", "helpers/helper-201001-00", "helpers/cache"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"slice/cgroup.procs", "netns/bn1", "jail/stray-file"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, f)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, c := range map[string]struct {
		list func() ([]string, error)
		want []string
	}{
		"scopes":  {p.Scopes, []string{"bugnet-vm-bn1-0000000a.scope"}},
		"netns":   {p.Netns, []string{"bn1"}},
		"jails":   {p.Jails, []string{"bn1-0000000a"}},
		"helpers": {p.Helpers, []string{filepath.Join(dir, "helpers/helper-201001-00")}},
	} {
		if got, err := c.list(); err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s read %v, %v, want %v", name, got, err, c.want)
		}
	}
	if got := NewParts(prodConfig(t), "/sys/fs/cgroup/h").VMSlice; got !=
		filepath.Join(cgroup.Root, "bugnet.slice", cgroup.VMSlice) {
		t.Errorf("the VM slice is %s", got)
	}
}
