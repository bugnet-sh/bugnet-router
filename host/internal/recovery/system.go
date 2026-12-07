package recovery

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// The production parts of Deps, each a thin face over the host as the core leaves it

var (
	_ Core    = (*core.Core)(nil)
	_ Pool    = (*disk.Pool)(nil)
	_ Cgroups = SystemCgroups{}
	_ Parts   = SystemParts{}
)

// SystemCgroups is core.SystemCgroups with what recovery reads and removes besides
type SystemCgroups struct{ core.SystemCgroups }

// Populated reads the scope's cgroup.events, a gone scope holding nothing
func (SystemCgroups) Populated(s cgroup.Scope) (bool, error) { return s.Group().Populated() }

// RemoveGroup ends what runs in a plain group through cgroup.kill, then removes it
func (SystemCgroups) RemoveGroup(path string) error {
	g := &cgroup.Group{Path: path}
	if err := g.Kill(); err != nil {
		return err
	}
	return g.Remove()
}

// SystemParts lists the parts under the VM slice, the netns folder and the jail tmpfs
type SystemParts struct {
	VMSlice, NetnsDir, JailDir, HelpersCgroup string
}

// NewParts names the folders host.toml and the core use, helpers the helpers' parent group
func NewParts(cfg hostcfg.Config, helpers string) SystemParts {
	return SystemParts{VMSlice: filepath.Dir(cgroup.VMScope("x", cgroup.Limits{}).Group().Path),
		NetnsDir: "/run/netns", JailDir: cfg.Firecracker.JailDir, HelpersCgroup: helpers}
}

// names lists a folder's entries that keep, a missing folder holding none
func names(dir string, keep func(fs.DirEntry) bool) ([]string, error) {
	if dir == "" {
		return nil, nil
	}
	es, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range es {
		if keep(e) {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// Scopes names the scope units in the VM slice
func (p SystemParts) Scopes() ([]string, error) {
	return names(p.VMSlice, func(e fs.DirEntry) bool {
		return e.IsDir() && strings.HasSuffix(e.Name(), ".scope")
	})
}

// Netns names the named network namespaces
func (p SystemParts) Netns() ([]string, error) {
	return names(p.NetnsDir, func(fs.DirEntry) bool { return true })
}

// Jails names the folders in the jail tmpfs
func (p SystemParts) Jails() ([]string, error) {
	return names(p.JailDir, func(e fs.DirEntry) bool { return e.IsDir() })
}

// Helpers lists the helper groups' paths, which no call holds before the core runs
func (p SystemParts) Helpers() ([]string, error) {
	got, err := names(p.HelpersCgroup, func(e fs.DirEntry) bool {
		return e.IsDir() && strings.HasPrefix(e.Name(), "helper-")
	})
	for i, n := range got {
		got[i] = filepath.Join(p.HelpersCgroup, n)
	}
	return got, err
}

// ReadMount reads the mount at target from /proc/self/mountinfo
func ReadMount(target string) (Mount, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return Mount{}, err
	}
	defer func() { _ = f.Close() }()
	return parseMountInfo(f, target)
}

// parseMountInfo finds the last mount at target, the one on top, with both lists of options
func parseMountInfo(r io.Reader, target string) (Mount, error) {
	var out Mount
	found := false
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 64<<10), 1<<20)
	for s.Scan() {
		f := strings.Fields(s.Text())
		sep := -1
		for i := 6; i < len(f); i++ {
			if f[i] == "-" {
				sep = i
				break
			}
		}
		if len(f) < 10 || sep < 0 || sep+3 >= len(f) || unescape(f[4]) != target {
			continue
		}
		opts := strings.Split(f[5], ",")
		out = Mount{FSType: f[sep+1], Options: append(opts, strings.Split(f[sep+3], ",")...)}
		found = true
	}
	if err := s.Err(); err != nil {
		return Mount{}, err
	}
	if !found {
		return Mount{}, fmt.Errorf("nothing is mounted at %s", target)
	}
	return out, nil
}

// unescape undoes mountinfo's octal escapes of a space, a tab, a newline and a backslash
func unescape(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// timedatectl reads systemd's view of the clock, chrony's sync among it
var timedatectl = "/usr/bin/timedatectl"

// ClockSynced reads timedatectl's NTPSynchronized, yes once chrony synced the clock (3.12)
func ClockSynced() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, timedatectl, "show", "-p", "NTPSynchronized",
		"--value").Output()
	if err != nil {
		return false, fmt.Errorf("timedatectl: %w", err)
	}
	return parseSynced(string(out))
}

// parseSynced reads timedatectl's yes or no
func parseSynced(s string) (bool, error) {
	switch strings.TrimSpace(s) {
	case "yes":
		return true, nil
	case "no":
		return false, nil
	}
	return false, fmt.Errorf("timedatectl reads %q for NTPSynchronized", strings.TrimSpace(s))
}
