// Package waiter is bugnet-host waiter, one process per VM that starts its jailer as a subreaper
// Only it can reap Firecracker, so it writes how the VMM ended to a file the core opened (3.11)
package waiter

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// The leaves of a VM's scope, the waiter in one and the jailer and Firecracker in the other
const (
	WaiterLeaf = "waiter"
	VMMLeaf    = "vmm"
)

// VMMCgroup is the jailer's --parent-cgroup for a VM in scope, the scope's vmm leaf
func VMMCgroup(scope cgroup.Scope) string {
	return path.Join(scope.Rel(), VMMLeaf)
}

// VMMOOMScoreAdj is the VMM's oom_score_adj, which the jailer and Firecracker inherit
const VMMOOMScoreAdj = 500

// The waiter's own descriptors, the status file the core opened and the ready pipe
const (
	statusFD = 3
	readyFD  = 4
)

// maxStatus bounds what Read takes from a status file
const maxStatus = 4096

// Status is what the waiter saw when its Firecracker ended, or its jailer when no VMM was left
type Status struct {
	PID      int       `json:"pid"`
	Code     int       `json:"code"`
	Signal   int       `json:"signal"`
	Signaled bool      `json:"signaled"`
	At       time.Time `json:"at"`
}

func (s Status) check() error {
	switch {
	case s.PID <= 0:
		return fmt.Errorf("status names pid %d", s.PID)
	case s.At.IsZero():
		return errors.New("status has no time")
	case s.Signaled && (s.Signal < 1 || s.Signal > 64 || s.Code != 0):
		return fmt.Errorf("status of a signal %d holds code %d", s.Signal, s.Code)
	case !s.Signaled && (s.Signal != 0 || s.Code < 0 || s.Code > 255):
		return fmt.Errorf("status of an exit %d holds signal %d", s.Code, s.Signal)
	}
	return nil
}

// Read reads a status file, false while the VM runs, a missing or empty file never a guess
func Read(path string) (Status, bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return Status{}, false, nil
	}
	if err != nil {
		return Status{}, false, err
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxStatus+1))
	if err != nil {
		return Status{}, false, err
	}
	if len(b) > maxStatus {
		return Status{}, false, fmt.Errorf("%s is larger than %d bytes", path, maxStatus)
	}
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return Status{}, false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var s Status
	if err := dec.Decode(&s); err != nil {
		return Status{}, false, fmt.Errorf("%s: %w", path, err)
	}
	if dec.More() {
		return Status{}, false, fmt.Errorf("%s holds more than one status", path)
	}
	if err := s.check(); err != nil {
		return Status{}, false, fmt.Errorf("%s: %w", path, err)
	}
	return s, true, nil
}

// writeStatus writes s from the file's start, then cuts the rest, so a crash never reads empty
func writeStatus(f *os.File, s Status) error {
	if err := s.check(); err != nil {
		return err
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err := f.WriteAt(b, 0); err != nil {
		return err
	}
	if err := f.Truncate(int64(len(b))); err != nil {
		return err
	}
	return f.Sync()
}

// args is the waiter's command line, -uid N -cgroup <scope path> -- <jailer argv>
type args struct {
	uid    int
	cgroup string
	jailer []string
}

func parseArgs(argv []string) (args, error) {
	var a args
	fs := flag.NewFlagSet("waiter", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.IntVar(&a.uid, "uid", 0, "the uid and gid the waiter drops to")
	fs.StringVar(&a.cgroup, "cgroup", "", "the VM's scope under the cgroup root")
	if err := fs.Parse(argv); err != nil {
		return args{}, err
	}
	a.jailer = fs.Args()
	switch {
	case a.uid <= 0:
		return args{}, fmt.Errorf("-uid %d keeps root", a.uid)
	case a.cgroup == "" || path.IsAbs(a.cgroup) || path.Clean(a.cgroup) != a.cgroup ||
		a.cgroup == ".." || strings.HasPrefix(a.cgroup, "../"):
		return args{}, fmt.Errorf("-cgroup %q is not a clean path under the cgroup root", a.cgroup)
	case len(a.jailer) == 0 || !filepath.IsAbs(a.jailer[0]):
		return args{}, errors.New("no jailer named by an absolute path after --")
	}
	return a, nil
}

// spawnArgv is the waiter's systemd-run argv, refused for a VM without caps or a root waiter
func spawnArgv(exe string, scope cgroup.Scope, jailerArgv []string, dropUID int) ([]string,
	error) {
	l := scope.Limits
	switch {
	case !filepath.IsAbs(exe):
		return nil, fmt.Errorf("waiter exe %q is not absolute", exe)
	case dropUID <= 0:
		return nil, fmt.Errorf("waiter uid %d keeps root", dropUID)
	case len(jailerArgv) == 0 || !filepath.IsAbs(jailerArgv[0]):
		return nil, errors.New("no jailer named by an absolute path")
	case l.MemoryMax <= 0 || l.PidsMax <= 0 || l.CPUQuota <= 0:
		return nil, fmt.Errorf("scope %s caps no memory, pids or cpu", scope.Unit)
	}
	argv := []string{exe, "waiter", "-uid", strconv.Itoa(dropUID), "-cgroup", scope.Rel(), "--"}
	return scope.Command(append(argv, jailerArgv...))
}
