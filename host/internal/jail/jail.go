// Package jail builds the jailer's command line and opens jail paths a VM's uid cannot redirect
// A jail folder belongs to its VM's uid, so the core only works relative to a handle on it (3.1)
package jail

import (
	"errors"
	"fmt"
	"net"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// NetNSDir is where ip netns keeps the named network namespaces the jailer joins
const NetNSDir = "/var/run/netns"

// The sockets Firecracker serves at the root of its jail
const (
	APISocket   = "api.sock"
	VsockSocket = "v.sock"
)

// ErrPeerMismatch is a socket in a jail held by another process than the record's VMM
var ErrPeerMismatch = errors.New("the socket's peer is not the VM's VMM")

// Spec is one VM's jail, NetNS a name in NetNSDir, ParentCgroup a path under the cgroup root
type Spec struct {
	ID                                        string
	UID, GID                                  int
	ChrootBase, NetNS, ParentCgroup, ExecFile string
}

// idRE is the jailer's own rule for an id, letters, digits and hyphens, at most 64
var (
	idRE    = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)
	netnsRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$`)
)

// JailerArgs is the jailer's argv after its own path, Firecracker's default seccomp left on
func JailerArgs(s Spec) []string {
	return []string{
		"--id", s.ID,
		"--exec-file", s.ExecFile,
		"--uid", strconv.Itoa(s.UID),
		"--gid", strconv.Itoa(s.GID),
		"--chroot-base-dir", s.ChrootBase,
		"--netns", path.Join(NetNSDir, s.NetNS),
		"--cgroup-version", "2",
		"--parent-cgroup", s.ParentCgroup,
		"--new-pid-ns",
		"--daemonize",
		"--", "--api-sock", "/" + APISocket,
	}
}

// Check refuses a spec the jailer would read another way than meant, or that keeps root
func (s Spec) Check() error {
	if !idRE.MatchString(s.ID) {
		return fmt.Errorf("jail id %q is not 1 to 64 letters, digits and hyphens", s.ID)
	}
	if s.UID <= 0 || s.GID <= 0 {
		return fmt.Errorf("jail %s runs as uid %d gid %d, never root", s.ID, s.UID, s.GID)
	}
	for _, p := range []string{s.ChrootBase, s.ExecFile} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("jail %s path %q is not clean and absolute", s.ID, p)
		}
	}
	if !netnsRE.MatchString(s.NetNS) {
		return fmt.Errorf("jail %s netns %q is not a namespace name", s.ID, s.NetNS)
	}
	if s.ParentCgroup == "" || path.IsAbs(s.ParentCgroup) ||
		path.Clean(s.ParentCgroup) != s.ParentCgroup || strings.HasPrefix(s.ParentCgroup, "..") {
		return fmt.Errorf("jail %s cgroup %q is not a clean path under the cgroup root", s.ID,
			s.ParentCgroup)
	}
	return nil
}

// Root is the jail's root folder, where the jailer puts Firecracker and its sockets
func (s Spec) Root() string {
	return filepath.Join(s.ChrootBase, filepath.Base(s.ExecFile), s.ID, "root")
}

// PIDFile is the jailer's pid file, relative to Root, written once Firecracker runs
func (s Spec) PIDFile() string {
	return filepath.Base(s.ExecFile) + ".pid"
}

// CheckPeer fails with ErrPeerMismatch unless the socket's peer is the process want
func CheckPeer(c *net.UnixConn, want int) error {
	got, err := PeerPID(c)
	if err != nil {
		return err
	}
	if want <= 0 || got != want {
		return fmt.Errorf("%w: peer pid %d, record pid %d", ErrPeerMismatch, got, want)
	}
	return nil
}
