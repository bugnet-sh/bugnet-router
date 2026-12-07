package core

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// The kinds of node the core makes in a jail and how it opens a pipe's read end
const (
	blockMode    = unix.S_IFBLK | 0o600
	fifoMode     = unix.S_IFIFO | 0o600
	readNonBlock = unix.O_RDONLY | unix.O_NONBLOCK
)

// openDir opens a folder, never through a symlink at its last step
func openDir(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(fd), path), nil
}

// readPID reads the jailer's pid file under the jail's handle
func readPID(dir *os.File, rel string) (int, error) {
	f, err := jail.OpenBeneath(dir, rel, unix.O_RDONLY)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	b := make([]byte, 32)
	n, _ := f.Read(b)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b[:max(n, 0)])))
	if err != nil || pid <= 1 {
		return 0, fmt.Errorf("the jail's pid file reads %q", b[:max(n, 0)])
	}
	return pid, nil
}

// socketAt fails until rel under the jail's handle is a socket
func socketAt(dir *os.File, rel string) error {
	f, err := jail.OpenBeneath(dir, rel, unix.O_PATH)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return fmt.Errorf("%s is not a socket", rel)
	}
	return nil
}

// pidExited closes its channel once pid ends, by polling its pidfd
func pidExited(pid int) (<-chan struct{}, error) {
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return nil, fmt.Errorf("pidfd of %d: %w", pid, err)
	}
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		defer func() { _ = unix.Close(fd) }()
		p := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for {
			_, err := unix.Poll(p, -1)
			if err == unix.EINTR {
				continue
			}
			return
		}
	}()
	return ch, nil
}

// pidStartTime reads field 22 of /proc/<pid>/stat, after the command's closing parenthesis
func pidStartTime(pid int) (uint64, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return 0, fmt.Errorf("/proc/%d/stat reads no command", pid)
	}
	f := strings.Fields(string(b[i+1:]))
	// the fields after the command start at field 3, so field 22 is the 20th of them
	if len(f) < 20 {
		return 0, fmt.Errorf("/proc/%d/stat is short", pid)
	}
	return strconv.ParseUint(f[19], 10, 64)
}

// dialVsock connects to the v.sock of the record's jail beneath jailDir, if its VMM holds it
func dialVsock(ctx context.Context, jailDir string, rec records.Record) (*os.File, error) {
	rel, err := jailRel(jailDir, rec.Jail)
	if err != nil {
		return nil, err
	}
	base, err := openDir(jailDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = base.Close() }()
	// a jail folder belongs to its VM's uid, so no step below the jails folder may be a symlink
	root, err := jail.OpenBeneath(base, rel, unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	c, err := jail.Connect(ctx, root, jail.VsockSocket, rec.PID)
	if err != nil {
		return nil, err
	}
	// the core writes and reads nothing on it, the helper gets the only open copy
	f, err := c.File()
	_ = c.Close()
	return f, err
}
