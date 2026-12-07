package jail

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// Connect dials the socket rel under root by openat2, never a symlink, kept only if pid holds it
func Connect(ctx context.Context, root *os.File, rel string, pid int) (*net.UnixConn, error) {
	if pid <= 0 {
		return nil, fmt.Errorf("jail: no VMM pid to check the peer of %s against", rel)
	}
	f, err := OpenBeneath(root, rel, unix.O_PATH)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return nil, &os.PathError{Op: "fstat", Path: f.Name(), Err: err}
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return nil, fmt.Errorf("jail: %s is not a socket", f.Name())
	}
	// The magic link names the inode openat2 found, so connect follows no path a jail can change
	var d net.Dialer
	c, err := d.DialContext(ctx, "unix", "/proc/self/fd/"+strconv.Itoa(int(f.Fd())))
	if err != nil {
		return nil, fmt.Errorf("jail: connect %s: %w", f.Name(), err)
	}
	uc, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		return nil, fmt.Errorf("jail: %s gave a %T", f.Name(), c)
	}
	if err := CheckPeer(uc, pid); err != nil {
		_ = uc.Close()
		return nil, fmt.Errorf("jail: %s: %w", f.Name(), err)
	}
	return uc, nil
}
