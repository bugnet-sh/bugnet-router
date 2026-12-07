package logdrain

import (
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// readPipe reads what a pipe holds, waiting while it has no writer yet, io.EOF once its writer left
func readPipe(_ *os.File, rc syscall.RawConn, b []byte) (int, error) {
	var n int
	var rerr error
	err := rc.Read(func(fd uintptr) bool {
		for {
			n, rerr = unix.Read(int(fd), b)
			if rerr != unix.EINTR {
				break
			}
		}
		switch {
		case rerr == unix.EAGAIN:
			return false
		case rerr == nil && n == 0:
			// A pipe with no writer reads empty both before its first writer and after the last
			if !hungUp(int(fd)) {
				return false
			}
			rerr = io.EOF
		}
		return true
	})
	if err != nil {
		return 0, err
	}
	return max(n, 0), rerr
}

// hungUp says whether a writer came and left, which Linux reports as POLLHUP from then on only
func hungUp(fd int) bool {
	p := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(p, 0)
	return err == nil && n == 1 && p[0].Revents&unix.POLLHUP != 0
}
