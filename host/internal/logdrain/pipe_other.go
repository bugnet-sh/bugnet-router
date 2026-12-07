//go:build !linux

package logdrain

import (
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// pollWait is how often a read here looks at its pipe and at whether it was closed
const pollWait = 100

// readPipe polls, as kqueue misses FIFO events here (Go issue 24164), io.EOF once no writer is left
func readPipe(_ *os.File, rc syscall.RawConn, b []byte) (int, error) {
	for {
		var n int
		var rerr error
		err := rc.Control(func(fd uintptr) {
			// The read follows even a poll that timed out, since poll misses a writer leaving
			_, _ = unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}, pollWait)
			n, rerr = unix.Read(int(fd), b)
		})
		switch {
		case err != nil:
			return 0, err
		case rerr == unix.EAGAIN, rerr == unix.EINTR:
			continue
		case rerr == nil && n == 0:
			return 0, io.EOF
		}
		return max(n, 0), rerr
	}
}
