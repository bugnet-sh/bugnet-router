package helper

import (
	"fmt"
	"strconv"

	"golang.org/x/sys/unix"
)

// coreFD is the last descriptor a helper inherits on purpose, the core's socket
const coreFD = 4

// runtimeFD says whether a descriptor's link is one the Go poller made, an epoll or its eventfd
func runtimeFD(link string) bool {
	return link == "anon_inode:[eventpoll]" || link == "anon_inode:[eventfd]"
}

// closeInherited closes every descriptor above coreFD but the poller's, by raw calls alone
func closeInherited() error {
	dir, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("helper: open /proc/self/fd: %w", err)
	}
	defer func() { _ = unix.Close(dir) }()
	var fds []int
	buf := make([]byte, 4096)
	for {
		n, err := unix.Getdents(dir, buf)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return fmt.Errorf("helper: read /proc/self/fd: %w", err)
		}
		if n <= 0 {
			break
		}
		_, _, names := unix.ParseDirent(buf[:n], -1, nil)
		for _, name := range names {
			if fd, err := strconv.Atoi(name); err == nil && fd > coreFD && fd != dir {
				fds = append(fds, fd)
			}
		}
	}
	link := make([]byte, 64)
	for _, fd := range fds {
		n, err := unix.Readlinkat(dir, strconv.Itoa(fd), link)
		if err == nil && runtimeFD(string(link[:n])) {
			continue
		}
		if err := unix.Close(fd); err != nil && err != unix.EBADF {
			return fmt.Errorf("helper: close inherited fd %d: %w", fd, err)
		}
	}
	return nil
}
