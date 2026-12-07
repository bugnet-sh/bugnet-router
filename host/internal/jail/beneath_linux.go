package jail

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// OpenBeneath opens rel under root by openat2, a symlink fails with ELOOP, a way out with EXDEV
func OpenBeneath(root *os.File, rel string, flags int) (*os.File, error) {
	how := unix.OpenHow{
		Flags:   uint64(flags) | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	}
	// O_TMPFILE holds the O_DIRECTORY bit, so only all of its bits ask for a mode
	if flags&unix.O_CREAT != 0 || flags&unix.O_TMPFILE == unix.O_TMPFILE {
		how.Mode = 0o600
	}
	for range 10 {
		fd, err := unix.Openat2(int(root.Fd()), rel, &how)
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return nil, &os.PathError{Op: "openat2", Path: filepath.Join(root.Name(), rel),
				Err: err}
		}
		return os.NewFile(uintptr(fd), filepath.Join(root.Name(), rel)), nil
	}
	return nil, &os.PathError{Op: "openat2", Path: filepath.Join(root.Name(), rel),
		Err: unix.EAGAIN}
}
