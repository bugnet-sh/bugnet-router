package images

import (
	"os"

	"golang.org/x/sys/unix"
)

// DropCache writes the file back and drops its pages, so a reader in the cache group reads it
// The pull and Install read and wrote the base outside that group, which would keep the charge
func DropCache(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|noFollow, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := unix.Fdatasync(int(f.Fd())); err != nil {
		return err
	}
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}
