//go:build !linux

package images

import "os"

// DropCache only checks the file off Linux, whose page cache no cgroup charges
func DropCache(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|noFollow, 0)
	if err != nil {
		return err
	}
	return f.Close()
}
