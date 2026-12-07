//go:build !linux

package images

import (
	"errors"
	"io/fs"
	"os"
)

// renameNoReplace checks dst then moves src there, two steps off Linux, where only tests run
func renameNoReplace(src, dst string) error {
	if _, err := os.Lstat(dst); !errors.Is(err, fs.ErrNotExist) {
		return fs.ErrExist
	}
	return os.Rename(src, dst)
}
