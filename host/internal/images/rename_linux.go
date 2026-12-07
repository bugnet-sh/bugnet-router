package images

import "golang.org/x/sys/unix"

// renameNoReplace moves a folder to dst in one step, failing while anything is at dst
func renameNoReplace(src, dst string) error {
	return unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dst, unix.RENAME_NOREPLACE)
}
