package images

import (
	"golang.org/x/sys/unix"
)

// unixStat is what the tests read of a file, its names and its blocks of 512 bytes
type unixStat struct {
	nlink  uint64
	blocks int64
}

func statOf(path string, st *unixStat) error {
	var s unix.Stat_t
	if err := unix.Stat(path, &s); err != nil {
		return err
	}
	st.nlink, st.blocks = uint64(s.Nlink), s.Blocks
	return nil
}

func mkfifo(path string) error { return unix.Mkfifo(path, 0o600) }
