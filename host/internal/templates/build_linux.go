package templates

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
)

// page is the unit a zero page is dug out of the memory file in
const page = 4096

// systemFiles is the host's own jail binds, ownership and hole punching
type systemFiles struct{}

func (systemFiles) Bind(dir *os.File, rel, src string, rw bool) error {
	return jail.Bind(dir, rel, src, rw)
}

func (systemFiles) Unbind(dir *os.File, rel string) error { return jail.Unbind(dir, rel) }

func (systemFiles) Dig(path string) (int64, error) { return dig(path) }

func (systemFiles) Chown(path string, uid int) error { return os.Lchown(path, uid, uid) }

// dig punches every all-zero page out of a file and answers the bytes it still holds
func dig(path string) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	buf, zero := make([]byte, 1<<20), make([]byte, page)
	for off := int64(0); ; off += int64(len(buf)) {
		n, rerr := f.ReadAt(buf, off)
		for p := 0; p < n; p += page {
			chunk := buf[p:min(p+page, n)]
			if !bytes.Equal(chunk, zero[:len(chunk)]) {
				continue
			}
			if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|
				unix.FALLOC_FL_KEEP_SIZE, off+int64(p), int64(len(chunk))); err != nil {
				return 0, fmt.Errorf("templates: dig %s: %w", path, err)
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, rerr
		}
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	return st.Blocks * 512, nil
}
