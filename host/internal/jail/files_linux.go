package jail

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// leaf refuses a name that is not one entry at the jail's root
func leaf(rel string) error {
	if rel == "" || rel == "." || rel == ".." || strings.ContainsAny(rel, "/\x00") {
		return fmt.Errorf("jail: %q is not a name at the jail's root", rel)
	}
	return nil
}

// MakeNode makes a device node or FIFO at rel in the jail, owned by uid, never over an entry
func MakeNode(dir *os.File, rel string, mode uint32, dev uint64, uid int) error {
	if err := leaf(rel); err != nil {
		return err
	}
	if uid <= 0 {
		return fmt.Errorf("jail: a node for uid %d", uid)
	}
	if err := unix.Mknodat(int(dir.Fd()), rel, mode, int(dev)); err != nil {
		return &os.PathError{Op: "mknodat", Path: rel, Err: err}
	}
	if err := unix.Fchownat(int(dir.Fd()), rel, uid, uid, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		_ = unix.Unlinkat(int(dir.Fd()), rel, 0)
		return &os.PathError{Op: "fchownat", Path: rel, Err: err}
	}
	return nil
}

// BlockDev reads a block device's number, refusing anything that is not a block device
func BlockDev(path string) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return 0, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, fmt.Errorf("jail: %s is not a block device", path)
	}
	return st.Rdev, nil
}

// Bind binds the host file src at rel in the jail, nosuid, nodev, noexec and read-only unless rw
func Bind(dir *os.File, rel, src string, rw bool) error {
	if err := leaf(rel); err != nil {
		return err
	}
	tgt, err := OpenBeneath(dir, rel, unix.O_CREAT|unix.O_EXCL|unix.O_RDONLY)
	if err != nil {
		return err
	}
	defer func() { _ = tgt.Close() }()
	tree, err := unix.OpenTree(unix.AT_FDCWD, src, unix.OPEN_TREE_CLONE|unix.O_CLOEXEC)
	if err != nil {
		return &os.PathError{Op: "open_tree", Path: src, Err: err}
	}
	defer func() { _ = unix.Close(tree) }()
	attr := unix.MountAttr{Attr_set: unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV |
		unix.MOUNT_ATTR_NOEXEC, Propagation: unix.MS_PRIVATE}
	if !rw {
		attr.Attr_set |= unix.MOUNT_ATTR_RDONLY
	}
	if err := unix.MountSetattr(tree, "", unix.AT_EMPTY_PATH, &attr); err != nil {
		return &os.PathError{Op: "mount_setattr", Path: src, Err: err}
	}
	if err := unix.MoveMount(tree, "", int(tgt.Fd()), "",
		unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		return &os.PathError{Op: "move_mount", Path: rel, Err: err}
	}
	return nil
}

// Unbind detaches every bind on rel in the jail and removes it, a missing rel is no error
func Unbind(dir *os.File, rel string) error {
	if err := leaf(rel); err != nil {
		return err
	}
	for range 4 {
		f, err := OpenBeneath(dir, rel, unix.O_PATH)
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		if err != nil {
			return err
		}
		err = unix.Unmount("/proc/self/fd/"+strconv.Itoa(int(f.Fd())), unix.MNT_DETACH)
		_ = f.Close()
		if errors.Is(err, unix.EINVAL) {
			break
		}
		if err != nil {
			return err
		}
	}
	err := unix.Unlinkat(int(dir.Fd()), rel, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}
