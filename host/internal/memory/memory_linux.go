package memory

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
)

// jailNames are the files Prepare binds at a jail's root
var jailNames = []string{StateFile, MemFile}

// nobody is the uid and gid the copier runs as, it needs no right beyond its two files
const nobody = 65534

// copyTimeout bounds one copy, a few hundred MiB even from a cold disk
const copyTimeout = time.Minute

// bindAttrs makes a bind read-only and inert, and private so it never joins the root's peers
var bindAttrs = unix.MountAttr{
	Attr_set: unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV |
		unix.MOUNT_ATTR_NOEXEC,
	Propagation: unix.MS_PRIVATE,
}

func prepare(w Way, t Template, jailDir *os.File, vm *cgroup.Group) (Prepared, error) {
	fd, err := unix.FcntlInt(jailDir.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return Prepared{}, fmt.Errorf("memory: hold jail %s: %w", jailDir.Name(), err)
	}
	held := os.NewFile(uintptr(fd), jailDir.Name())
	p, err := bindAll(w, t, held, vm)
	if err != nil {
		return Prepared{}, errors.Join(err, held.Close())
	}
	var mu sync.Mutex
	done := false
	p.Cleanup = func() error {
		mu.Lock()
		defer mu.Unlock()
		if done {
			return nil
		}
		if err := Release(held); err != nil {
			return err
		}
		done = true
		return held.Close()
	}
	return p, nil
}

// bindAll binds the state file and the memory file, or the copy of it, and undoes all on error
func bindAll(w Way, t Template, jailDir *os.File, vm *cgroup.Group) (p Prepared, err error) {
	dir, err := openDir(t)
	if err != nil {
		return Prepared{}, err
	}
	defer func() { _ = dir.Close() }()
	srcs := map[string]*os.File{}
	for _, name := range jailNames {
		f, err := openSource(dir, name)
		if err != nil {
			return Prepared{}, fmt.Errorf("memory: template %s: %w", t.ID, err)
		}
		defer func() { _ = f.Close() }()
		srcs[name] = f
	}
	var undo []func() error
	defer func() {
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				err = errors.Join(err, undo[i]())
			}
		}
	}()
	tgts := map[string]*os.File{}
	for _, name := range jailNames {
		f, err := jail.OpenBeneath(jailDir, name, unix.O_CREAT|unix.O_EXCL|unix.O_RDONLY)
		if err != nil {
			return Prepared{}, fmt.Errorf("memory: make %s in the jail: %w", name, err)
		}
		defer func() { _ = f.Close() }()
		undo = append(undo, func() error { return release(jailDir, name) })
		tgts[name] = f
	}
	var copied int64
	if w == Private {
		named, n, err := privateCopy(dir, srcs[MemFile], vm)
		if err != nil {
			return Prepared{}, fmt.Errorf("memory: template %s: %w", t.ID, err)
		}
		// The bind holds the copy, so its name goes at once and the inode with the last mount
		defer func() {
			if uerr := unix.Unlinkat(int(dir.Fd()), named.Name(), 0); uerr != nil {
				err = errors.Join(err, fmt.Errorf("memory: unlink copy %s: %w", named.Name(),
					uerr))
			}
			_ = named.Close()
		}()
		srcs[MemFile], copied = named, n
	}
	for _, name := range jailNames {
		if err := bind(srcs[name], tgts[name]); err != nil {
			return Prepared{}, fmt.Errorf("memory: bind %s into %s: %w", name, jailDir.Name(),
				err)
		}
	}
	return Prepared{MemPath: "/" + MemFile, StatePath: "/" + StateFile,
		ChargeMiB: chargeMiB(w, t.NonZeroBytes, copied)}, nil
}

// openDir opens a template folder that only root can change
func openDir(t Template) (*os.File, error) {
	fd, err := unix.Open(t.Dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("memory: template %s: %w", t.ID, &os.PathError{Op: "open",
			Path: t.Dir, Err: err})
	}
	f := os.NewFile(uintptr(fd), t.Dir)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if st.Uid != 0 || st.Mode&0o022 != 0 {
		return nil, errors.Join(fmt.Errorf("memory: template folder %s is %d mode %o, not "+
			"root's alone", t.Dir, st.Uid, st.Mode&0o7777), f.Close())
	}
	return f, nil
}

// openSource opens a template file root owns and only root may write, which a jail uid may read
func openSource(dir *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: dir.Name() + "/" + name, Err: err}
	}
	f := os.NewFile(uintptr(fd), dir.Name()+"/"+name)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Uid != 0 || st.Mode&0o022 != 0 ||
		st.Mode&0o004 == 0 {
		return nil, errors.Join(fmt.Errorf("%s is %d mode %o, not a root file all may only read",
			f.Name(), st.Uid, st.Mode&0o7777), f.Close())
	}
	return f, nil
}

// privateCopy copies src into a new file of the template's folder, named only until it is bound
func privateCopy(dir, src *os.File, vm *cgroup.Group) (*os.File, int64, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(src.Fd()), &st); err != nil {
		return nil, 0, err
	}
	fd, err := unix.Openat(int(dir.Fd()), ".", unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0o444)
	if err != nil {
		return nil, 0, &os.PathError{Op: "open O_TMPFILE", Path: dir.Name(), Err: err}
	}
	dst := os.NewFile(uintptr(fd), dir.Name()+"/(copy)")
	defer func() { _ = dst.Close() }()
	if err := unix.Ftruncate(fd, st.Size); err != nil {
		return nil, 0, err
	}
	if err := copyIn(vm, src, dst); err != nil {
		return nil, 0, err
	}
	var dt unix.Stat_t
	if err := unix.Fstat(fd, &dt); err != nil {
		return nil, 0, err
	}
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return nil, 0, err
	}
	name := CopyPrefix + hex.EncodeToString(b)
	// A file with no name cannot be bound, so the copy takes one for as long as the bind takes
	if err := unix.Linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd), int(dir.Fd()), name,
		unix.AT_SYMLINK_FOLLOW); err != nil {
		return nil, 0, &os.LinkError{Op: "link", Old: dst.Name(), New: name, Err: err}
	}
	nfd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, errors.Join(err, unix.Unlinkat(int(dir.Fd()), name, 0))
	}
	named := os.NewFile(uintptr(nfd), name)
	var nt unix.Stat_t
	if err := unix.Fstat(nfd, &nt); err != nil || nt.Ino != dt.Ino || nt.Dev != dt.Dev {
		return nil, 0, errors.Join(fmt.Errorf("memory: %s is not the copy", name), err,
			named.Close(), unix.Unlinkat(int(dir.Fd()), name, 0))
	}
	return named, dt.Blocks * 512, nil
}

// capped keeps the first bytes a child writes and drops the rest
type capped struct {
	bytes.Buffer
	max int
}

func (c *capped) Write(p []byte) (int, error) {
	if room := c.max - c.Len(); room > 0 {
		c.Buffer.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// copyIn runs the copier in the VM's cgroup as nobody, so the copy's page cache is the VM's
func copyIn(vm *cgroup.Group, src, dst *os.File) error {
	ctx, cancel := context.WithTimeout(context.Background(), copyTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/proc/self/exe", CopyKind)
	cmd.ExtraFiles = []*os.File{src, dst}
	cmd.Env = []string{}
	out := &capped{max: 2048}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{Uid: nobody, Gid: nobody, Groups: []uint32{}},
		Pdeathsig:  syscall.SIGKILL,
	}
	if err := vm.Run(cmd); err != nil {
		return fmt.Errorf("copy in %s: %w: %q", vm.Path, err, out.String())
	}
	return nil
}

// CopyMain is the memcopy kind, it copies the data of fd 3 into fd 4 at the same offsets
func CopyMain(args []string) int {
	if len(args) != 0 {
		fmt.Fprintln(os.Stderr, "usage: bugnet-host memcopy, template on fd 3, copy on fd 4")
		return 2
	}
	if _, err := copyData(os.NewFile(3, "template"), os.NewFile(4, "copy")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// copyData copies each SEEK_DATA range of src by copy_file_range, so holes stay holes in dst
func copyData(src, dst *os.File) (int64, error) {
	sfd, dfd := int(src.Fd()), int(dst.Fd())
	var st, dt unix.Stat_t
	if err := unix.Fstat(sfd, &st); err != nil {
		return 0, err
	}
	if err := unix.Fstat(dfd, &dt); err != nil {
		return 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || dt.Mode&unix.S_IFMT != unix.S_IFREG ||
		dt.Size != st.Size {
		return 0, fmt.Errorf("memcopy: want two regular files of one size, have %d and %d bytes",
			st.Size, dt.Size)
	}
	var total int64
	for off := int64(0); off < st.Size; {
		start, err := unix.Seek(sfd, off, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			break
		}
		if err != nil {
			return total, fmt.Errorf("memcopy: SEEK_DATA at %d: %w", off, err)
		}
		end, err := unix.Seek(sfd, start, unix.SEEK_HOLE)
		if err != nil {
			return total, fmt.Errorf("memcopy: SEEK_HOLE at %d: %w", start, err)
		}
		for in, out := start, start; in < end; {
			n, err := unix.CopyFileRange(sfd, &in, dfd, &out, int(min(end-in, 1<<30)), 0)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if err != nil {
				return total, fmt.Errorf("memcopy: copy_file_range at %d: %w", in, err)
			}
			if n == 0 {
				return total, fmt.Errorf("memcopy: %w at %d of %d", io.ErrUnexpectedEOF, in, end)
			}
			total += int64(n)
		}
		off = end
	}
	return total, nil
}

// bind mounts src read-only over the target file a jail handle opened, never by a path
func bind(src, tgt *os.File) error {
	tree, err := unix.OpenTree(int(src.Fd()), "",
		unix.OPEN_TREE_CLONE|unix.O_CLOEXEC|unix.AT_EMPTY_PATH)
	if err != nil {
		return fmt.Errorf("open_tree %s: %w", src.Name(), err)
	}
	defer func() { _ = unix.Close(tree) }()
	attrs := bindAttrs
	if err := unix.MountSetattr(tree, "", unix.AT_EMPTY_PATH, &attrs); err != nil {
		return fmt.Errorf("mount_setattr %s: %w", src.Name(), err)
	}
	if err := unix.MoveMount(tree, "", int(tgt.Fd()), "",
		unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		return fmt.Errorf("move_mount onto %s: %w", tgt.Name(), err)
	}
	return nil
}

// Release unmounts and removes what Prepare put at a jail's root, with its Cleanup or without
func Release(jailDir *os.File) error {
	var errs []error
	for _, name := range jailNames {
		errs = append(errs, release(jailDir, name))
	}
	return errors.Join(errs...)
}

// release detaches every mount at rel in the jail, then removes rel itself
func release(jailDir *os.File, rel string) error {
	for range 8 {
		f, err := jail.OpenBeneath(jailDir, rel, unix.O_PATH)
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		// A symlink is never a mount point, so only its name is left to remove
		if errors.Is(err, unix.ELOOP) {
			break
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
			return fmt.Errorf("memory: unmount %s/%s: %w", jailDir.Name(), rel, err)
		}
	}
	err := unix.Unlinkat(int(jailDir.Fd()), rel, 0)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("memory: remove %s/%s: %w", jailDir.Name(), rel, err)
	}
	return nil
}
