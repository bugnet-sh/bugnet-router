package disk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The tools the pool runs, each from Ubuntu's own packages
const (
	dmsetup = "/usr/sbin/dmsetup"
	losetup = "/usr/sbin/losetup"
	blkid   = "/usr/sbin/blkid"
)

// The sysfs folders the pool reads, variables so tests can point them elsewhere
var (
	sysBlock      = "/sys/block"
	sysClassBlock = "/sys/class/block"
)

// toolWait bounds one run of dmsetup, losetup or blkid
const toolWait = time.Minute

var loopRE = regexp.MustCompile(`^loop[0-9]+$`)

// sysDM is device-mapper through dmsetup, the loop driver through losetup and sysfs
type sysDM struct{}

func systemDM() dmOps {
	return sysDM{}
}

// tool runs a command and returns its stdout, an error carries what it printed
func tool(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), toolWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(errOut.String())
		return "", fmt.Errorf("%s %s: %w: %s", filepath.Base(name), strings.Join(args, " "),
			known(msg, err), msg)
	}
	return strings.TrimSpace(out.String()), nil
}

// known maps what device-mapper printed to the errors the pool acts on
func known(msg string, err error) error {
	switch {
	case strings.Contains(msg, "File exists"):
		return errExists
	case strings.Contains(msg, "No data available"):
		return errNoData
	case strings.Contains(msg, "Device or resource busy"):
		return ErrBusy
	case strings.Contains(msg, "No such device or address"),
		strings.Contains(msg, "Device does not exist"):
		return errNoDevice
	}
	return err
}

func (sysDM) create(name, table string) error {
	_, err := tool(dmsetup, "create", name, "--table", table)
	return err
}

func (sysDM) remove(name string) error {
	_, err := tool(dmsetup, "remove", name)
	if errors.Is(err, errNoDevice) {
		return nil
	}
	return err
}

func (sysDM) message(pool, msg string) error {
	_, err := tool(dmsetup, "message", pool, "0", msg)
	return err
}

func (sysDM) suspend(name string) error {
	_, err := tool(dmsetup, "suspend", name)
	return err
}

func (sysDM) resume(name string) error {
	_, err := tool(dmsetup, "resume", name)
	return err
}

func (sysDM) exists(name string) (bool, error) {
	_, err := tool(dmsetup, "info", "-c", "--noheadings", "-o", "name", name)
	if errors.Is(err, errNoDevice) {
		return false, nil
	}
	return err == nil, err
}

func (sysDM) table(name string) (string, error) {
	return tool(dmsetup, "table", name)
}

func (sysDM) status(name string) (string, error) {
	return tool(dmsetup, "status", name)
}

// blockName resolves a device path to its kernel name, refusing anything not a block device
func blockName(dev string) (string, error) {
	resolved, err := filepath.EvalSymlinks(dev)
	if err != nil {
		return "", err
	}
	fi, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if fi.Mode()&fs.ModeDevice == 0 || fi.Mode()&fs.ModeCharDevice != 0 {
		return "", fmt.Errorf("disk: %s is not a block device", dev)
	}
	return filepath.Base(resolved), nil
}

func readSys(path string) (string, error) {
	b, err := os.ReadFile(path)
	return strings.TrimSpace(string(b)), err
}

func (sysDM) sectors(dev string) (int64, error) {
	name, err := blockName(dev)
	if err != nil {
		return 0, err
	}
	s, err := readSys(filepath.Join(sysClassBlock, name, "size"))
	if err != nil {
		return 0, err
	}
	return parseCount(s)
}

func (sysDM) devNumber(dev string) (string, error) {
	var st unix.Stat_t
	if err := unix.Stat(dev, &st); err != nil {
		return "", fmt.Errorf("disk: %s: %w", dev, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return "", fmt.Errorf("disk: %s is not a block device", dev)
	}
	return fmt.Sprintf("%d:%d", unix.Major(st.Rdev), unix.Minor(st.Rdev)), nil
}

// loops lists each bound loop device with its backing file and whether it is read-only
func loops() (map[string]struct {
	file string
	ro   bool
}, error) {
	es, err := os.ReadDir(sysBlock)
	if err != nil {
		return nil, err
	}
	out := map[string]struct {
		file string
		ro   bool
	}{}
	for _, e := range es {
		if !loopRE.MatchString(e.Name()) {
			continue
		}
		file, err := readSys(filepath.Join(sysBlock, e.Name(), "loop", "backing_file"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		ro, err := readSys(filepath.Join(sysBlock, e.Name(), "ro"))
		// a loop device detached since the listing is no loop to find (R28)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out["/dev/"+e.Name()] = struct {
			file string
			ro   bool
		}{file, ro == "1"}
	}
	return out, nil
}

func (sysDM) findLoop(base string) (string, error) {
	ls, err := loops()
	if err != nil {
		return "", err
	}
	for dev, l := range ls {
		if l.file == base && l.ro {
			return dev, nil
		}
	}
	return "", nil
}

func (sysDM) attachLoop(base string) (string, error) {
	return tool(losetup, "--read-only", "--find", "--show", base)
}

func (sysDM) detachLoop(dev string) error {
	_, err := tool(losetup, "--detach", dev)
	return err
}

func (sysDM) loopBacking(dev string) (string, bool, error) {
	name, err := blockName(dev)
	if err != nil {
		return "", false, err
	}
	if !loopRE.MatchString(name) {
		return "", false, fmt.Errorf("disk: %s is not a loop device", dev)
	}
	file, err := readSys(filepath.Join(sysBlock, name, "loop", "backing_file"))
	if err != nil {
		return "", false, fmt.Errorf("disk: %s has no backing file: %w", dev, err)
	}
	ro, err := readSys(filepath.Join(sysBlock, name, "ro"))
	return file, ro == "1", err
}

func (sysDM) checkBlank(dev string) error {
	if _, err := blockName(dev); err != nil {
		return err
	}
	// O_EXCL on a block device fails while a mount, a dm table or md holds it
	fd, err := unix.Open(dev, unix.O_RDONLY|unix.O_EXCL|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("disk: %s is in use: %w", dev, err)
	}
	_ = unix.Close(fd)
	out, err := tool(blkid, "-p", "-o", "export", dev)
	var ee *exec.ExitError
	switch {
	case errors.As(err, &ee) && ee.ExitCode() == 2:
		return nil
	case err != nil:
		return err
	}
	if found := blkidFound(out); found != "" {
		return fmt.Errorf("disk: %s holds data blkid knows, wipe it by hand first: %s", dev, found)
	}
	return nil
}

func (sysDM) zeroHead(dev string) error {
	f, err := os.OpenFile(dev, os.O_WRONLY|unix.O_EXCL, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(make([]byte, zeroSectors*sector), 0)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// discard runs BLKDISCARD, whose truncate of the page cache drops dirty pages without writing them
func (sysDM) discard(dev string, sectors int64) error {
	f, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	rng := [2]uint64{0, uint64(sectors) * sector}
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), unix.BLKDISCARD,
		uintptr(unsafe.Pointer(&rng)))
	if errno != 0 {
		return fmt.Errorf("disk: discard %s: %w", dev, errno)
	}
	return nil
}

// PreReadMain is the preread kind, it reads the data ranges of one file and drops the bytes
func PreReadMain(args []string) int {
	if len(args) != 1 || !cleanAbs(args[0]) {
		fmt.Fprintln(os.Stderr, "usage: bugnet-host preread <absolute file>")
		return 2
	}
	if err := preRead(args[0]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// preRead reads every range SEEK_DATA finds, so the holes of a sparse file stay out of the cache
func preRead(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	fd := int(f.Fd())
	buf := make([]byte, 1<<20)
	for off := int64(0); ; {
		start, err := unix.Seek(fd, off, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("preread %s: %w", path, err)
		}
		end, err := unix.Seek(fd, start, unix.SEEK_HOLE)
		if err != nil {
			return fmt.Errorf("preread %s: %w", path, err)
		}
		for at := start; at < end; {
			n, err := f.ReadAt(buf[:min(int64(len(buf)), end-at)], at)
			at += int64(n)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("preread %s: %w", path, err)
			}
		}
		off = end
	}
}

// Scratch is a pool over loop devices on sparse files, for live tests until the sdb pool exists
type Scratch struct {
	*Pool
}

// scratchRE keeps scratch pools under the udev rule and apart from production volume names
var scratchRE = regexp.MustCompile(`^` + DefaultName + `-t[0-9a-f]{1,16}$`)

// NewScratch makes a pool named name in dir over sparse files of metaBytes and dataBytes
func NewScratch(dir, name string, metaBytes, dataBytes int64) (*Scratch, error) {
	if !cleanAbs(dir) || !scratchRE.MatchString(name) {
		return nil, fmt.Errorf("disk: scratch pool %q in %q", name, dir)
	}
	s := &Scratch{Pool: &Pool{dir: dir, ops: sysDM{}, st: state{Name: name}}}
	devs, err := s.loopFiles(map[string]int64{"meta": metaBytes, "data": dataBytes})
	if err == nil {
		err = InitAt(dir, name, devs["meta"], devs["data"])
	}
	var p *Pool
	if err == nil {
		p, err = Open(dir)
	}
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.Pool = p
	return s, nil
}

// loopFiles makes each sparse file and attaches it as a writable loop device
func (s *Scratch) loopFiles(sizes map[string]int64) (map[string]string, error) {
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return nil, err
	}
	out := map[string]string{}
	for name, n := range sizes {
		path := filepath.Join(s.dir, name)
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return nil, err
		}
		err = f.Truncate(n)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return nil, err
		}
		if out[name], err = tool(losetup, "--find", "--show", path); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Close removes the pool's devices, every loop device over a file in its folder, and the folder
func (s *Scratch) Close() error {
	var errs []error
	out, err := tool(dmsetup, "ls")
	if err != nil && !strings.Contains(err.Error(), "No devices found") {
		errs = append(errs, err)
	}
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Fields(line); len(f) > 0 && strings.HasPrefix(f[0], s.st.Name+"-") {
			errs = append(errs, sysDM{}.remove(f[0]))
		}
	}
	errs = append(errs, sysDM{}.remove(s.st.Name))
	ls, err := loops()
	errs = append(errs, err)
	for dev, l := range ls {
		if strings.HasPrefix(l.file, s.dir+"/") {
			errs = append(errs, sysDM{}.detachLoop(dev))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	return os.RemoveAll(s.dir)
}
