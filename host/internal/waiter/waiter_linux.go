package waiter

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

var (
	// readyWait bounds how long Spawn waits for the waiter to start its jailer and drop root
	readyWait = 10 * time.Second
	// pathEnv is the whole environment of the waiter and its jailer
	pathEnv = "PATH=/usr/sbin:/usr/bin:/sbin:/bin"
)

// Spawn starts the waiter as its VM scope's first process and returns once it dropped root
// errFile is the core's per-slot file, which takes what the waiter and its jailer print (R28)
func Spawn(exe string, scope cgroup.Scope, jailerArgv []string, statusFile, errFile *os.File,
	dropUID int) (int, error) {
	if statusFile == nil || errFile == nil {
		return 0, errors.New("the waiter needs the status and error files the core opened")
	}
	argv, err := spawnArgv(exe, scope, jailerArgv, dropUID)
	if err != nil {
		return 0, err
	}
	readyR, readyW, err := os.Pipe()
	if err != nil {
		return 0, err
	}
	defer func() { _ = readyR.Close() }()
	// systemd-run makes the scope under bugnet-vms.slice with its limits and Delegate=yes (R7)
	// errors go to a file, never a pipe whose closing could SIGPIPE the waiter
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = []string{pathEnv}
	cmd.Stderr = errFile
	// the status file the core opened is the waiter's fd 3, the ready pipe its fd 4
	cmd.ExtraFiles = []*os.File{statusFile, readyW}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Start()
	_ = readyW.Close()
	if err != nil {
		return 0, err
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	pid := cmd.Process.Pid
	werr := awaitReady(readyR)
	if werr == nil {
		return pid, nil
	}
	// a waiter that got into the scope ends with all of it, a scope it never entered is left
	var kerr error
	if cgroup.InScope(pid, scope) {
		if kerr = scope.Group().Kill(); kerr != nil {
			kerr = fmt.Errorf("its scope may still run a jailer: %w", kerr)
		}
	}
	_ = cmd.Process.Kill()
	select {
	case <-done:
	case <-time.After(time.Second):
	}
	return 0, errors.Join(fmt.Errorf("waiter of %s: %v: %s", scope.Unit, werr, Tail(errFile)),
		kerr)
}

func awaitReady(r *os.File) error {
	if err := r.SetReadDeadline(time.Now().Add(readyWait)); err != nil {
		return err
	}
	b := make([]byte, 3)
	_, err := io.ReadFull(r, b)
	switch {
	case err == nil && string(b) == "ok\n":
		return nil
	case errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("not ready in %v", readyWait)
	case err != nil:
		return errors.New("it ended before it was ready")
	}
	return fmt.Errorf("it said %q", b)
}

// Tail reads the start of a waiter's error file for an error message, at most 2 KiB
func Tail(f *os.File) string {
	b := make([]byte, 2048)
	n, _ := f.ReadAt(b, 0)
	return strings.TrimSpace(string(b[:max(n, 0)]))
}

// Main is bugnet-host waiter, which reads nothing a guest controls and returns only on a failure
func Main(argv []string) int {
	a, err := parseArgs(argv)
	if err != nil {
		return fail(err)
	}
	for _, fd := range []int{statusFD, readyFD} {
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); err != nil {
			return fail(fmt.Errorf("fd %d is not open", fd))
		}
		// no jailer or VMM ever holds the status file or the pipe, so none forges an end
		unix.CloseOnExec(fd)
	}
	status := os.NewFile(statusFD, "status")
	ready := os.NewFile(readyFD, "ready")
	signal.Ignore(syscall.SIGPIPE, syscall.SIGHUP)
	kill, err := start(a)
	if err != nil {
		return fail(err)
	}
	if _, err := ready.WriteString("ok\n"); err != nil {
		code := fail(fmt.Errorf("the core stopped waiting: %w", err))
		_, _ = kill.WriteString("1")
		return code
	}
	_ = kill.Close()
	_ = ready.Close()
	// the status is written and fsynced once every child is gone
	if err := writeStatus(status, reap()); err != nil {
		fmt.Fprintf(os.Stderr, "waiter: status: %v\n", err)
	}
	_ = status.Close()
	// holding the scope keeps memory.events readable after the VMM ended, until the core kills it
	return hold()
}

func fail(err error) int {
	fmt.Fprintf(os.Stderr, "waiter: %v\n", err)
	return 1
}

// hold keeps the waiter and so its scope alive until the core kills the scope
func hold() int {
	for {
		time.Sleep(time.Hour)
	}
}

func write(path, value string) error {
	if err := os.WriteFile(path, []byte(value), 0o644); err != nil {
		return fmt.Errorf("write %s to %s: %w", value, path, err)
	}
	return nil
}

// start does the root half and returns the scope's cgroup.kill, opened while root to end it all
func start(a args) (*os.File, error) {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return nil, fmt.Errorf("subreaper: %w", err)
	}
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return nil, err
	}
	if cg := strings.TrimSpace(string(b)); cg != "0::/"+a.cgroup {
		return nil, fmt.Errorf("it runs in %q, not in its scope %s", cg, a.cgroup)
	}
	dir := filepath.Join(cgroup.Root, a.cgroup)
	kill, err := os.OpenFile(filepath.Join(dir, "cgroup.kill"), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if err := rootHalf(a, dir); err != nil {
		// the kill ends the waiter too, so the reason is written first
		code := fail(err)
		_, _ = kill.WriteString("1")
		_ = kill.Close()
		return nil, fmt.Errorf("exit %d", code)
	}
	return kill, nil
}

// rootHalf makes the leaves, starts the jailer in the vmm leaf and drops root
func rootHalf(a args, dir string) error {
	for _, leaf := range []string{WaiterLeaf, VMMLeaf} {
		if err := os.Mkdir(filepath.Join(dir, leaf), 0o755); err != nil {
			return err
		}
	}
	// the scope root keeps no process, so its children may use the memory controller
	if err := write(filepath.Join(dir, WaiterLeaf, "cgroup.procs"),
		strconv.Itoa(os.Getpid())); err != nil {
		return err
	}
	if err := write(filepath.Join(dir, "cgroup.subtree_control"), "+memory"); err != nil {
		return err
	}
	// the jailer and Firecracker inherit the VMM's value, the waiter takes -1000 after
	if err := write("/proc/self/oom_score_adj", strconv.Itoa(VMMOOMScoreAdj)); err != nil {
		return err
	}
	if err := startJailer(a.jailer, filepath.Join(dir, VMMLeaf)); err != nil {
		return err
	}
	if err := write("/proc/self/oom_score_adj", "-1000"); err != nil {
		return err
	}
	return drop(a.uid)
}

// startJailer starts the jailer as root straight into the vmm leaf
func startJailer(argv []string, leaf string) error {
	fd, err := unix.Open(leaf, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	null, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer func() { _ = null.Close() }()
	if _, err := syscall.ForkExec(argv[0], argv, &syscall.ProcAttr{
		Env:   []string{pathEnv},
		Files: []uintptr{null.Fd(), uintptr(syscall.Stderr), uintptr(syscall.Stderr)},
		Sys:   &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: fd},
	}); err != nil {
		return fmt.Errorf("start %s: %w", argv[0], err)
	}
	return nil
}

// drop takes every thread to uid and gid with no groups, no capabilities and no new privileges
func drop(uid int) error {
	if err := syscall.Setgroups(nil); err != nil {
		return fmt.Errorf("setgroups: %w", err)
	}
	if err := syscall.Setresgid(uid, uid, uid); err != nil {
		return fmt.Errorf("setresgid: %w", err)
	}
	if err := syscall.Setresuid(uid, uid, uid); err != nil {
		return fmt.Errorf("setresuid: %w", err)
	}
	_, _, e := syscall.AllThreadsSyscall(syscall.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS, 1, 0)
	if e == syscall.ENOTSUP {
		if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			return fmt.Errorf("no_new_privs: %w", err)
		}
	} else if e != 0 {
		return fmt.Errorf("no_new_privs: %w", e)
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps [2]unix.CapUserData
	if err := unix.Capget(&hdr, &caps[0]); err != nil {
		return fmt.Errorf("capget: %w", err)
	}
	for _, c := range caps {
		if c.Effective != 0 || c.Permitted != 0 || c.Inheritable != 0 {
			return errors.New("capabilities remain after the drop")
		}
	}
	if os.Getuid() != uid || os.Geteuid() != uid || os.Getgid() != uid || os.Getegid() != uid {
		return fmt.Errorf("the drop left uid %d gid %d", os.Geteuid(), os.Getegid())
	}
	return nil
}

// reap waits until no child is left and returns the last one it reaped, Firecracker or a jailer
func reap() Status {
	// the jailer forks twice to daemonize, then clones Firecracker, so Firecracker comes last
	var last Status
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return last
		}
		last = Status{PID: pid, At: time.Now().UTC()}
		if ws.Signaled() {
			last.Signaled, last.Signal = true, int(ws.Signal())
		} else {
			last.Code = ws.ExitStatus()
		}
	}
}
