package helper

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"syscall"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"golang.org/x/sys/unix"
)

// Start runs bugnet-host helper as the helper user in its own group, vsock fd 3 and core fd 4
func Start(ctx context.Context, exe string, s Spawn) (*Helper, error) {
	if err := s.check(exe); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("helper: socket pair: %w", err)
	}
	coreFile := os.NewFile(uintptr(fds[0]), "helper-core")
	helperFile := os.NewFile(uintptr(fds[1]), "helper-end")
	defer func() { _ = helperFile.Close() }()
	core, err := net.FileConn(coreFile)
	_ = coreFile.Close()
	if err != nil {
		return nil, fmt.Errorf("helper: the core's end: %w", err)
	}
	h, err := spawn(exe, []string{Kind}, s, helperFile)
	if err != nil {
		_ = core.Close()
		return nil, err
	}
	h.core, h.deadline = core, s.Deadline
	return h, nil
}

// spawn starts exe with args as the helper user in its own group, files 3 and 4 vsock and core
func spawn(exe string, args []string, s Spawn, core *os.File) (*Helper, error) {
	if err := s.check(exe); err != nil {
		return nil, err
	}
	name, err := groupName(s.UID)
	if err != nil {
		return nil, err
	}
	g, err := cgroup.Create(s.Cgroup, name, cgroup.Limits{MemoryMax: MemoryMax,
		PidsMax: PidsMax})
	if err != nil {
		return nil, fmt.Errorf("helper: group: %w", err)
	}
	cmd := &exec.Cmd{
		Path: exe,
		Args: append([]string{exe}, args...),
		// An empty environment, so nothing of the core's reaches the helper
		Env:        []string{},
		Dir:        "/",
		ExtraFiles: []*os.File{s.Vsock, core},
		SysProcAttr: &syscall.SysProcAttr{
			Credential: &syscall.Credential{Uid: uint32(s.UID), Gid: uint32(s.GID)},
			Setsid:     true,
		},
	}
	if err := g.Start(cmd); err != nil {
		_ = g.Remove()
		return nil, fmt.Errorf("helper: start: %w", err)
	}
	h := &Helper{pid: cmd.Process.Pid, cmd: cmd, exited: make(chan struct{}), group: g.Path}
	go func() {
		_ = cmd.Wait()
		close(h.exited)
	}()
	if err := os.WriteFile("/proc/"+strconv.Itoa(h.pid)+"/oom_score_adj",
		[]byte(strconv.Itoa(OOMScoreAdj)), 0); err != nil {
		_ = cmd.Process.Kill()
		<-h.exited
		_ = removeGroup(h.group)
		return nil, fmt.Errorf("helper: oom_score_adj: %w", err)
	}
	return h, nil
}

// groupName names a helper's own group after its uid, random so calls at once never collide
func groupName(uid int) (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "helper-" + strconv.Itoa(uid) + "-" + hex.EncodeToString(b), nil
}
