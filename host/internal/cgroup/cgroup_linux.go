package cgroup

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// Start starts cmd straight into the group with CLONE_INTO_CGROUP, so it never runs elsewhere
func (g *Group) Start(cmd *exec.Cmd) error {
	fd, err := unix.Open(g.Path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.UseCgroupFD, cmd.SysProcAttr.CgroupFD = true, fd
	return cmd.Start()
}

// Run starts cmd in the group and waits for it
func (g *Group) Run(cmd *exec.Cmd) error {
	if err := g.Start(cmd); err != nil {
		return err
	}
	return cmd.Wait()
}
