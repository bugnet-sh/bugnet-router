//go:build !linux

package cgroup

import (
	"errors"
	"os/exec"
)

var errLinux = errors.New("starting into a cgroup needs Linux")

// Start fails off Linux, which alone has CLONE_INTO_CGROUP
func (g *Group) Start(_ *exec.Cmd) error {
	return errLinux
}

// Run fails off Linux, which alone has CLONE_INTO_CGROUP
func (g *Group) Run(_ *exec.Cmd) error {
	return errLinux
}
