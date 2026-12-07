//go:build !linux

package helper

import (
	"context"
	"errors"
)

var errLinux = errors.New("helper: starting a helper needs Linux")

// Start fails off Linux, which alone has credentials, CLONE_INTO_CGROUP and seccomp
func Start(_ context.Context, _ string, _ Spawn) (*Helper, error) {
	return nil, errLinux
}
