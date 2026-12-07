//go:build !linux

package waiter

import (
	"errors"
	"fmt"
	"os"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// Spawn fails off Linux, which alone has systemd scopes and subreapers
func Spawn(_ string, _ cgroup.Scope, _ []string, _, _ *os.File, _ int) (int, error) {
	return 0, errors.New("the waiter needs Linux")
}

// Tail fails off Linux, where no waiter writes
func Tail(_ *os.File) string {
	return ""
}

// Main fails off Linux, which alone has systemd scopes and subreapers
func Main(_ []string) int {
	fmt.Fprintln(os.Stderr, "waiter: needs Linux")
	return 1
}
