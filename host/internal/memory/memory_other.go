//go:build !linux

package memory

import (
	"errors"
	"fmt"
	"os"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

var errLinux = errors.New("memory: jails and copies need Linux")

func prepare(_ Way, _ Template, _ *os.File, _ *cgroup.Group) (Prepared, error) {
	return Prepared{}, errLinux
}

// Release fails off Linux, which alone has the mount calls
func Release(_ *os.File) error {
	return errLinux
}

// CopyMain fails off Linux, which alone has copy_file_range
func CopyMain(_ []string) int {
	fmt.Fprintln(os.Stderr, errLinux)
	return 1
}
