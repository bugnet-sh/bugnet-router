//go:build !linux

package jail

import (
	"context"
	"errors"
	"net"
	"os"
)

var errLinux = errors.New("jail paths and peer checks need Linux")

// OpenBeneath fails off Linux, which alone has openat2
func OpenBeneath(_ *os.File, _ string, _ int) (*os.File, error) {
	return nil, errLinux
}

// PeerPID fails off Linux, which alone has SO_PEERCRED
func PeerPID(_ *net.UnixConn) (int, error) {
	return 0, errLinux
}

// Connect fails off Linux, which alone has openat2 and SO_PEERCRED
func Connect(_ context.Context, _ *os.File, _ string, _ int) (*net.UnixConn, error) {
	return nil, errLinux
}

// MakeNode fails off Linux
func MakeNode(_ *os.File, _ string, _ uint32, _ uint64, _ int) error {
	return errLinux
}

// BlockDev fails off Linux
func BlockDev(_ string) (uint64, error) {
	return 0, errLinux
}

// Bind fails off Linux, which alone has the mount calls
func Bind(_ *os.File, _, _ string, _ bool) error {
	return errLinux
}

// Unbind fails off Linux, which alone has the mount calls
func Unbind(_ *os.File, _ string) error {
	return errLinux
}
