//go:build !linux && !darwin

package ctl

import (
	"errors"
	"net"
)

// peerUID fails, so the socket answers no peer where it cannot tell who calls
func peerUID(*net.UnixConn) (int, error) {
	return -1, errors.New("ctl: no peer credentials on this system")
}
