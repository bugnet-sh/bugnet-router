//go:build !linux

package relay

import (
	"net"
	"time"
)

// setUserTimeout does nothing where the relay does not run, as only Linux has TCP_USER_TIMEOUT
func setUserTimeout(*net.TCPConn, time.Duration) error {
	return nil
}

// unacked answers nothing queued where the relay does not run, so a stream's gate closes at once
func unacked(*net.TCPConn) (int, error) {
	return 0, nil
}
