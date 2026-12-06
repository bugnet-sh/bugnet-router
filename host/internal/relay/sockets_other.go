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
