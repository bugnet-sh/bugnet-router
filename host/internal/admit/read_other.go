//go:build !linux

package admit

import "errors"

// ReadHost fails off Linux, which alone has /proc/meminfo and /proc/pressure/cpu
func ReadHost() (Reading, error) {
	return Reading{}, errors.New("host readings need Linux")
}
