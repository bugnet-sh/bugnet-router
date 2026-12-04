//go:build !linux || !amd64

package helper

import "errors"

// harden fails where the filter is not built, so no helper runs without it
func harden() error {
	return errors.New("helper: the seccomp filter is built for linux/amd64 alone")
}
