//go:build !linux

package disk

import "context"

// Run fails off Linux, which alone has /dev/kmsg
func (w *KmsgWatcher) Run(_ context.Context) error {
	return errLinux
}

// DiskNames fails off Linux, which alone has sysfs
func (p *Pool) DiskNames() ([]string, error) {
	return nil, errLinux
}
