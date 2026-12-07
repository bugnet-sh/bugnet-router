//go:build !linux

package helper

// closeInherited has nothing to do off Linux, where the filter fails the helper anyway
func closeInherited() error { return nil }
