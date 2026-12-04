//go:build !linux

package testvm

import "testing"

// templatesDir fails off Linux, where no testvm template is built
func templatesDir(t *testing.T) string {
	t.Helper()
	t.Skip("testvm templates need Linux")
	return ""
}

// Close has nothing to remove off Linux
func Close() error { return nil }
