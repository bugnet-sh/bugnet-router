//go:build !linux

package templates

import (
	"errors"
	"os"
)

// errLinux is a build off Linux, which alone has jails and hole punching
var errLinux = errors.New("templates: builds need Linux")

type systemFiles struct{}

func (systemFiles) Bind(*os.File, string, string, bool) error { return errLinux }
func (systemFiles) Unbind(*os.File, string) error             { return errLinux }
func (systemFiles) Dig(string) (int64, error)                 { return 0, errLinux }
func (systemFiles) Chown(string, int) error                   { return errLinux }
