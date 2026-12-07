//go:build !linux

package disk

import (
	"errors"
	"fmt"
	"os"
)

var errLinux = errors.New("thin pools need Linux")

// noDM fails every call off Linux, which alone has device-mapper
type noDM struct{}

func systemDM() dmOps {
	return noDM{}
}

func (noDM) create(string, string) error              { return errLinux }
func (noDM) remove(string) error                      { return errLinux }
func (noDM) message(string, string) error             { return errLinux }
func (noDM) suspend(string) error                     { return errLinux }
func (noDM) resume(string) error                      { return errLinux }
func (noDM) exists(string) (bool, error)              { return false, errLinux }
func (noDM) table(string) (string, error)             { return "", errLinux }
func (noDM) status(string) (string, error)            { return "", errLinux }
func (noDM) sectors(string) (int64, error)            { return 0, errLinux }
func (noDM) devNumber(string) (string, error)         { return "", errLinux }
func (noDM) findLoop(string) (string, error)          { return "", errLinux }
func (noDM) attachLoop(string) (string, error)        { return "", errLinux }
func (noDM) detachLoop(string) error                  { return errLinux }
func (noDM) loopBacking(string) (string, bool, error) { return "", false, errLinux }
func (noDM) ioErrors(...string) (int64, error)        { return 0, errLinux }
func (noDM) checkBlank(string) error                  { return errLinux }
func (noDM) zeroHead(string) error                    { return errLinux }
func (noDM) discard(string, int64) error              { return errLinux }

// PreReadMain fails off Linux, which alone has the cache cgroup it runs in
func PreReadMain(_ []string) int {
	fmt.Fprintln(os.Stderr, errLinux)
	return 1
}
