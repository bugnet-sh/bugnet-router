//go:build !linux

package core

import (
	"context"
	"errors"
	"os"
	"syscall"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// The kinds of node the core makes in a jail and how it opens a pipe's read end
const (
	blockMode    = syscall.S_IFBLK | 0o600
	fifoMode     = syscall.S_IFIFO | 0o600
	readNonBlock = syscall.O_RDONLY | syscall.O_NONBLOCK
)

var errLinux = errors.New("the core's jails and processes need Linux")

func openDir(string) (*os.File, error)       { return nil, errLinux }
func readPID(*os.File, string) (int, error)  { return 0, errLinux }
func socketAt(*os.File, string) error        { return errLinux }
func pidExited(int) (<-chan struct{}, error) { return nil, errLinux }
func pidStartTime(int) (uint64, error)       { return 0, errLinux }

func dialVsock(context.Context, string, records.Record) (*os.File, error) {
	return nil, errNoVsock
}
