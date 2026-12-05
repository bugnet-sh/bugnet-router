//go:build !linux

package main

import (
	"context"
	"errors"

	"github.com/bugnet-sh/bugnet-router/host/internal/images"
)

// pullAs fails off Linux, which alone starts a process into a cgroup as another user
func pullAs(context.Context, string, string, images.Record, string, int, int) error {
	return errors.New("a pull as bnimage needs Linux")
}
