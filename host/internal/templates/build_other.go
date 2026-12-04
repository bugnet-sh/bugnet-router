//go:build !linux

package templates

import (
	"context"
	"errors"

	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
)

// BootAndSnapshot fails off Linux, which alone has jails and hole punching
func BootAndSnapshot(_ context.Context, b Build) (memory.Template, error) {
	if err := b.check(); err != nil {
		return memory.Template{}, err
	}
	return memory.Template{}, errors.New("templates: builds need Linux")
}
