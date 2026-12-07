package main

import (
	"os"

	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
)

// The helper kind, one per agent call, relays that call with no rights (spec 3.1)
func init() {
	kinds[helper.Kind] = helperMain
}

// helperMain takes no arguments, the vsock socket on fd 3 and the core's socket on fd 4
func helperMain(args []string) int {
	if len(args) != 0 {
		return 2
	}
	return helper.Main(os.NewFile(3, "vsock"), os.NewFile(4, "core"))
}
