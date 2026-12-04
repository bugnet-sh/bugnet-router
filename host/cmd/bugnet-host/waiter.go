package main

import "github.com/bugnet-sh/bugnet-router/host/internal/waiter"

// The waiter kind, one per VM, starts its jailer and records how its Firecracker ended
func init() {
	kinds["waiter"] = waiter.Main
}
