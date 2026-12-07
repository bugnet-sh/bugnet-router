package main

import "github.com/bugnet-sh/bugnet-router/host/internal/memory"

// The memcopy kind makes way C's private copy of a template from inside the VM's cgroup (R5)
func init() {
	kinds[memory.CopyKind] = memory.CopyMain
}
