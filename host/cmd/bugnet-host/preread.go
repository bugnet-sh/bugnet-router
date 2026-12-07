package main

import "github.com/bugnet-sh/bugnet-router/host/internal/disk"

// The preread kind reads a base image or a template into the page cache of the cgroup it starts in
func init() {
	kinds[disk.PreReadKind] = disk.PreReadMain
}
