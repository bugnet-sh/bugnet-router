// Package testvm builds throwaway templates for the live tests, never a production one (Task 17)
// It boots the Alpine lab rootfs with this module's bugnet-run as init through the shared routine
package testvm

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// Version is the image version every testvm template is built at
const Version = "0000.00.0-testvm"

// LabRootfs is the Alpine lab disk setup-host.sh --after-lab keeps
const LabRootfs = "/opt/lab/img/alpine-nft.ext4"

// Dispatch runs this test binary as one of bugnet-host's process kinds when it was started so
func Dispatch() {
	if len(os.Args) < 2 {
		return
	}
	switch os.Args[1] {
	case "waiter":
		os.Exit(waiter.Main(os.Args[2:]))
	case memory.CopyKind:
		os.Exit(memory.CopyMain(os.Args[2:]))
	case disk.PreReadKind:
		os.Exit(disk.PreReadMain(os.Args[2:]))
	case helper.Kind:
		os.Exit(helper.Main(os.NewFile(3, "vsock"), os.NewFile(4, "core")))
	}
}

// Live skips a test unless host-test.sh runs it as root on the server, and names the binaries
func Live(t *testing.T) string {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
	bin := os.Getenv("BUGNET_HOST_BIN")
	for _, name := range []string{"jailer", "firecracker", "vmlinux", "bugnet-run"} {
		if _, err := os.Stat(filepath.Join(bin, name)); err != nil {
			t.Fatalf("BUGNET_HOST_BIN %q lacks %s: %v", bin, name, err)
		}
	}
	return bin
}

// FCVersion is what the pinned firecracker prints, read as the core reads it at start (R39)
func FCVersion(t *testing.T) string {
	t.Helper()
	v, err := window.BinaryVersion(context.Background(), filepath.Join(Live(t), "firecracker"))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Config is host-test's host.toml with BUGNET_HOST_BIN for Firecracker and testvm's templates
func Config(t *testing.T) hostcfg.Config {
	t.Helper()
	bin := Live(t)
	var cfg hostcfg.Config
	var err error
	for _, p := range []string{"../deploy-host/host.toml", "../../../deploy/host/host.toml"} {
		if cfg, err = hostcfg.Load(p); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	cfg.Firecracker.Dir = bin
	cfg.Firecracker.TemplatesDir = templatesDir(t)
	return cfg
}
