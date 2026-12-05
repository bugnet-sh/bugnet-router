package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
)

// pullAs runs exe's pull kind as the pull user in a group of its own under parent
// The group is killed after, so no process of the pull user outlives it with the file open
func pullAs(ctx context.Context, exe, parent string, rec images.Record, dst string,
	uid, gid int) error {
	b := make([]byte, 8)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return err
	}
	// the helpers' prefix, so recovery removes a group a crashed core left
	g, err := cgroup.Create(parent, "helper-pull-"+hex.EncodeToString(b),
		cgroup.Limits{MemoryMax: pullMemoryMax, PidsMax: pullPidsMax})
	if err != nil {
		return err
	}
	defer func() { _ = g.Kill(); _ = g.Remove() }()
	ctx, cancel := context.WithTimeout(ctx, pullWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, pullKind, "-version", rec.Version,
		"-digest", rec.Digest, "-base-sha256", rec.BaseSHA256,
		"-kernel-sha256", rec.KernelSHA256, "-dst", dst)
	cmd.Dir = "/"
	cmd.Env = []string{images.TokenEnv + "=" + os.Getenv(images.TokenEnv)}
	var out capBuffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Pdeathsig: syscall.SIGKILL,
		Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid), Groups: []uint32{}}}
	if err := g.Run(cmd); err != nil {
		return fmt.Errorf("the pull as %s: %v: %s", pullUser, err,
			strings.TrimSpace(out.String()))
	}
	return nil
}
