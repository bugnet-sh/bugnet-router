package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
)

// pullAs runs exe's pull kind as the pull user in a group of its own, killed and gone after
func pullAs(ctx context.Context, exe, parent string, rec images.Record, dst string,
	cred pullCred) (err error) {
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
	// a pull process that outlives the kill fails the pull, so no install runs beside it
	defer func() { err = errors.Join(err, g.Kill(), g.Remove()) }()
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
		Credential: &syscall.Credential{Uid: uint32(cred.uid), Gid: uint32(cred.gid),
			Groups: cred.groups}}
	if err := g.Run(cmd); err != nil {
		return fmt.Errorf("the pull as %s: %v: %s", pullUser, err,
			strings.TrimSpace(out.String()))
	}
	return nil
}
