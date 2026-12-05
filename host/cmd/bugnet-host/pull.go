package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/images"
)

// pullKind fetches one base disk as bnimage, which the core starts for image pull (spec 4.2)
const pullKind = "pull"

// pullUser is the unprivileged user a pull runs as, made by setup-host.sh
const pullUser = "bnimage"

// The bounds of one pull, a few GiB over the server's link
const (
	pullWait      = time.Hour
	pullMemoryMax = 512 << 20
	pullPidsMax   = 64
	maxPullOutput = 16 << 10
)

func init() {
	kinds[pullKind] = func(args []string) int {
		return pullMain(context.Background(), args, os.Stderr, http.DefaultClient)
	}
}

// pullMain is the pull kind, every value of the record a flag and the token from the env
func pullMain(ctx context.Context, args []string, stderr io.Writer, c *http.Client) int {
	fs := flag.NewFlagSet(pullKind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var rec images.Record
	fs.StringVar(&rec.Version, "version", "", "the image version")
	fs.StringVar(&rec.Digest, "digest", "", "the blob's digest, sha256: and 64 hex")
	fs.StringVar(&rec.BaseSHA256, "base-sha256", "", "the base disk's SHA-256")
	fs.StringVar(&rec.KernelSHA256, "kernel-sha256", "", "the guest kernel's SHA-256")
	dst := fs.String("dst", "", "the file to write, in a folder of the pull user's")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	rec.BlobSHA256 = strings.TrimPrefix(rec.Digest, "sha256:")
	if os.Geteuid() == 0 {
		_, _ = fmt.Fprintln(stderr, "bugnet-host pull: runs as "+pullUser+", never as root")
		return 1
	}
	ctx, cancel := context.WithTimeout(ctx, pullWait)
	defer cancel()
	if err := images.Pull(ctx, rec, *dst, c, os.Getenv(images.TokenEnv)); err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-host pull: %v\n", err)
		return 1
	}
	return 0
}

// pullIDs looks the pull user up, a missing user failing the pull
func pullIDs() (int, int, error) {
	u, err := user.Lookup(pullUser)
	if err != nil {
		return 0, 0, err
	}
	uid, err := strconv.Atoi(u.Uid)
	if err != nil {
		return 0, 0, err
	}
	gid, err := strconv.Atoi(u.Gid)
	if err != nil {
		return 0, 0, err
	}
	if uid == 0 || gid == 0 {
		return 0, 0, errors.New("the pull user is root")
	}
	return uid, gid, nil
}

// pullImage pulls a version's base as the pull user, hands it to root and attaches it (R13)
func (a *app) pullImage(ctx context.Context, rec images.Record) (string, error) {
	if err := rec.Check(); err != nil {
		return "", err
	}
	if had, base, err := images.Read(a.images, rec.Version); err == nil {
		// the same record pulls nothing again, so a build that failed after its pull goes on
		if had != rec {
			return "", fmt.Errorf("%s is pulled already from %s, not %s", rec.Version,
				had.Digest, rec.Digest)
		}
		_, err := a.pool.AttachOrigin(base)
		return base, err
	}
	uid, gid, err := pullIDs()
	if err != nil {
		return "", err
	}
	stage, err := images.Stage(a.images, uid, gid)
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(stage) }()
	staged := filepath.Join(stage, images.BaseFile)
	if err := a.pull(ctx, a.exe, a.helpers, rec, staged, uid, gid); err != nil {
		return "", err
	}
	base, err := images.Install(staged, a.images, rec, uid)
	if err != nil {
		return "", err
	}
	// the base's first pre-read runs in the cache group, after Install dropped its pages (R32)
	if _, err := a.pool.AttachOrigin(base); err != nil {
		return base, fmt.Errorf("pulled to %s, the attach failed: %w", base, err)
	}
	return base, nil
}

// capBuffer keeps the first bytes a child prints
type capBuffer struct{ bytes.Buffer }

func (c *capBuffer) Write(p []byte) (int, error) {
	if room := maxPullOutput - c.Len(); room > 0 {
		_, _ = c.Buffer.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}
