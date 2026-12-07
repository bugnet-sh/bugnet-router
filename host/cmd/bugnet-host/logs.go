package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
)

// logsKind is the log drain, bugnet-host-logs.service as bnlogs (spec 3.1, 3.9)
const logsKind = "logs"

func init() {
	kinds[logsKind] = func(args []string) int {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
		defer stop()
		return logsMain(ctx, args, os.Stderr, logdrain.Run)
	}
}

// drainFunc is logdrain.Run, a variable for the test
type drainFunc func(ctx context.Context, sock, logDir string, perMinute int, capBytes int64,
	maxPipes int) error

// logsMain reads host.toml for max_vms, two pipes a VM, and drains until ctx ends
func logsMain(ctx context.Context, args []string, stderr io.Writer, run drainFunc) int {
	fs := flag.NewFlagSet(logsKind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	config := fs.String("config", "/etc/bugnet-host/host.toml", "the host's settings")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	cfg, err := hostcfg.Load(*config)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-host logs: %v\n", err)
		return 1
	}
	err = run(ctx, logdrain.Socket, logdrain.Dir, logdrain.PerMinute, logdrain.CapBytes,
		2*cfg.Admission.MaxVMs)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-host logs: %v\n", err)
		return 1
	}
	return 0
}
