package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"syscall"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/relay"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
)

// relayKind is the gate relay, bugnet-host-relay.service as bnrelay (spec 3.1, 5.2)
const relayKind = "relay"

// listenFD is the first descriptor systemd passes a socket-activated service
const listenFD = 3

// relayStop bounds the wait for requests in flight once the relay is told to stop
const relayStop = 10 * time.Second

func init() {
	kinds[relayKind] = func(args []string) int {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
		defer stop()
		return relayMain(ctx, args, os.Stderr, activated)
	}
}

// relayMain serves the gate relay on the listener its socket unit passed until ctx ends
func relayMain(ctx context.Context, args []string, stderr io.Writer,
	listen func() (net.Listener, error)) int {
	fs := flag.NewFlagSet(relayKind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	certDir := fs.String("cert-dir", "", "the folder of the relay's certificate, relay.cert_dir")
	sock := fs.String("routes", routes.Socket, "the core's route socket")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	// the unit names the folder, which deploy/host's test ties to host.toml
	if *certDir == "" {
		_, _ = fmt.Fprintln(stderr, "bugnet-host relay: -cert-dir names the certificate folder")
		return 2
	}
	ln, err := listen()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-host relay: %v\n", err)
		return 1
	}
	// the relay's budgets assume the collector works to stay under this, below the unit's MemoryMax
	debug.SetMemoryLimit(relay.MemoryLimit)
	srv := relay.Server(relay.Handler(&routes.Client{Path: *sock}, relay.DialGate),
		relay.CertSource(*certDir))
	done := make(chan error, 1)
	go func() { done <- relay.Serve(srv, ln) }()
	select {
	case err := <-done:
		_, _ = fmt.Fprintf(stderr, "bugnet-host relay: %v\n", err)
		return 1
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), relayStop)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
	}
	if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
		_, _ = fmt.Fprintf(stderr, "bugnet-host relay: %v\n", err)
		return 1
	}
	return 0
}

// activated takes the one socket systemd passed this process, then clears what named it
func activated() (net.Listener, error) {
	defer func() {
		for _, k := range []string{"LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"} {
			_ = os.Unsetenv(k)
		}
	}()
	return listenFDs(os.Getenv("LISTEN_PID"), os.Getenv("LISTEN_FDS"), os.Getpid(), listenFD)
}

// listenFDs takes fd when systemd passed pid self one socket, on one IPv4 address and no other
func listenFDs(pid, fds string, self int, fd uintptr) (net.Listener, error) {
	if pid != strconv.Itoa(self) {
		return nil, errors.New("not started by bugnet-host-relay.socket, LISTEN_PID is not ours")
	}
	if fds != "1" {
		return nil, fmt.Errorf("bugnet-host-relay.socket passed %q sockets, want 1", fds)
	}
	f := os.NewFile(fd, "bugnet-host-relay.socket")
	if f == nil {
		return nil, fmt.Errorf("descriptor %d is not open", fd)
	}
	ln, err := net.FileListener(f)
	_ = f.Close()
	if err != nil {
		return nil, fmt.Errorf("the passed socket: %w", err)
	}
	a, ok := ln.Addr().(*net.TCPAddr)
	var ip netip.Addr
	if ok {
		ip, ok = netip.AddrFromSlice(a.IP)
	}
	if !ok || !ip.Is4() || ip.IsUnspecified() {
		_ = ln.Close()
		return nil, fmt.Errorf("the passed socket listens on %s, not one IPv4 address", ln.Addr())
	}
	return ln, nil
}
