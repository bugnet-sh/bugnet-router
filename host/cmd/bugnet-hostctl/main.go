// Command bugnet-hostctl is the operator's tool on the self host, run as root
// It sends each command to the core's control socket, and runs its local commands itself
package main

import (
	"fmt"
	"io"
	"os"
	"strings"
	"unicode"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
)

// The socket call, the pool maker and the uid, which tests replace
var (
	call     = ctl.Call
	poolInit = disk.Init
	geteuid  = os.Geteuid
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run runs one command line, 2 for a bad line, 1 for a failed command
func run(args []string, stdout, stderr io.Writer) int {
	c, rest, ok := ctl.Lookup(args)
	if !ok {
		usage(stderr)
		return 2
	}
	p, err := c.Parse(rest)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl %s: %v\nusage: bugnet-hostctl %s\n", c.Name,
			err, c.Usage())
		return 2
	}
	if c.Local {
		if geteuid() != 0 {
			_, _ = fmt.Fprintf(stderr, "bugnet-hostctl %s: runs as root alone\n", c.Name)
			return 1
		}
		return locals[c.Name](p, stdout, stderr)
	}
	if c.Name == heartbeatCmd {
		return heartbeat(stderr)
	}
	resp, err := call(ctl.Socket, ctl.Request{Cmd: c.Name, Args: rest})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl %s: %v\n", c.Name, err)
		return 1
	}
	for _, l := range resp.Lines {
		_, _ = fmt.Fprintln(stdout, clean(l))
	}
	if !resp.OK {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl %s: %s\n", c.Name, clean(resp.Err))
		return 1
	}
	return 0
}

func usage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: bugnet-hostctl <command>, one of")
	for _, c := range ctl.Commands {
		_, _ = fmt.Fprintf(w, "  %s\n", c.Usage())
	}
	_, _ = fmt.Fprintln(w, "ping is the heartbeat timer's, it sends a real ping to the "+
		"addresses in host.env")
}

// locals are the commands bugnet-hostctl runs itself, each as root
var locals = map[string]func(p ctl.Parsed, stdout, stderr io.Writer) int{
	"pool init":   initPool,
	"fc-security": markSecurity,
	"fc-watch":    fcWatch,
}

// initPool makes the thin pool over two blank devices, as root with no core running
func initPool(p ctl.Parsed, stdout, stderr io.Writer) int {
	if _, err := call(ctl.Socket, ctl.Request{Cmd: "ping"}); err == nil {
		_, _ = fmt.Fprintln(stderr, "bugnet-hostctl pool init: a core is running, stop it first")
		return 1
	}
	if err := poolInit(p.Flags["meta"], p.Flags["data"]); err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl pool init: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "made the pool %s over %s and %s\n", disk.DefaultName,
		p.Flags["meta"], p.Flags["data"])
	return 0
}

// clean escapes control characters, so a line a guest wrote never drives the terminal
func clean(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r != '\t' && unicode.IsControl(r) {
			_, _ = fmt.Fprintf(&b, "\\x%02x", r)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}
