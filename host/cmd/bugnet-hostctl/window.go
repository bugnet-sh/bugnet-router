package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/ping"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// heartbeatCmd asks the core for its problem lines, then sends them to the outside heartbeat
const heartbeatCmd = "ping"

// The heartbeat addresses, host.env lines the ping unit passes, secrets never printed (12.12 a)
const (
	pingEnv = "BUGNET_HOST_PING_URL"
	failEnv = "BUGNET_HOST_FAIL_URL"
)

// pingSeen keeps the lines the fail pings carried, the ping unit's StateDirectory
const pingSeen = "/var/lib/bugnet-host-ping/sent"

// The bounds of one heartbeat and one read of the release feed
const (
	heartbeatWait = 30 * time.Second
	feedWait      = time.Minute
)

// The env, the outside ping, the feed, the window's files and the clock, which tests replace
var (
	getenv        = os.Getenv
	pingRun       = ping.Seen{Path: pingSeen}.Run
	latestRelease = window.Latest
	files         = window.HostFiles()
	now           = time.Now
	// coreWait bounds the core's answer to the heartbeat, a hung core read as no answer
	coreWait = 20 * time.Second
)

// heartbeat reads the core's problem lines and pings the heartbeat's ok or fail address
func heartbeat(stderr io.Writer) int {
	okURL, failURL := getenv(pingEnv), getenv(failEnv)
	if okURL == "" || failURL == "" {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl ping: %s and %s must both be set, "+
			"from /etc/bugnet-host/host.env\n", pingEnv, failEnv)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), heartbeatWait)
	defer cancel()
	if err := pingRun(ctx, coreLines, okURL, failURL, client(heartbeatWait)); err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl ping: %v\n", err)
		return 1
	}
	return 0
}

// coreLines asks the core for its problem lines, each escaped, within coreWait
func coreLines() (bool, []string, error) {
	type answer struct {
		resp ctl.Response
		err  error
	}
	got := make(chan answer, 1)
	// the call is read here, so a goroutine that outlives coreWait reads no shared variable
	ask := call
	go func() {
		resp, err := ask(ctl.Socket, ctl.Request{Cmd: heartbeatCmd})
		got <- answer{resp, err}
	}()
	select {
	case a := <-got:
		if a.err != nil {
			return false, nil, a.err
		}
		lines := slices.Clone(a.resp.Lines)
		// a refusal's reason is one more line, an empty one none
		if !a.resp.OK && a.resp.Err != "" {
			lines = append(lines, a.resp.Err)
		}
		for i, l := range lines {
			lines[i] = clean(l)
		}
		return a.resp.OK, lines, nil
	case <-time.After(coreWait):
		return false, nil, fmt.Errorf("the core does not answer within %v", coreWait)
	}
}

// markSecurity marks a Firecracker release a security fix, which the window acts on once shipped
func markSecurity(p ctl.Parsed, stdout, stderr io.Writer) int {
	if err := files.MarkSecurity(p.Args[0]); err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl fc-security: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "marked Firecracker %s a security release, once ship-host.sh "+
		"ships it the window ends every VM on an older one\n", window.CleanVersion(p.Args[0]))
	return 0
}

// fcWatch reads Firecracker's release feed and writes its newest release for the core
func fcWatch(_ ctl.Parsed, stdout, stderr io.Writer) int {
	ctx, cancel := context.WithTimeout(context.Background(), feedWait)
	defer cancel()
	latest, err := latestRelease(ctx, client(feedWait), window.FeedURL)
	if err == nil {
		err = files.WriteRelease(window.Release{Latest: latest, SeenAt: now()})
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "bugnet-hostctl fc-watch: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "newest Firecracker release %s\n", latest)
	return 0
}

// client is an HTTP client bounded by wait that follows a redirect to https alone
func client(wait time.Duration) *http.Client {
	redirect := func(r *http.Request, via []*http.Request) error {
		if r.URL.Scheme != "https" || len(via) >= 5 {
			return errors.New("a redirect away from https or past 5 hops")
		}
		return nil
	}
	return &http.Client{Timeout: wait, CheckRedirect: redirect}
}
