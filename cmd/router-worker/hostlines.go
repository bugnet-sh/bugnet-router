package main

import (
	"context"
	"fmt"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/self"
)

// hostUnreachedAfter is how long a daemon may go unread before /monitor names it
const hostUnreachedAfter = time.Minute

// hostLines lists each daemon's problem, skew and unreached lines under its provider's name
func hostLines(reg *provider.Registry, since time.Time, now func() time.Time) problemSource {
	return func(context.Context) []string {
		var out []string
		for _, p := range reg.Ordered() {
			reporter, ok := provider.As[provider.HostReporter](p)
			if !ok {
				continue
			}
			// A failed read keeps the last reading, so its age is how long the daemon went unread
			r, _ := reporter.HostReport()
			out = append(out, reportLines(p.Name(), r, since, now())...)
		}
		return out
	}
}

// reportLines are one daemon's lines, its problem lines kept to printable text on one line each
func reportLines(name string, r provider.HostReport, since, now time.Time) []string {
	var out []string
	last := r.At
	// A daemon never reached counts from when the worker started
	if last.Before(since) {
		last = since
	}
	// A reached report this old means the poller read nothing since, so it reads as unreached too
	if gone := now.Sub(last); gone > hostUnreachedAfter {
		out = append(out, fmt.Sprintf("%s host not reached for %d s", name, int(gone.Seconds())))
	}
	for _, line := range r.Problems {
		out = append(out, name+" "+oneLine(line))
	}
	// The server's clock may be the right one, so the skew is the router's line, not the daemon's
	switch self.ClockOf(r.Skew, r.Slack, r.MaxSkew) {
	case self.ClockSkewed:
		out = append(out, fmt.Sprintf("%s clock skew %s", name, r.Skew.Round(time.Millisecond)))
	case self.ClockUnsure:
		// A skew within the bound that a slow read carries past it stops starts all the same
		out = append(out, name+" clock unsure")
	}
	return out
}
