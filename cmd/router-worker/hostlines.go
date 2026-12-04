package main

import (
	"context"
	"fmt"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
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
			r, reached := reporter.HostReport()
			out = append(out, reportLines(p.Name(), r, reached, since, now())...)
		}
		return out
	}
}

// reportLines are one daemon's lines, its problem lines kept to printable text on one line each
func reportLines(
	name string, r provider.HostReport, reached bool, since, now time.Time,
) []string {
	var out []string
	last := r.At
	// A daemon never reached counts from when the worker started
	if last.Before(since) {
		last = since
	}
	if gone := now.Sub(last); !reached && gone > hostUnreachedAfter {
		out = append(out, fmt.Sprintf("%s host not reached for %d s", name, int(gone.Seconds())))
	}
	for _, line := range r.Problems {
		out = append(out, name+" "+oneLine(line))
	}
	// The server's clock may be the right one, so the skew is the router's line, not the daemon's
	if r.Skew > r.MaxSkew {
		out = append(out, fmt.Sprintf("%s clock skew %s", name, r.Skew.Round(time.Millisecond)))
	}
	return out
}
