// Command bugnet-host is the self host daemon, one binary run as one of its process kinds
// The first argument names the kind, core, relay, helper, logs, waiter or preread (spec 3.1)
package main

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// kinds maps each process kind to its entry, each kind's own file adds itself
var kinds = map[string]func(args []string) int{}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run starts the kind args[0] names with the rest of args, an unknown kind exits 2
func run(args []string, stderr io.Writer) int {
	if len(args) > 0 {
		if k, ok := kinds[args[0]]; ok {
			return k(args[1:])
		}
	}
	var names []string
	for name := range kinds {
		names = append(names, name)
	}
	slices.Sort(names)
	_, _ = fmt.Fprintf(stderr, "usage: bugnet-host %s [args]\n", strings.Join(names, "|"))
	return 2
}
