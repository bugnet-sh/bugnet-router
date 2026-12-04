package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
)

func TestRunDispatchesByKind(t *testing.T) {
	var got []string
	kinds["probe"] = func(args []string) int {
		got = args
		return 7
	}
	defer delete(kinds, "probe")
	var stderr bytes.Buffer
	if code := run([]string{"probe", "-x", "1"}, &stderr); code != 7 ||
		strings.Join(got, " ") != "-x 1" {
		t.Errorf("probe ran with %q and gave %d", got, code)
	}
	for _, args := range [][]string{nil, {"nope"}, {""}} {
		stderr.Reset()
		if code := run(args, &stderr); code != 2 ||
			!strings.Contains(stderr.String(), "usage: bugnet-host ") {
			t.Errorf("run(%q) gave %d: %s", args, code, stderr.String())
		}
	}
	if !strings.Contains(stderr.String(), "waiter") {
		t.Errorf("the usage line lacks the waiter kind: %s", stderr.String())
	}
}

func TestWaiterKind(t *testing.T) {
	if kinds["waiter"] == nil {
		t.Fatal("bugnet-host has no waiter kind")
	}
}

func TestPreReadKind(t *testing.T) {
	if kinds[disk.PreReadKind] == nil {
		t.Fatalf("bugnet-host has no %s kind, so the cache cgroup cannot pre-read a base",
			disk.PreReadKind)
	}
}

func TestMemCopyKind(t *testing.T) {
	if kinds[memory.CopyKind] == nil {
		t.Fatalf("bugnet-host has no %s kind, so way C cannot copy in the VM's cgroup",
			memory.CopyKind)
	}
}
