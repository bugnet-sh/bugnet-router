package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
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

func TestHelperKind(t *testing.T) {
	if kinds[helper.Kind] == nil {
		t.Fatalf("bugnet-host has no %s kind, so no agent call can run", helper.Kind)
	}
	if code := helperMain([]string{"extra"}); code != 2 {
		t.Errorf("the helper took an argument and gave %d", code)
	}
}

func TestLogsKind(t *testing.T) {
	if kinds[logsKind] == nil {
		t.Fatal("bugnet-host has no logs kind, which bugnet-host-logs.service runs")
	}
	type call struct {
		sock, dir           string
		perMinute, maxPipes int
		capBytes            int64
	}
	var got call
	fake := func(_ context.Context, sock, dir string, perMinute int, capBytes int64,
		maxPipes int) error {
		got = call{sock, dir, perMinute, maxPipes, capBytes}
		return nil
	}
	config := filepath.Join("..", "..", "..", "deploy", "host", "host.toml")
	var stderr bytes.Buffer
	if code := logsMain(context.Background(), []string{"-config", config}, &stderr,
		fake); code != 0 {
		t.Fatalf("the drain gave %d: %s", code, stderr.String())
	}
	want := call{logdrain.Socket, "/var/lib/bugnet-host/logs", 50, 1024, 256 << 10}
	if got != want {
		t.Errorf("the drain ran with %+v, want %+v", got, want)
	}
	failing := func(context.Context, string, string, int, int64, int) error {
		return errors.New("boom")
	}
	for _, tc := range []struct {
		args []string
		run  drainFunc
		want int
	}{
		{[]string{"-config", config, "extra"}, fake, 2},
		{[]string{"-nope"}, fake, 2},
		{[]string{"-config", filepath.Join(t.TempDir(), "missing.toml")}, fake, 1},
		{[]string{"-config", config}, failing, 1},
	} {
		stderr.Reset()
		if code := logsMain(context.Background(), tc.args, &stderr, tc.run); code != tc.want {
			t.Errorf("logs %q gave %d, want %d", tc.args, code, tc.want)
		}
	}
}
