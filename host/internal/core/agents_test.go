package core

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// helperFunc is a started helper whose call runs f
type helperFunc func(ctx context.Context, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error)

func (f helperFunc) Call(ctx context.Context, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error) {
	return f(ctx, req, in, out)
}

// agentRecord is a running VM's record as the agents read it
func agentRecord(slot int) records.Record {
	return records.Record{ID: records.VMID("self-client", "main", "k"), Client: "self-client",
		Deployment: "main", Key: "k", Slot: slot, PID: 4242,
		Jail: "/run/bugnet-host/jail/bn7-ab/firecracker/bn7-ab/root"}
}

func TestAgentsPassTheSocketAndCloseTheirCopy(t *testing.T) {
	cfg := prodConfig(t)
	a := NewAgents(cfg, "/opt/bugnet/host/current/bugnet-host", "/sys/fs/cgroup/helpers")
	var dialed records.Record
	var sock *os.File
	a.dial = func(_ context.Context, rec records.Record) (*os.File, error) {
		dialed = rec
		f, err := os.CreateTemp(t.TempDir(), "vsock")
		sock = f
		return f, err
	}
	var spawned helper.Spawn
	a.start = func(_ context.Context, exe string, s helper.Spawn) (caller, error) {
		if exe != "/opt/bugnet/host/current/bugnet-host" {
			t.Errorf("the helper runs %s", exe)
		}
		spawned = s
		return helperFunc(func(context.Context, agentwire.Request, io.Reader,
			func(envelope.Envelope) error) (envelope.End, error) {
			// the core's copy of the socket is closed before the helper speaks on it (R30)
			if err := s.Vsock.Close(); !errors.Is(err, os.ErrClosed) {
				t.Errorf("the core kept its copy of the vsock socket open: %v", err)
			}
			return envelope.End{HasExit: true, Exit: 7}, nil
		}), nil
	}
	rec := agentRecord(7)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	end, err := a.Call(ctx, rec, agentwire.Request{Call: agentwire.CallExec,
		Argv: []string{"true"}}, nil, func(envelope.Envelope) error { return nil })
	if err != nil || end != (envelope.End{HasExit: true, Exit: 7}) {
		t.Fatalf("the call ended %+v: %v", end, err)
	}
	if dialed.ID != rec.ID || spawned.Vsock != sock {
		t.Errorf("the helper got another socket than the one dialed for %s", rec.ID)
	}
	base := cfg.Firecracker.HelperUIDBase
	if spawned.UID != base+7 || spawned.GID != base+7 ||
		spawned.Cgroup != "/sys/fs/cgroup/helpers" {
		t.Errorf("the helper runs as %d:%d in %s, want slot 7's uid %d", spawned.UID,
			spawned.GID, spawned.Cgroup, base+7)
	}
	if want, _ := ctx.Deadline(); !spawned.Deadline.Equal(want) {
		t.Errorf("the helper's deadline is %v, want the call's %v", spawned.Deadline, want)
	}
	// a call with no deadline of its own gets one as long as a VM may live
	if _, err := a.Call(context.Background(), rec, agentwire.Request{Call: agentwire.CallPing},
		nil, func(envelope.Envelope) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if left := time.Until(spawned.Deadline); left < MaxLifetime-time.Minute ||
		left > MaxLifetime {
		t.Errorf("a call with no deadline got %v", left)
	}
}

func TestAgentsCloseTheSocketWhenTheHelperFails(t *testing.T) {
	a := NewAgents(prodConfig(t), "/opt/bugnet/host/current/bugnet-host",
		"/sys/fs/cgroup/helpers")
	var sock *os.File
	a.dial = func(context.Context, records.Record) (*os.File, error) {
		f, err := os.CreateTemp(t.TempDir(), "vsock")
		sock = f
		return f, err
	}
	a.start = func(context.Context, string, helper.Spawn) (caller, error) {
		return nil, errors.New("no helper")
	}
	end, err := a.Call(context.Background(), agentRecord(1), agentwire.Request{
		Call: agentwire.CallPing}, nil, func(envelope.Envelope) error { return nil })
	if err == nil || end.Code != envelope.CodeInternal {
		t.Fatalf("a failed start ended the call %+v: %v", end, err)
	}
	if err := sock.Close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("a failed start left the socket open: %v", err)
	}
}

func TestAgentsRefuseARecordWithNoVMM(t *testing.T) {
	a := NewAgents(prodConfig(t), "/opt/bugnet/host/current/bugnet-host",
		"/sys/fs/cgroup/helpers")
	a.dial = func(context.Context, records.Record) (*os.File, error) {
		t.Error("the agents dialed a record they should refuse")
		return nil, errors.New("no dial")
	}
	for name, mutate := range map[string]func(r *records.Record){
		"no pid":           func(r *records.Record) { r.PID = 0 },
		"no jail":          func(r *records.Record) { r.Jail = "" },
		"a negative slot":  func(r *records.Record) { r.Slot = -1 },
		"a slot past max":  func(r *records.Record) { r.Slot = 512 },
		"a relative jail":  func(r *records.Record) { r.Jail = "jail/root" },
		"a call it cannot": func(*records.Record) {},
	} {
		rec := agentRecord(3)
		mutate(&rec)
		req := agentwire.Request{Call: agentwire.CallPing}
		if name == "a call it cannot" {
			req.Call = agentwire.CallRealpath
		}
		if end, err := a.Call(context.Background(), rec, req, nil,
			func(envelope.Envelope) error { return nil }); err == nil ||
			end.Code != envelope.CodeInternal {
			t.Errorf("a record with %s ended %+v: %v", name, end, err)
		}
	}
}

func TestAgentsCheckThePeer(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("openat2 and SO_PEERCRED are Linux's")
	}
	jails := t.TempDir()
	root := filepath.Join(jails, "bn3-cd", "firecracker", "bn3-cd", "root")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	// this test listens on v.sock, so the peer is its own pid and never the record's
	ln, err := net.Listen("unix", filepath.Join(root, jail.VsockSocket))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	cfg := prodConfig(t)
	cfg.Firecracker.JailDir = jails
	a := NewAgents(cfg, "/opt/bugnet/host/current/bugnet-host", "/sys/fs/cgroup/helpers")
	started := 0
	a.start = func(context.Context, string, helper.Spawn) (caller, error) {
		started++
		return helperFunc(func(context.Context, agentwire.Request, io.Reader,
			func(envelope.Envelope) error) (envelope.End, error) {
			return envelope.End{}, nil
		}), nil
	}
	rec := agentRecord(3)
	rec.Jail = root
	rec.PID = os.Getppid()
	ping := agentwire.Request{Call: agentwire.CallPing}
	_, err = a.Call(context.Background(), rec, ping, nil,
		func(envelope.Envelope) error { return nil })
	if !errors.Is(err, jail.ErrPeerMismatch) || started != 0 {
		t.Fatalf("a v.sock held by another pid answered %v, %d helpers started", err, started)
	}
	rec.PID = os.Getpid()
	if _, err := a.Call(context.Background(), rec, ping, nil,
		func(envelope.Envelope) error { return nil }); err != nil || started != 1 {
		t.Fatalf("the VMM's own v.sock answered %v, %d helpers started", err, started)
	}
	// a jail outside the jails folder, or reached through a symlink, never dials
	link := filepath.Join(jails, "bn4-ef")
	if err := os.Symlink(filepath.Join(jails, "bn3-cd"), link); err != nil {
		t.Fatal(err)
	}
	for _, j := range []string{filepath.Join(link, "firecracker", "bn3-cd", "root"),
		filepath.Join(t.TempDir(), "root")} {
		rec.Jail = j
		if _, err := a.Call(context.Background(), rec, ping, nil,
			func(envelope.Envelope) error { return nil }); err == nil {
			t.Errorf("a jail at %s dialed", j)
		}
	}
	if started != 1 {
		t.Errorf("%d helpers started, want the one", started)
	}
}
