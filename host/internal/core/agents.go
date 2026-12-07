package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// caller is one started helper's call, helper.Helper in production
type caller interface {
	Call(ctx context.Context, req agentwire.Request, in io.Reader,
		out func(envelope.Envelope) error) (envelope.End, error)
}

// Agents runs each agent call through a helper of its own over the VM's own v.sock (spec 3.1)
type Agents struct {
	// Exe is bugnet-host itself, which runs the helper kind
	Exe string
	// JailDir holds every jail, each record's jail opened beneath it
	JailDir string
	// Cgroup is the helpers' parent group, outside every VM's scope and the core's unit
	Cgroup string
	// UIDBase is slot 0's helper uid, slot N's helpers run as UIDBase plus N
	UIDBase int
	// MaxVMs bounds the slot numbers a record may name
	MaxVMs int

	// dial and start are the jail's v.sock and helper.Start, unless a test sets them
	dial  func(ctx context.Context, rec records.Record) (*os.File, error)
	start func(ctx context.Context, exe string, s helper.Spawn) (caller, error)
}

// NewAgents makes the agents of host.toml, helpers run from exe in the parent group cgroup
func NewAgents(cfg hostcfg.Config, exe, cgroup string) *Agents {
	a := &Agents{Exe: exe, JailDir: cfg.Firecracker.JailDir, Cgroup: cgroup,
		UIDBase: cfg.Firecracker.HelperUIDBase, MaxVMs: cfg.Admission.MaxVMs}
	a.dial = func(ctx context.Context, rec records.Record) (*os.File, error) {
		return dialVsock(ctx, a.JailDir, rec)
	}
	a.start = func(ctx context.Context, exe string, s helper.Spawn) (caller, error) {
		return helper.Start(ctx, exe, s)
	}
	return a
}

// failedCall is the end of a call the agents could not carry
var failedCall = envelope.End{Code: envelope.CodeInternal}

// Call connects to the VM's v.sock, checks its peer is the record's VMM and hands it a helper
func (a *Agents) Call(ctx context.Context, rec records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	if err := a.check(rec); err != nil {
		return failedCall, err
	}
	// a call no envelope carries starts no helper, its size checked once as the helper sends it
	if !helper.Callable(req.Call) {
		return failedCall, fmt.Errorf("the envelopes carry no %q call", req.Call)
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		// a call with no deadline of its own lasts at most as long as a VM may live
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, MaxLifetime)
		defer cancel()
		deadline, _ = ctx.Deadline()
	}
	// a peer other than the VMM fails here with jail.ErrPeerMismatch and starts no helper
	vsock, err := a.dial(ctx, rec)
	if err != nil {
		return failedCall, err
	}
	uid := a.UIDBase + rec.Slot
	h, err := a.start(ctx, a.Exe, helper.Spawn{UID: uid, GID: uid, Cgroup: a.Cgroup,
		Vsock: vsock, Deadline: deadline})
	// the helper holds its own copy, so a killed helper leaves no open connection behind (R30)
	_ = vsock.Close()
	if err != nil {
		return failedCall, err
	}
	return h.Call(ctx, req, in, out)
}

// check refuses agents NewAgents did not make, and a record naming no VMM, jail or slot of the host
func (a *Agents) check(rec records.Record) error {
	switch {
	case a.dial == nil || a.start == nil:
		return errors.New("the agents have no dial or start, NewAgents makes them")
	case rec.PID <= 0:
		return fmt.Errorf("VM %s has no VMM pid", rec.ID)
	case rec.Slot < 0 || rec.Slot >= a.MaxVMs:
		return fmt.Errorf("VM %s names slot %d of %d", rec.ID, rec.Slot, a.MaxVMs)
	case rec.Jail == "" || !filepath.IsAbs(rec.Jail):
		return fmt.Errorf("VM %s names jail %q", rec.ID, rec.Jail)
	}
	return nil
}

// jailRel is a record's jail relative to the jails folder, refusing one outside it
func jailRel(jailDir, jailPath string) (string, error) {
	rel, err := filepath.Rel(jailDir, jailPath)
	if err != nil || !filepath.IsLocal(rel) || filepath.Join(jailDir, rel) != jailPath {
		return "", fmt.Errorf("jail %s is not a folder under %s", jailPath, jailDir)
	}
	return rel, nil
}

// errNoVsock is a dial off Linux, which alone has the jail calls
var errNoVsock = errors.New("the core dials a VM's v.sock on Linux alone")
