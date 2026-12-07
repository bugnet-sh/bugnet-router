package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// How long one call may run, unless its caller's own deadline comes first
const (
	// fileWait bounds a unary file call, at most a message of bytes either way
	fileWait = 5 * time.Minute
	// streamWait bounds an exec or a file stream, as long as a VM may live
	streamWait = MaxLifetime
)

// Call runs one agent call for a live VM, woken first and held awake until the call ends
func (c *Core) Call(ctx context.Context, id string, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error) {
	v, err := c.hold(id)
	if err != nil {
		return failedCall, err
	}
	defer c.release(v)
	werr := c.Wake(ctx, id)
	if werr != nil {
		c.mu.Lock()
		paused, ending := v.paused, v.ending
		c.mu.Unlock()
		switch {
		case ending:
			return failedCall, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND,
				"VM %s ended", id)
		case paused:
			return failedCall, werr
		}
	}
	// a VM that runs again carries the call, a deflate or record write it missed is a line
	c.note("wake "+id, werr)
	cctx, stop := joinCtx(ctx, v.ctx)
	defer stop()
	end, err := c.callAgent(cctx, v, req, in, out)
	if err != nil && ctx.Err() == nil && v.ctx.Err() != nil &&
		!errors.Is(err, jail.ErrPeerMismatch) {
		// the VM ended under the call, which the router reads as the VM gone
		return failedCall, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND,
			"VM %s ended during the call", id)
	}
	return end, err
}

// hold counts an open call on a live VM, which keeps the idle pause off it
func (c *Core) hold(id string) (*vm, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.vms[id]
	if v == nil || v.ending || v.rec.State == records.StateCreating {
		return nil, Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "VM %s is not live", id)
	}
	v.calls++
	v.active = c.now()
	return v, nil
}

// release ends a call's hold, the VM's idle time counting from now
func (c *Core) release(v *vm) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v.calls--
	v.active = c.now()
}

// callAgent runs one call through the agents, a v.sock peer other than the VMM ending the VM (3.1)
func (c *Core) callAgent(ctx context.Context, v *vm, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (envelope.End, error) {
	c.mu.Lock()
	rec := v.rec
	c.mu.Unlock()
	end, err := c.d.Agents.Call(ctx, rec, req, in, out)
	var ce *helper.CloseError
	if errors.As(err, &ce) {
		// the helper's group stayed, alone or after a failed call, for the sweep to remove
		c.mu.Lock()
		c.helperGroups[ce.Group] = true
		c.noteGroupsLocked(ce.Err)
		c.mu.Unlock()
		if _, alone := err.(*helper.CloseError); alone {
			// the call ended as its end says
			err = nil
		}
	}
	var fe *helper.FailError
	switch {
	case err == nil:
		// a helper of this VM that set itself up clears what its own failures raised
		c.setupFailed(v.id, nil)
	case errors.As(err, &fe) && fe.Reason == envelope.FailSetup:
		c.setupFailed(v.id, err)
	case errors.Is(err, jail.ErrPeerMismatch):
		c.EscapeSuspected(v.id, err)
	}
	return end, err
}

// setupFailed keeps the helper setup line while a live VM's helpers fail their setup
func (c *Core) setupFailed(id string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.setups[id] = true
		c.noteLocked("helper setup", err)
		return
	}
	delete(c.setups, id)
	c.dropSetupsLocked()
}

// dropSetupsLocked forgets ended VMs' setup failures, the line going once no live VM has one
func (c *Core) dropSetupsLocked() {
	for id := range c.setups {
		if c.vms[id] == nil {
			delete(c.setups, id)
		}
	}
	if len(c.setups) == 0 {
		c.noteLocked("helper setup", nil)
	}
}

// endRefusal answers an agent's failed end, its code a refusal and internal a plain internal
func endRefusal(code byte) error {
	switch code {
	case envelope.CodeNotFound:
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "the agent found no such path")
	case envelope.CodeNoSpace:
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE, "the VM's disk is full")
	case envelope.CodeInvalid:
		return Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "the agent refused the call")
	}
	return connect.NewError(connect.CodeInternal, fmt.Errorf("the agent ended with code %d",
		code))
}

// errKind is an envelope a call does not take, which the helper's own checks never pass
func errKind(call string, kind byte) error {
	return fmt.Errorf("a %q envelope in a %s call", kind, call)
}

// call runs one agent call for the caller's own live VM within wait, a failed end its refusal
func (s *Server) call(ctx context.Context, c Caller, id string, wait time.Duration,
	req agentwire.Request, in io.Reader, out func(envelope.Envelope) error) (envelope.End,
	error) {
	if _, err := s.mine(c, id); err != nil {
		return failedCall, answer(err)
	}
	return s.run(ctx, id, wait, req, in, out)
}

// run runs one agent call for a VM mine found the caller's, the one check of its request
func (s *Server) run(ctx context.Context, id string, wait time.Duration, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	if err := helper.CheckRequest(req); err != nil {
		return failedCall, invalid("%v", err)
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	end, err := s.d.VMs.Call(ctx, id, req, in, out)
	switch {
	case err != nil:
		return end, answer(err)
	case end.Code != envelope.CodeOK:
		return end, answer(endRefusal(end.Code))
	}
	return end, nil
}

// Exec streams the command's stdout as the agent sends it, then its exit code
func (s *Server) Exec(ctx context.Context, req *connect.Request[hostv1.ExecRequest],
	stream *connect.ServerStream[hostv1.ExecResponse]) error {
	c, err := s.enter(ctx, hostv1connect.HostServiceExecProcedure)
	if err != nil {
		return err
	}
	m := req.Msg
	// another caller's id answers not found whatever the input holds
	if _, err := s.mine(c, m.GetId()); err != nil {
		return answer(err)
	}
	if len(m.GetArgv()) == 0 {
		return invalid("argv must name a command")
	}
	areq := agentwire.Request{Call: agentwire.CallExec, Argv: m.GetArgv(), Cwd: m.GetCwd(),
		Env: m.GetEnv()}
	end, err := s.run(ctx, m.GetId(), streamWait, areq, nil, func(e envelope.Envelope) error {
		if e.Kind != envelope.KindOut {
			return errKind(areq.Call, e.Kind)
		}
		if len(e.Body) == 0 {
			return nil
		}
		// each envelope goes out as it came, so stdout reaches the router as produced
		return stream.Send(&hostv1.ExecResponse{Frame: &hostv1.ExecResponse_Stdout{
			Stdout: e.Body}})
	})
	if err != nil {
		return err
	}
	if !end.HasExit {
		return connect.NewError(connect.CodeInternal, errors.New("the exec ended with no exit"))
	}
	return stream.Send(&hostv1.ExecResponse{Frame: &hostv1.ExecResponse_ExitCode{
		ExitCode: end.Exit}})
}
