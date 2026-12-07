package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// failedEnd is how a scripted helper ends a call it failed
var failedEnd = envelope.End{Code: envelope.CodeInternal}

// coreHarness serves HostService over the rig's core, the harness's self-client owning its VMs
func coreHarness(t *testing.T) (*rig, *harness) {
	t.Helper()
	r := newRig(t)
	return r, newHarnessWith(t, r.core, r.store)
}

// stdout sends s as one 'o' envelope
func stdout(out func(envelope.Envelope) error, s []byte) error {
	return out(envelope.Envelope{Kind: envelope.KindOut, Body: s})
}

// calls counts the agent calls the core holds open for a VM
func (c *Core) calls(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := c.vms[id]; v != nil {
		return v.calls
	}
	return 0
}

func TestExecStreamsAsProduced(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	seen := make(chan string)
	r.agents.script(agentwire.CallExec, func(_ context.Context, _ records.Record,
		req agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		if !slices.Equal(req.Argv, []string{"make", "all"}) || req.Cwd != "/src" ||
			req.Env["A"] != "1" {
			return failedEnd, fmt.Errorf("the agent got %+v", req)
		}
		for _, s := range []string{"one", "two"} {
			if err := stdout(out, []byte(s)); err != nil {
				return failedEnd, err
			}
			// the next frame waits until the client read this one, so nothing is held back
			select {
			case got := <-seen:
				if got != s {
					return failedEnd, fmt.Errorf("the client read %q, not %q", got, s)
				}
			case <-time.After(5 * time.Second):
				return failedEnd, fmt.Errorf("%q never reached the client before the end", s)
			}
		}
		return envelope.End{HasExit: true, Exit: 3}, nil
	})
	stream, err := h.streamClient(t, "self-client").Exec(context.Background(),
		connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"make", "all"},
			Cwd: "/src", Env: map[string]string{"A": "1"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	for range 2 {
		if !stream.Receive() {
			t.Fatalf("the stream ended before its stdout: %v", stream.Err())
		}
		seen <- string(stream.Msg().GetStdout())
	}
	if !stream.Receive() || stream.Msg().GetExitCode() != 3 ||
		stream.Msg().GetFrame() == nil {
		t.Fatalf("the last message is %v: %v, want exit 3", stream.Msg(), stream.Err())
	}
	if stream.Receive() || stream.Err() != nil {
		t.Fatalf("the stream went on after its exit: %v", stream.Err())
	}
}

func TestExecCancelClosesHelper(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	ended := make(chan time.Time, 1)
	r.agents.script(agentwire.CallExec, func(ctx context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		if err := stdout(out, []byte("started")); err != nil {
			return failedEnd, err
		}
		// a helper's Call kills it once its context ends
		<-ctx.Done()
		ended <- time.Now()
		return failedEnd, ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := h.streamClient(t, "self-client").Exec(ctx,
		connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"sleep", "600"}}))
	if err != nil {
		t.Fatal(err)
	}
	if !stream.Receive() {
		t.Fatalf("no stdout: %v", stream.Err())
	}
	at := time.Now()
	cancel()
	select {
	case when := <-ended:
		if took := when.Sub(at); took > time.Second {
			t.Errorf("the helper's call ended %v after the cancel", took)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the helper's call outlived the cancel")
	}
	deadline := time.Now().Add(time.Second)
	for r.core.calls(rec.ID) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the core still holds the cancelled call")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestExecBinaryStdoutExact(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	body := make([]byte, 3<<20)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	// no newline anywhere, so nothing could split or pad the bytes on lines
	for i, b := range body {
		if b == '\n' {
			body[i] = 'x'
		}
	}
	sizes := []int{1 << 20, 1, 0, 1 << 20, 1, 0, 1<<20 - 2}
	r.agents.script(agentwire.CallExec, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		rest := body
		for _, n := range sizes {
			if err := stdout(out, rest[:n]); err != nil {
				return failedEnd, err
			}
			rest = rest[n:]
		}
		return envelope.End{HasExit: true}, nil
	})
	stream, err := h.streamClient(t, "self-client").Exec(context.Background(),
		connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"cat", "blob"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var got []byte
	exited := false
	for stream.Receive() {
		switch f := stream.Msg().GetFrame().(type) {
		case *hostv1.ExecResponse_Stdout:
			if exited {
				t.Fatal("stdout after the exit")
			}
			got = append(got, f.Stdout...)
		case *hostv1.ExecResponse_ExitCode:
			exited = f.ExitCode == 0
		}
	}
	if err := stream.Err(); err != nil || !exited {
		t.Fatalf("the stream ended exited %v: %v", exited, err)
	}
	if len(got) != len(body) || sha256.Sum256(got) != sha256.Sum256(body) {
		t.Fatalf("%d bytes arrived with another SHA-256, want the %d sent", len(got), len(body))
	}
}

func TestExecRefusals(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	cl := h.streamClient(t, "self-client")
	first := func(q *hostv1.ExecRequest) error {
		stream, err := cl.Exec(context.Background(), connect.NewRequest(q))
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
		}
		return stream.Err()
	}
	for _, tc := range []struct {
		name string
		q    *hostv1.ExecRequest
	}{
		{"no argv", &hostv1.ExecRequest{Id: rec.ID}},
		{"a request over 64 KiB", &hostv1.ExecRequest{Id: rec.ID,
			Argv: []string{strings.Repeat("a", envelope.MaxRequest)}}},
		{"a bad id", &hostv1.ExecRequest{Id: "vm-nope", Argv: []string{"true"}}},
	} {
		if _, code := refusal(t, first(tc.q)); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("an exec with %s answered %v, want invalid", tc.name, code)
		}
	}
	if _, ok := r.agents.last(agentwire.CallExec); ok {
		t.Error("a refused exec reached the agent")
	}
	// the agent's own codes come back as refusals, internal as plain internal
	for code, want := range map[byte]struct {
		connect connect.Code
		refusal hostv1.RefusalCode
	}{
		envelope.CodeInvalid: {connect.CodeInvalidArgument,
			hostv1.RefusalCode_REFUSAL_CODE_INVALID},
		envelope.CodeNotFound: {connect.CodeNotFound, hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND},
		envelope.CodeNoSpace: {connect.CodeResourceExhausted,
			hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE},
		envelope.CodeInternal: {connect.CodeInternal, 0},
	} {
		r.agents.script(agentwire.CallExec, func(context.Context, records.Record,
			agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
			return envelope.End{Code: code}, nil
		})
		err := first(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"nope"}})
		if c, rc := refusal(t, err); c != want.connect || rc != want.refusal {
			t.Errorf("an end of code %d answered %v %v, want %v %v", code, c, rc, want.connect,
				want.refusal)
		}
	}
	// a helper that failed the call, or sent stdout after nothing, is internal
	r.agents.script(agentwire.CallExec, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return failedEnd, errors.New("helper: the call failed as internal, reason 1")
	})
	if c, rc := refusal(t, first(&hostv1.ExecRequest{Id: rec.ID,
		Argv: []string{"x"}})); c != connect.CodeInternal || rc != 0 {
		t.Errorf("a failed helper answered %v %v", c, rc)
	}
	r.agents.script(agentwire.CallExec, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{}, nil
	})
	if c, _ := refusal(t, first(&hostv1.ExecRequest{Id: rec.ID,
		Argv: []string{"x"}})); c != connect.CodeInternal {
		t.Errorf("an exec end with no exit answered %v, want internal", c)
	}
}

func TestAnOpenCallHoldsItsVMAwake(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	release := make(chan struct{})
	r.agents.script(agentwire.CallExec, func(ctx context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		if err := stdout(out, []byte("working")); err != nil {
			return failedEnd, err
		}
		select {
		case <-release:
			return envelope.End{HasExit: true}, nil
		case <-ctx.Done():
			return failedEnd, ctx.Err()
		}
	})
	stream, err := h.streamClient(t, "self-client").Exec(context.Background(),
		connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"sleep", "600"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if !stream.Receive() {
		t.Fatal(stream.Err())
	}
	// a quiet guest with an exec open for ten minutes is no idle VM, not even a balloon's
	r.clearLog()
	for range 10 {
		r.advance(61 * time.Second)
		r.core.Sweep()
		if r.core.paused(rec.ID) {
			t.Fatal("the core paused a VM with an exec open")
		}
	}
	if got := r.steps(); slices.ContainsFunc(got, func(s string) bool {
		return strings.HasPrefix(s, "balloon ") || s == "pause"
	}) {
		t.Fatalf("the sweeps began a pause of a VM with an exec open: %v", got)
	}
	close(release)
	for stream.Receive() {
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for r.core.calls(rec.ID) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the core still holds the ended call")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// idle_after counts from the call's end
	r.advance(30 * time.Second)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("the VM paused before idle_after from its last call")
	}
	r.advance(31 * time.Second)
	r.core.Sweep()
	if !r.core.paused(rec.ID) {
		t.Fatal("the VM never paused once its call ended")
	}
}

func TestACallDuringTheBalloonFillKeepsTheVMRunning(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	var held *vm
	r.mu.Lock()
	// a call begins while the balloon fills, at the same instant on the rig's clock
	r.onSleep = func() {
		v, err := r.core.hold(rec.ID)
		if err != nil {
			t.Error(err)
			return
		}
		held = v
	}
	r.mu.Unlock()
	r.clearLog()
	r.core.Sweep()
	r.mu.Lock()
	r.onSleep = nil
	r.mu.Unlock()
	if held == nil {
		t.Fatal("the sweep filled no balloon")
	}
	defer r.core.release(held)
	if r.core.paused(rec.ID) || slices.Contains(r.steps(), "pause") ||
		!subsequence(r.steps(), []string{"balloon 1536", "balloon 0"}) {
		t.Fatalf("a call during the fill left paused %v after %v", r.core.paused(rec.ID),
			r.steps())
	}
}

func TestACallEndsWithItsVM(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	running := make(chan struct{})
	r.agents.script(agentwire.CallExec, func(ctx context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, _ func(envelope.Envelope) error) (envelope.End,
		error) {
		close(running)
		<-ctx.Done()
		return failedEnd, ctx.Err()
	})
	done := make(chan error, 1)
	go func() {
		stream, err := h.streamClient(t, "self-client").Exec(context.Background(),
			connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"sleep", "9"}}))
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
		}
		done <- stream.Err()
	}()
	<-running
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
			t.Errorf("an exec whose VM ended answered %v, want not_found", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an exec outlived its VM")
	}
}

// peerAgents is the production Agents whose v.sock peer is never the record's VMM
func peerAgents(t *testing.T) *Agents {
	t.Helper()
	a := NewAgents(prodConfig(t), "/opt/bugnet/host/current/bugnet-host",
		"/sys/fs/cgroup/helpers")
	a.dial = func(_ context.Context, rec records.Record) (*os.File, error) {
		return nil, fmt.Errorf("jail: v.sock: %w: peer pid %d, record pid %d",
			jail.ErrPeerMismatch, rec.PID+1, rec.PID)
	}
	a.start = func(context.Context, string, helper.Spawn) (caller, error) {
		t.Error("a helper started over a socket whose peer is not the VMM")
		return nil, errors.New("no helper")
	}
	return a
}

func TestPeerMismatchEndsAndCordons(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.d.Agents = peerAgents(t)
	h := newHarnessWith(t, r.core, r.store)
	stream, err := h.streamClient(t, "self-client").Exec(context.Background(),
		connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"id"}}))
	if err != nil {
		t.Fatal(err)
	}
	for stream.Receive() {
		t.Errorf("the exec carried %v", stream.Msg())
	}
	if c, rc := refusal(t, stream.Err()); c != connect.CodeInternal || rc != 0 {
		t.Errorf("the exec answered %v, want internal", stream.Err())
	}
	_ = stream.Close()
	got := r.record(rec.ID)
	if got.State != records.StateGone || got.EndReason != records.EndVMMCrash {
		t.Errorf("the VM reads %s %s, want gone vmm_crash", got.State, got.EndReason)
	}
	// the problem lines are the sweep's
	r.core.Sweep()
	host := r.core.Host(r.prod(), testVersion)
	if !host.GetCordoned() {
		t.Error("the host is not cordoned")
	}
	if !slices.ContainsFunc(host.GetProblems(), func(p string) bool {
		return strings.HasPrefix(p, "escape suspected") && strings.Contains(p, rec.ID)
	}) {
		t.Errorf("no escape suspected line names the VM: %q", host.GetProblems())
	}
	if left := r.left(); len(left) != 0 {
		t.Errorf("the escape's end left %v", left)
	}
}

func TestCoreNeverImportsAgentwireReader(t *testing.T) {
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		// the name the file gives the agentwire import, if it imports it at all
		local := ""
		for _, imp := range f.Imports {
			if strings.Trim(imp.Path.Value, `"`) != "github.com/bugnet-sh/bugnet-run/agentwire" {
				continue
			}
			local = "agentwire"
			if imp.Name != nil {
				local = imp.Name.Name
			}
		}
		if local == "" {
			continue
		}
		banned := func(pos token.Pos, name string) {
			switch name {
			case "NewReader", "DecodeJSON", "Reader":
				t.Errorf("%s uses agentwire.%s, the core reads no agent frame or JSON",
					fset.Position(pos), name)
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				if x, ok := n.X.(*ast.Ident); ok && x.Name == local {
					banned(n.Pos(), n.Sel.Name)
				}
				// a selector's own name is never the dot import's
				ast.Inspect(n.X, func(m ast.Node) bool {
					if id, ok := m.(*ast.Ident); ok && local == "." {
						banned(id.Pos(), id.Name)
					}
					return true
				})
				return false
			case *ast.Ident:
				// a dot import names its functions bare
				if local == "." {
					banned(n.Pos(), n.Name)
				}
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no source file of the core was checked")
	}
}

// swept says whether the core's problem lines hold one starting with prefix, after a sweep
func swept(r *rig, prefix string) bool {
	r.core.Sweep()
	return slices.ContainsFunc(r.core.Host(r.prod(), testVersion).GetProblems(),
		func(p string) bool { return strings.HasPrefix(p, prefix) })
}

func TestHelperFailuresAreProblemLines(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	cl := h.streamClient(t, "self-client")
	ctx := context.Background()
	stat := func() error {
		_, err := cl.StatFile(ctx, connect.NewRequest(&hostv1.StatFileRequest{Id: rec.ID,
			Path: "/a"}))
		return err
	}
	// a helper that cannot set itself up fails every call, pings too, which one line names
	setupFails := func(context.Context, records.Record, agentwire.Request, io.Reader,
		func(envelope.Envelope) error) (envelope.End, error) {
		return failedEnd, &helper.FailError{Reason: envelope.FailSetup}
	}
	r.agents.script(agentwire.CallStat, setupFails)
	r.agents.script(agentwire.CallPing, setupFails)
	if c, _ := refusal(t, stat()); c != connect.CodeInternal {
		t.Errorf("a helper that failed its setup answered %v", c)
	}
	if !swept(r, "core helper setup: ") {
		t.Error("no line names helpers failing their setup")
	}
	// a call whose helper's group stayed answers its end, and the group is a line till removed
	r.agents.script(agentwire.CallPing, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{}, nil
	})
	group := filepath.Join(t.TempDir(), "helper-201000-ab")
	if err := os.MkdirAll(filepath.Join(group, "busy"), 0o755); err != nil {
		t.Fatal(err)
	}
	r.agents.script(agentwire.CallStat, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		if err := entryOut(out, envelope.Entry{Path: "/a", Regular: true}); err != nil {
			return failedEnd, err
		}
		return envelope.End{}, &helper.CloseError{Group: group,
			Err: errors.New("remove: busy")}
	})
	if err := stat(); err != nil {
		t.Errorf("a call whose helper's group stayed answered %v", err)
	}
	// the clean pings of the sweep cleared the setup line, the group stays one
	if swept(r, "core helper setup: ") || !swept(r, "core helper groups: 1 left") {
		t.Errorf("the lines after a group stayed: %q", r.core.Problems())
	}
	if err := os.Remove(filepath.Join(group, "busy")); err != nil {
		t.Fatal(err)
	}
	if swept(r, "core helper ") {
		t.Errorf("a removed group left a line: %q", r.core.Problems())
	}
	if _, err := os.Stat(group); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the sweep did not remove the group: %v", err)
	}
}
