package core

import (
	"context"
	"crypto/tls"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// TestRefreshRacesTheTeardown reads the VMs' groups while an end removes a slot, race free
func TestRefreshRacesTheTeardown(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	// a reading that takes no rig lock, so nothing but the core's own locks orders the two
	r.core.d.Host = quietHost{}
	done := make(chan struct{})
	var once sync.Once
	r.mu.Lock()
	r.onStep = func(name string) {
		if name != "remove scope" {
			return
		}
		once.Do(func() {
			started, now := make(chan struct{}), r.clock()
			go func() {
				close(started)
				r.core.refresh(now)
				close(done)
			}()
			<-started
			// the refresh reads the slot while the teardown goes on, nothing orders the two
			time.Sleep(20 * time.Millisecond)
		})
	}
	r.mu.Unlock()
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	<-done
}

// quietHost reads a fixed host and logs nothing
type quietHost struct{}

func (quietHost) Read() (admit.Reading, error) {
	return admit.Reading{TotalMiB: 15958, MemAvailableMiB: 12000}, nil
}

// TestATickWhosePauseFailedResumes resumes a VMM whose re-pause errored, as it may have taken
func TestATickWhosePauseFailedResumes(t *testing.T) {
	r := newRig(t)
	rec := pausedVM(t, r)
	r.advance(30 * time.Second)
	r.clearLog()
	r.mu.Lock()
	r.fail = "pause"
	r.mu.Unlock()
	r.core.Second()
	r.mu.Lock()
	r.fail = ""
	r.mu.Unlock()
	if got := r.steps(); !subsequence(got, []string{"resume", "pause", "resume", "balloon 0"}) {
		t.Fatalf("a tick whose pause failed did %v, want a resume after the pause", got)
	}
	if r.core.paused(rec.ID) || r.record(rec.ID).Paused {
		t.Error("the VM reads paused after its tick's pause failed")
	}
}

// TestADegradedVMNeverIdlePauses keeps a degraded VM running, so the sweep's pings can heal it
func TestADegradedVMNeverIdlePauses(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.setSilent(true)
	r.advance(31 * time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State != records.StateDegraded {
		t.Fatalf("31 s of silence reads %s", got.State)
	}
	r.advance(40 * time.Second)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("a degraded VM paused as idle, where no ping reaches it")
	}
	r.setSilent(false)
	r.advance(10 * time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State != records.StateRunning {
		t.Errorf("an agent that answers again leaves the VM %s", got.State)
	}
}

// TestARolledBackChangeIsWrittenAgain writes the record back once a racing write took the change
func TestARolledBackChangeIsWrittenAgain(t *testing.T) {
	for _, call := range []string{"SetLifetime", "OpenGate"} {
		t.Run(call, func(t *testing.T) {
			r := newRig(t)
			rec := r.create(r.prod(), "k1", "2x2", time.Hour)
			old := r.record(rec.ID)
			mend := breakStore(t, r, rec.ID)
			var once sync.Once
			r.core.saved = func(id string, err error) {
				if err == nil {
					return
				}
				once.Do(func() {
					// another writer takes the record between the refusal and the rollback
					mend()
					_ = r.core.save(r.core.live(id))
				})
			}
			var err error
			switch call {
			case "SetLifetime":
				err = r.core.SetLifetime(r.prod(), rec.ID, r.clock().Add(3*time.Hour))
			default:
				_, err = r.core.OpenGate(context.Background(), r.prod(), rec.ID, 8080)
			}
			r.core.saved = nil
			if err == nil {
				t.Fatalf("%s answered nil with its write refused", call)
			}
			r.advance(10 * time.Second)
			r.core.Sweep()
			got := r.record(rec.ID)
			if !got.ExpiresAt.Equal(old.ExpiresAt) || got.RouteTokenHash != old.RouteTokenHash ||
				got.GatePort != old.GatePort {
				t.Errorf("the disk holds expiry %s, token %q, port %d the caller was told failed",
					got.ExpiresAt, got.RouteTokenHash, got.GatePort)
			}
		})
	}
}

// TestIdleSkipsAVMWhoseRecordIsOwed fills no balloon for a pause whose write would be refused too
func TestIdleSkipsAVMWhoseRecordIsOwed(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	mend := breakStore(t, r, rec.ID)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("a VM paused with its pause write refused")
	}
	r.advance(10 * time.Second)
	r.clearLog()
	r.core.Sweep()
	if got := r.steps(); slices.Contains(got, "balloon 1536") {
		t.Errorf("a VM whose record is owed filled its balloon again: %v", got)
	}
	mend()
	for range 2 {
		r.advance(10 * time.Second)
		r.core.Sweep()
	}
	if !r.core.paused(rec.ID) || !r.record(rec.ID).Paused {
		t.Error("the VM did not pause once its record was written")
	}
}

// TestPruneKeepsATombWhoseSlotStands keeps the record that names a slot still held for its VM
func TestPruneKeepsATombWhoseSlotStands(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.slots.setStuck(true)
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err == nil {
		t.Fatal("an end whose netns stays answered nil")
	}
	r.advance(25 * time.Hour)
	r.core.Sweep()
	if _, ok, err := r.store.Get(rec.ID); err != nil || !ok {
		t.Fatalf("a tombstone whose slot stands was pruned: %v %v", ok, err)
	}
	r.slots.setStuck(false)
	r.core.Sweep()
	if r.core.slotsHeld() != 0 {
		t.Errorf("%d slots held once the teardown went through", r.core.slotsHeld())
	}
}

// TestHandshakeRefusesWhatNoTCPPinNames reads a TLS alert before any HTTP byte, unless pinned
func TestHandshakeRefusesWhatNoTCPPinNames(t *testing.T) {
	h := newHarness(t)
	dial := func(name string) error {
		c, err := tls.Dial("tcp", h.srv.Addr, &tls.Config{MinVersion: tls.VersionTLS13,
			RootCAs: h.pki.pool, ServerName: "h1.test", NextProtos: []string{"h2"},
			Certificates: []tls.Certificate{h.certs[name]}})
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		// in TLS 1.3 the server checks the client's certificate after the client's handshake ends
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = c.Read(make([]byte, 1))
		return err
	}
	// a stranger no pin names, and lab whose pin binds it to the root socket alone
	for _, name := range []string{"stranger", "lab"} {
		if err := dial(name); err == nil || !strings.Contains(err.Error(), "remote error: tls") {
			t.Errorf("%s: the handshake or first read gave %v, want a TLS alert", name, err)
		}
	}
	if err := dial("self-client"); err != nil {
		t.Errorf("self-client from its source reads no first byte: %v", err)
	}
}

// TestInternalErrorsTellOnlyTheProductionRouter gives any other caller a fixed internal text
func TestInternalErrorsTellOnlyTheProductionRouter(t *testing.T) {
	h := newHarness(t)
	raw := "open /var/lib/bugnet-host/vms/vm-0c45bdf629864c504b02.json: no such file or directory"
	for _, c := range []struct {
		name string
		err  error
		want hostv1.RefusalCode
	}{
		{"a plain error", errors.New(raw), 0},
		{"create_failed", Refuse(hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED,
			"the create of vm-0c45bdf629864c504b02 failed: %s", raw),
			hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED},
	} {
		h.vms.mu.Lock()
		h.vms.createErr = c.err
		h.vms.mu.Unlock()
		_, err := h.create(t, h.client(t, "dev-client"), "dev", "k1")
		code, rc := refusal(t, err)
		if code != connect.CodeInternal || rc != c.want || strings.Contains(err.Error(), "vm-") ||
			strings.Contains(err.Error(), "/var/lib") {
			t.Errorf("%s: dev-client reads %v, %v: %v", c.name, code, rc, err)
		}
		_, err = h.create(t, h.client(t, "self-client"), "main", "k1")
		if code, rc := refusal(t, err); code != connect.CodeInternal || rc != c.want ||
			!strings.Contains(err.Error(), raw) {
			t.Errorf("%s: self-client reads %v, %v: %v", c.name, code, rc, err)
		}
	}
}

// TestEnterRefusesACallWithNoIdentity answers unauthenticated where the check never ran
func TestEnterRefusesACallWithNoIdentity(t *testing.T) {
	s := NewServer(Deps{VMs: &fakeVMs{}})
	ctx := context.Background()
	id := records.VMID(SelfClient, MainDeployment, "k1")
	errs := map[string]error{}
	_, errs["CreateVM"] = s.CreateVM(ctx, connect.NewRequest(&hostv1.CreateVMRequest{}))
	_, errs["GetVM"] = s.GetVM(ctx, connect.NewRequest(&hostv1.GetVMRequest{Id: id}))
	_, errs["DestroyVM"] = s.DestroyVM(ctx, connect.NewRequest(&hostv1.DestroyVMRequest{Id: id}))
	_, errs["Host"] = s.Host(ctx, connect.NewRequest(&hostv1.HostRequest{}))
	_, errs["OpenGate"] = s.OpenGate(ctx, connect.NewRequest(&hostv1.OpenGateRequest{Id: id,
		Port: 80}))
	for name, err := range errs {
		if connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Errorf("%s with no caller on its context answers %v", name, err)
		}
	}
}

// foreignVMs answers another caller's record for every read, a fault vmFor must catch
type foreignVMs struct{ *fakeVMs }

func (f foreignVMs) foreign(r records.Record, err error) (records.Record, error) {
	r.Client, r.Deployment = "dev-client", "dev"
	r.ID = records.VMID(r.Client, r.Deployment, r.Key)
	return r, err
}

func (f foreignVMs) Get(c Caller, id string) (records.Record, error) {
	return f.foreign(f.fakeVMs.Get(c, id))
}

func (f foreignVMs) Wait(ctx context.Context, c Caller, id string) (records.Record, error) {
	return f.foreign(f.fakeVMs.Wait(ctx, c, id))
}

func (f foreignVMs) Create(ctx context.Context, c Caller,
	req *hostv1.CreateVMRequest) (records.Record, error) {
	return f.foreign(f.fakeVMs.Create(ctx, c, req))
}

// TestVMForRefusesARecordOfAnotherCaller answers internal when the core hands back a foreign VM
func TestVMForRefusesARecordOfAnotherCaller(t *testing.T) {
	store, err := records.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := newHarnessWith(t, foreignVMs{&fakeVMs{store: store}}, store)
	cl := h.client(t, "self-client")
	if _, err := h.create(t, cl, "main", "k1"); connect.CodeOf(err) != connect.CodeInternal {
		t.Errorf("CreateVM answering a foreign VM gives %v", err)
	}
	id := records.VMID(SelfClient, MainDeployment, "k1")
	_, err = cl.GetVM(context.Background(), connect.NewRequest(&hostv1.GetVMRequest{Id: id}))
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Errorf("GetVM answering a foreign VM gives %v", err)
	}
	_, err = cl.WaitVM(context.Background(), connect.NewRequest(&hostv1.WaitVMRequest{Id: id}))
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Errorf("WaitVM answering a foreign VM gives %v", err)
	}
}

// noOut takes no envelope
func noOut(envelope.Envelope) error { return nil }

// TestAFailedCallKeepsItsErrorAndItsGroup records the group a failed call's helper left
func TestAFailedCallKeepsItsErrorAndItsGroup(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	group := filepath.Join(t.TempDir(), "helper-201000-ab")
	if err := os.MkdirAll(filepath.Join(group, "busy"), 0o755); err != nil {
		t.Fatal(err)
	}
	r.agents.script(agentwire.CallStat, func(context.Context, records.Record, agentwire.Request,
		io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return failedEnd, errors.Join(errors.New("helper: EOF"),
			&helper.CloseError{Group: group, Err: errors.New("remove: busy")})
	})
	_, err := r.core.Call(context.Background(), rec.ID, agentwire.Request{
		Call: agentwire.CallStat, Path: "/a"}, nil, noOut)
	if err == nil || !strings.Contains(err.Error(), "EOF") {
		t.Errorf("a failed call whose group stayed answered %v", err)
	}
	if !swept(r, "core helper groups: 1 left") {
		t.Errorf("no line names the group the failed call left: %q", r.core.Problems())
	}
	if err := os.Remove(filepath.Join(group, "busy")); err != nil {
		t.Fatal(err)
	}
	if swept(r, "core helper groups") {
		t.Errorf("the sweep kept the group's line: %q", r.core.Problems())
	}
}

// TestAFailedDeflateIsMadeAgain retries a deflate a wake could not make until it is made
func TestAFailedDeflateIsMadeAgain(t *testing.T) {
	for _, by := range []string{"the next call", "the sweep"} {
		t.Run(by, func(t *testing.T) {
			r := newRig(t)
			rec := pausedVM(t, r)
			ping := agentwire.Request{Call: agentwire.CallPing}
			r.mu.Lock()
			r.fail = "balloon 0"
			r.mu.Unlock()
			r.clearLog()
			if _, err := r.core.Call(context.Background(), rec.ID, ping, nil,
				noOut); err != nil {
				t.Fatalf("a call after a failed deflate: %v", err)
			}
			if !swept(r, "core wake "+rec.ID) {
				t.Fatalf("no line for the failed deflate: %q", r.core.Problems())
			}
			r.mu.Lock()
			r.fail = ""
			r.mu.Unlock()
			r.clearLog()
			if by == "the next call" {
				if _, err := r.core.Call(context.Background(), rec.ID, ping, nil,
					noOut); err != nil {
					t.Fatal(err)
				}
			}
			if swept(r, "core wake "+rec.ID) || !slices.Contains(r.steps(), "balloon 0") {
				t.Errorf("%s made no deflate, steps %v, lines %q", by, r.steps(),
					r.core.Problems())
			}
			r.clearLog()
			r.core.Sweep()
			if slices.Contains(r.steps(), "balloon 0") {
				t.Errorf("a deflate made once ran again: %v", r.steps())
			}
		})
	}
}

// TestAPeerMismatchInACreateEndsItAsAnEscape ends the create vmm_crash and cordons the host
func TestAPeerMismatchInACreateEndsItAsAnEscape(t *testing.T) {
	r := newRig(t)
	r.core.d.Agents = peerAgents(t)
	q := req("k1", "2x2", time.Hour)
	_, err := r.core.Create(context.Background(), r.prod(), q)
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED {
		t.Fatalf("the create answered %v, want create_failed", err)
	}
	id := records.VMID(SelfClient, MainDeployment, "k1")
	if got := r.record(id); got.State != records.StateGone ||
		got.EndReason != records.EndVMMCrash {
		t.Errorf("the VM reads %s %s, want gone vmm_crash", got.State, got.EndReason)
	}
	r.core.Sweep()
	host := r.core.Host(r.prod(), testVersion)
	if !host.GetCordoned() || !hasLine(host.GetProblems(), "escape suspected: VM "+id) {
		t.Errorf("cordoned %v, lines %q", host.GetCordoned(), host.GetProblems())
	}
	if left := r.left(); len(left) != 0 {
		t.Errorf("the create's end left %v", left)
	}
}

// TestAnotherCallersIDIsNotFoundWhateverItsInput checks the VM before the input
func TestAnotherCallersIDIsNotFoundWhateverItsInput(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	cl := h.streamClient(t, "dev-client")
	ctx := context.Background()
	errs := map[string]error{}
	exec := func(q *hostv1.ExecRequest) error {
		s, err := cl.Exec(ctx, connect.NewRequest(q))
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		for s.Receive() {
		}
		return s.Err()
	}
	errs["exec with no argv"] = exec(&hostv1.ExecRequest{Id: rec.ID})
	errs["exec over 64 KiB"] = exec(&hostv1.ExecRequest{Id: rec.ID,
		Argv: []string{strings.Repeat("a", envelope.MaxRequest)}})
	_, errs["read past the largest file"] = cl.ReadFile(ctx, connect.NewRequest(
		&hostv1.ReadFileRequest{Id: rec.ID, Path: "/a", Offset: 1 << 63, Length: 1}))
	or, err := cl.OpenReader(ctx, connect.NewRequest(&hostv1.OpenReaderRequest{Id: rec.ID,
		Path: "/a", Offset: 1 << 63}))
	if err == nil {
		for or.Receive() {
		}
		err = or.Err()
		_ = or.Close()
	}
	errs["open_read past the largest file"] = err
	ow := cl.OpenWriter(ctx)
	_ = ow.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Header{
		Header: &hostv1.WriterHeader{Id: rec.ID, Path: "/a", Sha256: []byte{1, 2, 3}}}})
	_, errs["open_write with a short sum"] = ow.CloseAndReceive()
	for name, err := range errs {
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
			t.Errorf("%s on another caller's VM answered %v, want not_found", name, err)
		}
	}
	if _, ok := r.agents.last(agentwire.CallExec); ok {
		t.Error("another caller's exec reached the agent")
	}
}

// TestRequestsAreCheckedOnce finds one CheckRequest in the core's code, and none in Agents
func TestRequestsAreCheckedOnce(t *testing.T) {
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var where []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "CheckRequest" {
					where = append(where, fn.Name.Name)
				}
				return true
			})
		}
	}
	if !slices.Equal(where, []string{"run"}) {
		t.Errorf("CheckRequest runs in %v, want the server's run alone", where)
	}
}

// TestHelperSetupClearsByItsOwnSlot keeps the setup line until a call of the failing slot works
func TestHelperSetupClearsByItsOwnSlot(t *testing.T) {
	r := newRig(t)
	a := r.create(r.prod(), "a", "2x2", time.Hour)
	b := r.create(r.prod(), "b", "2x2", time.Hour)
	var mu sync.Mutex
	failing := map[string]bool{a.ID: true}
	setup := func(_ context.Context, rec records.Record, _ agentwire.Request, _ io.Reader,
		_ func(envelope.Envelope) error) (envelope.End, error) {
		mu.Lock()
		defer mu.Unlock()
		if failing[rec.ID] {
			return failedEnd, &helper.FailError{Reason: envelope.FailSetup}
		}
		return envelope.End{}, nil
	}
	r.agents.script(agentwire.CallStat, setup)
	r.agents.script(agentwire.CallPing, setup)
	stat := agentwire.Request{Call: agentwire.CallStat, Path: "/a"}
	_, _ = r.core.Call(context.Background(), a.ID, stat, nil, noOut)
	if _, err := r.core.Call(context.Background(), b.ID, stat, nil, noOut); err != nil {
		t.Fatal(err)
	}
	r.core.mu.Lock()
	_, noted := r.core.notes["helper setup"]
	r.core.mu.Unlock()
	if !noted || !swept(r, "core helper setup: ") {
		t.Errorf("another slot's call cleared the setup line: %q", r.core.Problems())
	}
	mu.Lock()
	failing[a.ID] = false
	mu.Unlock()
	if swept(r, "core helper setup: ") {
		t.Errorf("the slot's own calls work and the line stays: %q", r.core.Problems())
	}
}

// TestAReadPastItsLengthSaysSo names the fault of a read the agent sent too much for
func TestAReadPastItsLengthSaysSo(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.agents.script(agentwire.CallRead, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		for _, s := range []string{"abc", "de"} {
			if err := out(envelope.Envelope{Kind: envelope.KindData,
				Body: []byte(s)}); err != nil {
				return failedEnd, err
			}
		}
		return envelope.End{}, nil
	})
	_, err := h.client(t, "self-client").ReadFile(context.Background(), connect.NewRequest(
		&hostv1.ReadFileRequest{Id: rec.ID, Path: "/a", Length: 4}))
	if err == nil || !strings.Contains(err.Error(), "past its length 4") {
		t.Errorf("a read of 5 bytes for 4 answered %v", err)
	}
}

// TestAgentsMadeWithoutNewAgentsFailClosed refuses a call with no dial, start or slot bound
func TestAgentsMadeWithoutNewAgentsFailClosed(t *testing.T) {
	rec := records.Record{ID: "vm-0123456789abcdef0123", PID: 4001, Slot: 0,
		Jail: "/run/bugnet-host/jail/bn0-00000001/firecracker/bn0-00000001/root"}
	ping := agentwire.Request{Call: agentwire.CallPing}
	if _, err := (&Agents{MaxVMs: 512}).Call(context.Background(), rec, ping, nil,
		noOut); err == nil {
		t.Error("Agents with no dial or start answered nil")
	}
	a := NewAgents(prodConfig(t), "/opt/bugnet/host/current/bugnet-host", "/helpers")
	a.MaxVMs = 0
	a.dial = func(context.Context, records.Record) (*os.File, error) {
		t.Error("Agents with no slot bound dialed")
		return nil, errors.New("no dial")
	}
	if _, err := a.Call(context.Background(), rec, ping, nil, noOut); err == nil {
		t.Error("Agents with no slot bound answered nil")
	}
}

// TestCordonsOutliveARestartAndAReboot keeps an escape's and the operator's cordon to an uncordon
func TestCordonsOutliveARestartAndAReboot(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		cordon     func(r *rig)
	}{
		{"an escape", "escape suspected", func(r *rig) {
			a := r.create(r.prod(), "a", "2x2", time.Hour)
			r.core.EscapeSuspected(a.ID, errors.New("v.sock peer pid 9, record pid 8"))
		}},
		{"the operator", "disk swap", func(r *rig) { r.core.Cordon("disk swap") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			tc.cordon(r)
			restart := func() {
				r.core.Close()
				r.core = r.newCore()
				r.core.Sweep()
			}
			refused := func(when string) {
				t.Helper()
				rec, err := r.core.Create(context.Background(), r.prod(),
					req("k-"+strings.ReplaceAll(when, " ", "-"), "2x2", time.Hour))
				if err == nil {
					// a VM a wrong create made would hold the window on a clock that never moves
					_ = r.core.Destroy(context.Background(), r.prod(), rec.ID, records.EndDestroyed)
				}
				if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED ||
					!strings.Contains(err.Error(), tc.want) {
					t.Errorf("%s a create answered %v, want cordoned for %s", when, err, tc.want)
				}
			}
			restart()
			refused("after a restart")
			// the window's run reboots the host, and the core starts in a new boot
			r.facts.mu.Lock()
			r.facts.reboot = true
			r.facts.mu.Unlock()
			if _, err := r.core.RunWindow(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			r.facts.mu.Lock()
			r.facts.reboot, r.facts.boot = false, "boot-2"
			r.facts.mu.Unlock()
			restart()
			refused("after the window's reboot")
			// an uncordon alone clears them, and a restart keeps that
			r.core.Uncordon()
			restart()
			r.create(r.prod(), "k-open", "2x2", time.Hour)
		})
	}
}

// TestUnreadCordonsCordon cordons a core whose saved cordons do not read, an uncordon mending it
func TestUnreadCordonsCordon(t *testing.T) {
	r := newRig(t)
	path := r.deps.Cordons.(window.CordonsAt).Path
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	r.core.Close()
	r.core = r.newCore()
	r.core.Sweep()
	_, err := r.core.Create(context.Background(), r.prod(), req("k1", "2x2", time.Hour))
	if codeOf(err) != hostv1.RefusalCode_REFUSAL_CODE_CORDONED ||
		!strings.Contains(err.Error(), "saved cordons do not read") {
		t.Fatalf("a create over unread cordons answered %v", err)
	}
	r.core.Uncordon()
	r.core.Close()
	r.core = r.newCore()
	r.core.Sweep()
	r.create(r.prod(), "k2", "2x2", time.Hour)
	if hasLine(r.core.Problems(), "cordon state") {
		t.Errorf("the cordon state line stays once written: %q", r.core.Problems())
	}
}
