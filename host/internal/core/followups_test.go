package core

import (
	"context"
	"crypto/tls"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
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
