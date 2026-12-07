package self

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
	"github.com/bugnet-sh/bugnet-router/internal/pricing"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/contract"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

// productionSizes are the sizes of spec 2.6 with canary
var productionSizes = []provider.Size{
	{Name: "4x12", Resources: provider.Resources{VCPU: 4, MemoryMiB: 12288, DiskGiB: 100}},
	{Name: "canary", Resources: provider.Resources{VCPU: 1, MemoryMiB: 512, DiskGiB: 4}},
	{Name: "2x2", Resources: provider.Resources{VCPU: 2, MemoryMiB: 2048, DiskGiB: 10}},
	{Name: "2x4", Resources: provider.Resources{VCPU: 2, MemoryMiB: 4096, DiskGiB: 40}},
	{Name: "4x8", Resources: provider.Resources{VCPU: 4, MemoryMiB: 8192, DiskGiB: 10}},
}

// testSettings are production's settings under decision 12.1 b, with the poller at an hour
func testSettings() Settings {
	return Settings{
		GateHost: "h1.hosts.bugnet.sh", ImageVersion: "2026.12.1",
		VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700, MinOrderMicros: 1000, MarkupBP: 1000,
		PollEvery: time.Hour, Sizes: productionSizes,
	}
}

// clock is a router clock a test moves by hand
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// ownedLabels are the labels the router puts on every sandbox it makes
var ownedLabels = map[string]string{"bugnet": "1", "bugnet_deployment": "main"}

// mustCreate makes a 2x2 VM under key and fails the test on an error
func mustCreate(t *testing.T, p *Provider, key string) provider.Ref {
	t.Helper()
	ref, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: key, Size: sizeNamed(t, p, "2x2"), Labels: ownedLabels,
		Lifetime: 15 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return ref
}

func sizeNamed(t *testing.T, p *Provider, name string) provider.Size {
	t.Helper()
	for _, s := range p.Sizes() {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no size %s", name)
	return provider.Size{}
}

// requireError fails unless err is an *Error with code and the given flags
func requireError(t *testing.T, what string, err error, code provider.Code, failOver, unmade bool) {
	t.Helper()
	e, ok := provider.AsError(err)
	if !ok || e.Code != code || e.CanFailOver != failOver || e.Unmade != unmade {
		t.Errorf("%s gave %#v, want code %s, CanFailOver %v, Unmade %v", what, err, code, failOver,
			unmade)
	}
}

// waitFor polls cond for up to 5 s
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

/* Prices and sizes */

func TestHourlyCost(t *testing.T) {
	cases := []struct {
		name            string
		vcpu, mem       int
		vcpuP, gibP, bp int64
		want            int64
	}{
		{"canary b", 1, 512, 900, 700, 1000, 1136},
		{"2x2 b", 2, 2048, 900, 700, 1000, 2909},
		{"2x4 b", 2, 4096, 900, 700, 1000, 4181},
		{"4x8 b", 4, 8192, 900, 700, 1000, 8363},
		{"4x12 b", 4, 12288, 900, 700, 1000, 10909},
		{"2x2 c", 2, 2048, 3500, 1800, 1000, 9636},
		{"rounds to 0 under a high markup", 1, 0, 1, 0, 5000, 1},
		{"nothing at all", 0, 0, 0, 0, 0, 1},
	}
	for _, c := range cases {
		if got := HourlyCost(c.vcpu, c.mem, c.vcpuP, c.gibP, c.bp); got != c.want {
			t.Errorf("%s: HourlyCost(%d, %d, %d, %d, %d) = %d, want %d", c.name, c.vcpu, c.mem,
				c.vcpuP, c.gibP, c.bp, got, c.want)
		}
	}
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	for name, want := range map[string]int64{
		"canary": 1136, "2x2": 2909, "2x4": 4181, "4x8": 8363, "4x12": 10909,
	} {
		if got := p.HourlyCostMicros(sizeNamed(t, p, name)); got != want {
			t.Errorf("HourlyCostMicros(%s) = %d, want %d", name, got, want)
		}
	}
	if got := p.MinPriceMicros(); got != 1000 {
		t.Errorf("MinPriceMicros = %d, want 1000", got)
	}
	if got := p.BillingIncrement(); got != time.Second {
		t.Errorf("BillingIncrement = %s, want 1s", got)
	}
}

func TestSizeFor(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	cases := []struct {
		floor provider.Resources
		want  string
	}{
		{provider.Resources{VCPU: 2, MemoryMiB: 2048, DiskGiB: 10}, "2x2"},
		{provider.Resources{VCPU: 2, MemoryMiB: 4096, DiskGiB: 40}, "2x4"},
		{provider.Resources{VCPU: 4, MemoryMiB: 8192, DiskGiB: 10}, "4x8"},
		{provider.Resources{VCPU: 4, MemoryMiB: 12288, DiskGiB: 100}, "4x12"},
		{provider.Resources{VCPU: 1, MemoryMiB: 512}, "canary"},
		{provider.Resources{VCPU: 1, MemoryMiB: 1024}, "2x2"},
		{provider.Resources{VCPU: 2, MemoryMiB: 512}, "2x2"},
		{provider.Resources{VCPU: 1, MemoryMiB: 512, DiskGiB: 10}, "2x2"},
		{provider.Resources{VCPU: 8, MemoryMiB: 16384, DiskGiB: 100}, ""},
		{provider.Resources{VCPU: 4, MemoryMiB: 12288, DiskGiB: 101}, ""},
		{provider.Resources{VCPU: 1, MemoryMiB: 512, GPUCount: 1}, ""},
		{provider.Resources{GPUModel: "NVIDIA T4"}, ""},
	}
	for _, c := range cases {
		got, ok := p.SizeFor(c.floor)
		if got.Name != c.want || ok != (c.want != "") {
			t.Errorf("SizeFor(%+v) = %q %v, want %q", c.floor, got.Name, ok, c.want)
		}
	}
	var names []string
	for _, s := range p.Sizes() {
		names = append(names, s.Name)
	}
	if want := []string{"canary", "2x2", "2x4", "4x8", "4x12"}; !reflect.DeepEqual(names, want) {
		t.Errorf("Sizes = %v, want %v", names, want)
	}
}

func TestCapabilities(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	want := provider.Capabilities{
		NeedsRunnerUpload: true, MaxLifetime: 24*time.Hour + 7*time.Minute, Arch: "amd64",
		OneSandboxPerKey: true,
	}
	if got := p.Capabilities(); got != want {
		t.Errorf("Capabilities = %+v, want %+v", got, want)
	}
	if p.Name() != "self" {
		t.Errorf("Name = %q, want self", p.Name())
	}
}

/* Lifecycle */

func TestStateMap(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-states")
	ended := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		state  hostv1.VMState
		reason string
		want   provider.Status
	}{
		{hostv1.VMState_VM_STATE_CREATING, "", provider.Status{State: provider.StateStarting}},
		{hostv1.VMState_VM_STATE_RUNNING, "", provider.Status{State: provider.StateRunning}},
		{hostv1.VMState_VM_STATE_DEGRADED, "", provider.Status{State: provider.StateDegraded}},
		{hostv1.VMState_VM_STATE_GONE, "host_reboot", provider.Status{
			State: provider.StateGone, KillReason: "host_reboot", Since: ended,
		}},
	}
	for _, c := range cases {
		f.setVM(t, ref.ID, func(vm *hostv1.VM) {
			vm.State, vm.EndReason, vm.ExpiresAt = c.state, c.reason, nil
			if c.reason != "" {
				vm.EndedAt = timestamppb.New(ended)
			}
		})
		got, err := p.Inspect(t.Context(), ref)
		if err != nil || got.State != c.want.State || got.KillReason != c.want.KillReason ||
			!got.Since.Equal(c.want.Since) {
			t.Errorf("state %v: Inspect gave %+v, %v, want %+v", c.state, got, err, c.want)
		}
	}
	f.setVM(t, ref.ID, func(vm *hostv1.VM) { vm.State = hostv1.VMState(42) })
	if got, err := p.Inspect(t.Context(), ref); err == nil {
		t.Errorf("an unknown state gave %+v and no error", got)
	}
	never := provider.Ref{Provider: "self", ID: "vm-00000000000000000000"}
	if got, err := p.Inspect(t.Context(), never); err != nil || got.State != provider.StateGone {
		t.Errorf("a VM the daemon does not know gave %+v, %v, want gone and no error", got, err)
	}
}

func TestErrorMap(t *testing.T) {
	cases := []struct {
		name             string
		err              error
		code             provider.Code
		failOver, unmade bool
	}{
		{"no_room", refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM, "full"),
			provider.CodeCapacity, true, true},
		{"cordoned", refuse(hostv1.RefusalCode_REFUSAL_CODE_CORDONED, "cordoned"),
			provider.CodeCapacity, true, true},
		{"template_missing", refuse(hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING, "none"),
			provider.CodeCapacity, true, true},
		{"not_found", refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "gone"),
			provider.CodeNotFound, false, true},
		{"invalid", refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "bad size"),
			provider.CodeInvalid, false, true},
		{"no_space", refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE, "full disk"),
			provider.CodeNoSpace, false, true},
		{"deployment_quota", refuse(hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA, "cap"),
			provider.CodeQuota, true, true},
		{"create_failed", refuse(hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED, "torn down"),
			provider.CodeInternal, true, true},
		{"an unknown refusal code", refuse(hostv1.RefusalCode(99), "new"),
			provider.CodeInternal, false, false},
		{"an answer with no refusal", connect.NewError(connect.CodeInternal,
			errors.New("handler failed")), provider.CodeInternal, false, false},
		{"a refusal of the caller", connect.NewError(connect.CodePermissionDenied,
			errors.New("not from this address")), provider.CodeInternal, false, false},
	}
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	for i, c := range cases {
		f.fail("CreateVM", c.err)
		_, err := p.Create(t.Context(), provider.CreateRequest{
			IdempotencyKey: "key-err-" + c.name, Size: sizeNamed(t, p, "2x2"),
			Labels: ownedLabels, Lifetime: 15 * time.Minute,
		})
		requireError(t, c.name+" on CreateVM", err, c.code, c.failOver, c.unmade)
		// Only the daemon's admission refusals stay out of the router's breaker
		admission := c.code == provider.CodeCapacity
		if e, _ := provider.AsError(err); e.Admission != admission {
			t.Fatalf("%s: Admission %v, want %v", c.name, e.Admission, admission)
		}
		if n := f.count("CreateVM"); n != i+1 {
			t.Fatalf("%s: the fake saw %d creates, want %d", c.name, n, i+1)
		}
	}
	ref := mustCreate(t, p, "key-err-later")
	f.fail("SetLifetime", refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "gone"))
	err := p.SetLifetime(t.Context(), ref, time.Now().Add(time.Hour))
	requireError(t, "not_found on SetLifetime", err, provider.CodeNotFound, false, false)
	f.fail("WriteFile", refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE, "full disk"))
	err = p.WriteFile(t.Context(), ref, "/tmp/x", []byte("x"), 0o644)
	requireError(t, "no_space on WriteFile", err, provider.CodeNoSpace, false, false)
	f.fail("Exec", refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "gone"))
	stream, err := p.Exec(t.Context(), ref, provider.ExecSpec{Argv: []string{"true"}})
	if err == nil {
		_, err = io.ReadAll(stream)
		_ = stream.Close()
	}
	requireError(t, "not_found on Exec", err, provider.CodeNotFound, false, false)
}

func TestCreateOutcomeUnknown(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	f.abort("CreateVM")
	req := provider.CreateRequest{
		IdempotencyKey: "key-lost", Size: sizeNamed(t, p, "2x2"), Labels: ownedLabels,
		Lifetime: 15 * time.Minute,
	}
	_, err := p.Create(t.Context(), req)
	requireError(t, "a reply lost after the request was sent", err, provider.CodeOutcomeUnknown,
		false, false)
	if n := f.count("CreateVM"); n != 1 {
		t.Errorf("the daemon saw %d creates, want 1", n)
	}

	dead := httptest.NewUnstartedServer(nil)
	dead.EnableHTTP2 = true
	dead.StartTLS()
	client := hostv1connect.NewHostServiceClient(dead.Client(), dead.URL)
	dead.Close()
	q := newOn(t, testSettings(), WithClient(client), pollOff())
	_, err = q.Create(t.Context(), req)
	requireError(t, "a dial failure", err, provider.CodeInternal, true, true)
}

func TestCreateIdempotent(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	first := mustCreate(t, p, "key-once")
	again := mustCreate(t, p, "key-once")
	if first.ID != again.ID || first.Provider != "self" || !strings.HasPrefix(first.ID, "vm-") {
		t.Errorf("two creates with one key gave %+v and %+v", first, again)
	}
	if first.ID != fakeID("main", "key-once") {
		t.Errorf("ref id %s is not the daemon's id %s", first.ID, fakeID("main", "key-once"))
	}
	other := mustCreate(t, p, "key-twice")
	if other.ID == first.ID {
		t.Errorf("two keys gave one id %s", other.ID)
	}
}

func TestCreateSendsVersionAndDeployment(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	labels := map[string]string{"bugnet": "1", "bugnet_deployment": "main", "placement": "pl-1"}
	_, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-sent", Size: sizeNamed(t, p, "2x4"), Labels: labels,
		Lifetime: 25 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := f.lastCreate()
	if got.GetImageVersion() != "2026.12.1" || got.GetDeployment() != "main" ||
		got.GetSize() != "2x4" || got.GetKey() != "key-sent" ||
		got.GetLifetime().AsDuration() != 25*time.Minute ||
		!reflect.DeepEqual(got.GetLabels(), labels) || got.GetEgress() != nil {
		t.Errorf("the daemon received %v", got)
	}

	_, err = p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-image", Size: sizeNamed(t, p, "2x2"), Labels: labels,
		Lifetime: 15 * time.Minute, Image: "2026.12.2",
	})
	if err != nil || f.lastCreate().GetImageVersion() != "2026.12.2" {
		t.Errorf("a create naming an image sent version %q, %v", f.lastCreate().GetImageVersion(),
			err)
	}

	before := f.count("CreateVM")
	empty := testSettings()
	empty.ImageVersion = ""
	q := newOn(t, empty, WithClient(f.client()), pollOff())
	_, err = q.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-noversion", Size: sizeNamed(t, q, "2x2"), Labels: labels,
		Lifetime: 15 * time.Minute,
	})
	requireError(t, "an empty image version", err, provider.CodeInvalid, false, true)
	_, err = p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-nolabel", Size: sizeNamed(t, p, "2x2"),
		Labels: map[string]string{"bugnet": "1"}, Lifetime: 15 * time.Minute,
	})
	requireError(t, "a missing deployment label", err, provider.CodeInvalid, false, true)
	_, err = p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-nosize", Size: provider.Size{Name: "8x16"}, Labels: labels,
		Lifetime: 15 * time.Minute,
	})
	requireError(t, "a size the settings lack", err, provider.CodeInvalid, false, true)
	if n := f.count("CreateVM"); n != before {
		t.Errorf("refused creates reached the daemon %d times", n-before)
	}
}

func TestCreateEgressSent(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	_, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-egress", Size: sizeNamed(t, p, "2x2"), Labels: ownedLabels,
		Lifetime: 15 * time.Minute, Egress: &provider.EgressAllow{
			Hosts: []string{"pypi.org", "egress.bugnet.sh"},
			Proxy: []netip.Addr{netip.MustParseAddr("203.0.113.7")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := f.lastCreate().GetEgress()
	if !reflect.DeepEqual(e.GetHosts(), []string{"pypi.org", "egress.bugnet.sh"}) ||
		!reflect.DeepEqual(e.GetProxy(), []string{"203.0.113.7"}) {
		t.Errorf("the daemon received egress %v", e)
	}
}

func TestCreateOfAFailedTombstoneIsUnmade(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-tomb")
	f.setVM(t, ref.ID, func(vm *hostv1.VM) {
		vm.State, vm.EndReason, vm.EndedAt = hostv1.VMState_VM_STATE_GONE, "create_failed",
			timestamppb.Now()
	})
	_, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-tomb", Size: sizeNamed(t, p, "2x2"), Labels: ownedLabels,
		Lifetime: 15 * time.Minute,
	})
	requireError(t, "a repeat create of a create_failed tombstone", err, provider.CodeInternal,
		true, true)
	f.setVM(t, ref.ID, func(vm *hostv1.VM) { vm.EndReason = "destroyed" })
	again, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-tomb", Size: sizeNamed(t, p, "2x2"), Labels: ownedLabels,
		Lifetime: 15 * time.Minute,
	})
	if err != nil || again.ID != ref.ID {
		t.Errorf("a repeat create of a destroyed tombstone gave %+v, %v, want its ref", again, err)
	}
}

func TestWaitReadyWaitsForRunning(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-wait")
	f.setVM(t, ref.ID, func(vm *hostv1.VM) { vm.State = hostv1.VMState_VM_STATE_CREATING })
	f.mu.Lock()
	f.waitsLeft[ref.ID] = 3
	f.mu.Unlock()
	if err := p.WaitReady(t.Context(), ref); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if n := f.count("WaitVM"); n != 3 {
		t.Errorf("WaitReady called WaitVM %d times, want 3", n)
	}
}

func TestDestroyNeverMadeIsNil(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := provider.Ref{Provider: "self", ID: "vm-00000000000000000000"}
	if err := p.Destroy(t.Context(), ref); err != nil {
		t.Errorf("Destroy of a VM the daemon does not know: %v", err)
	}
}

func TestListOwnedPages(t *testing.T) {
	f := newFakeHost(t)
	f.pageSize = 2
	p := f.provider(t, pollOff())
	want := map[string]bool{}
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		want[mustCreate(t, p, "key-list-"+key).ID] = true
	}
	_, err := p.Create(t.Context(), provider.CreateRequest{
		IdempotencyKey: "key-list-other", Size: sizeNamed(t, p, "2x2"),
		Labels: map[string]string{"bugnet_deployment": "main"}, Lifetime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	gone := mustCreate(t, p, "key-list-gone")
	if err := p.Destroy(t.Context(), gone); err != nil {
		t.Fatal(err)
	}
	owned, err := p.ListOwned(t.Context(), map[string]string{"bugnet": "1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(owned) != len(want) {
		t.Fatalf("ListOwned gave %d VMs, want %d: %+v", len(owned), len(want), owned)
	}
	for _, s := range owned {
		if !want[s.Ref.ID] || s.Ref.Provider != "self" || s.CreatedAt.IsZero() ||
			s.Labels["bugnet"] != "1" || s.State != provider.StateRunning ||
			s.ExpiresAt.IsZero() {
			t.Errorf("ListOwned summary %+v", s)
		}
	}
	if n := f.count("ListVMs"); n != 3 {
		t.Errorf("ListOwned read %d pages, want 3", n)
	}
}

/* Contract */

// deployed labels each create with the deployment, as the router's create paths all do
type deployed struct{ *Provider }

func (d deployed) Create(ctx context.Context, req provider.CreateRequest) (provider.Ref, error) {
	req.Labels = maps.Clone(req.Labels)
	if req.Labels == nil {
		req.Labels = map[string]string{}
	}
	req.Labels[labelDeployment] = "main"
	return d.Provider.Create(ctx, req)
}

func TestSelfContract(t *testing.T) {
	f := newFakeHost(t)
	contract.Run(t, func(t *testing.T) provider.Provider { return deployed{f.provider(t)} })
}

func TestSelfStreamsContract(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	contract.Streams(t, p, mustCreate(t, p, "key-streams"), t.TempDir())
}

func TestSelfListLimit(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	contract.ListLimit(t, p, mustCreate(t, p, "key-limit"), t.TempDir())
}

/* Exec and files */

func TestExecBinaryStdoutExact(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-binary")
	data := make([]byte, 3<<20)
	_, _ = rand.Read(data)
	name := filepath.Join(t.TempDir(), "blob")
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		argv []string
		want []byte
		code int
	}{
		{[]string{"cat", name}, data, 0},
		{[]string{"sh", "-c", `printf 'a\000\377b'; exit 3`}, []byte("a\x00\xffb"), 3},
	} {
		stream, err := p.Exec(t.Context(), ref, provider.ExecSpec{Argv: c.argv})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(stream)
		if err != nil {
			t.Fatalf("read %v: %v", c.argv, err)
		}
		code, err := stream.Wait()
		_ = stream.Close()
		if err != nil || code != c.code || sha256.Sum256(got) != sha256.Sum256(c.want) {
			t.Errorf("%v gave %d bytes, exit %d, %v, want %d bytes and exit %d", c.argv,
				len(got), code, err, len(c.want), c.code)
		}
	}
}

func TestExecSendsCwdAndEnv(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-env")
	dir := t.TempDir()
	stream, err := p.Exec(t.Context(), ref, provider.ExecSpec{
		Argv: []string{"sh", "-c", `printf '%s %s' "$(pwd -P)" "$GREETING"`}, Cwd: dir,
		Env: map[string]string{"GREETING": "hi"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got, err := io.ReadAll(stream)
	resolved, _ := filepath.EvalSymlinks(dir)
	if err != nil || string(got) != resolved+" hi" {
		t.Errorf("exec gave %q, %v, want %q", got, err, resolved+" hi")
	}
	if code, err := stream.Wait(); code != 0 || err != nil {
		t.Errorf("Wait gave %d, %v", code, err)
	}
}

func TestExecLongArgvExact(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-long")
	dir := t.TempDir()
	var b strings.Builder
	for b.Len() < 100_000 {
		b.WriteString("it's \"quoted\" \\ $HOME `id` && <in >out é ✓ '' \n\t")
	}
	word := b.String()
	short := []string{"sh", "-c", `printf '%s' "$1"`, "sh", "short"}
	nul := "a\x00b" + strings.Repeat("x", inlineExecJSON)
	for _, c := range []struct {
		argv    []string
		want    string
		spilled bool
		refused bool
	}{
		{short, "short", false, false},
		{[]string{"sh", "-c", `printf '%s|%s|%s' "$(pwd -P)" "$GREETING" "$1"`, "sh", word},
			"|hi|" + word, true, false},
		{[]string{"sh", "-c", "printf '%s' '" + strings.ReplaceAll(word, "'", `'\''`) + "'"},
			word, true, false},
		// A long word holding NUL goes whole, to be refused as a short one is
		{[]string{"sh", "-c", `printf '%s' "$1"`, "sh", nul}, "", false, true},
	} {
		f.mu.Lock()
		writes := f.calls["WriteFile"]
		f.mu.Unlock()
		stream, err := p.Exec(t.Context(), ref, provider.ExecSpec{
			Argv: c.argv, Cwd: dir, Env: map[string]string{"GREETING": "hi"},
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(stream)
		code, werr := stream.Wait()
		_ = stream.Close()
		want := c.want
		if strings.HasPrefix(want, "|") {
			resolved, _ := filepath.EvalSymlinks(dir)
			want = resolved + want
		}
		if c.refused {
			requireError(t, "a long exec holding NUL", err, provider.CodeInvalid, false, false)
		} else if err != nil || werr != nil || code != 0 || string(got) != want {
			t.Fatalf("an exec of %d argv bytes gave %d bytes, exit %d, %v, %v, want %d bytes",
				len(strings.Join(c.argv, "")), len(got), code, err, werr, len(want))
		}
		f.mu.Lock()
		sent := f.execs[len(f.execs)-1]
		wrote := f.calls["WriteFile"] - writes
		f.mu.Unlock()
		if spilled := !slices.Equal(sent, c.argv); spilled != c.spilled ||
			(wrote != 0) != c.spilled {
			t.Fatalf("the daemon got %d words and %d writes, spilled %v, want spilled %v",
				len(sent), wrote, spilled, c.spilled)
		}
		if c.spilled && (len(sent) != 2 || sent[0] != "/bin/sh" ||
			!strings.HasPrefix(sent[1], spillDir+"/")) {
			t.Fatalf("a spilled exec ran %q", sent)
		}
	}
	if left, err := os.ReadDir(f.spills); err != nil || len(left) != 0 {
		t.Fatalf("the spill folder holds %d files, %v, want none once each script ran", len(left),
			err)
	}
}

func TestOpenReaderCutIsInternal(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-cut")
	name := filepath.Join(t.TempDir(), "cut")
	if err := os.WriteFile(name, bytes.Repeat([]byte("x"), 100), 0o600); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.cutReads = true
	f.mu.Unlock()
	r, err := p.OpenReader(t.Context(), ref, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	got, err := io.ReadAll(r)
	requireError(t, "a read cut 3 bytes short", err, provider.CodeInternal, false, false)
	if !errors.Is(err, io.ErrUnexpectedEOF) || len(got) != 97 {
		t.Errorf("a cut read gave %d bytes and %v", len(got), err)
	}
}

func TestOpenWriterChunksAndSums(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-chunks")
	name := filepath.Join(t.TempDir(), "f")
	data := make([]byte, 600<<10)
	_, _ = rand.Read(data)
	w, err := p.OpenWriter(t.Context(), ref, name,
		provider.WriteSpec{Size: int64(len(data)), Mode: 0o600})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	entry, err := w.Commit(t.Context(), nil)
	if err != nil || entry.Size != int64(len(data)) || !entry.Regular {
		t.Fatalf("Commit gave %+v, %v", entry, err)
	}
	got, _ := os.ReadFile(name)
	if !bytes.Equal(got, data) {
		t.Error("the committed file differs from the bytes written")
	}
	f.mu.Lock()
	chunks := f.chunks
	f.mu.Unlock()
	if !reflect.DeepEqual(chunks, []int{256 << 10, 256 << 10, 88 << 10}) {
		t.Errorf("chunks %v, want 256 KiB at most each", chunks)
	}

	for _, c := range []struct {
		name string
		spec provider.WriteSpec
		sum  []byte
	}{
		{"a wrong commit sum", provider.WriteSpec{Size: 3, Mode: 0o644}, make([]byte, 32)},
		{"a wrong expected sum", provider.WriteSpec{Size: 3, Mode: 0o644,
			SHA256: make([]byte, 32)}, nil},
	} {
		w, err := p.OpenWriter(t.Context(), ref, name, c.spec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("new")); err != nil {
			t.Fatal(err)
		}
		_, err = w.Commit(t.Context(), c.sum)
		requireError(t, c.name, err, provider.CodeInvalid, false, false)
		if got, _ := os.ReadFile(name); !bytes.Equal(got, data) {
			t.Errorf("%s replaced the file", c.name)
		}
	}
}

/* Gate */

func TestGateRouteFromRefAlone(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := provider.Ref{Provider: "self", ID: "vm-0123456789abcdef0123",
		Meta: map[string]string{"_token": "tok"}}
	route, err := p.GateRoute(ref, provider.DefaultGatePort)
	want := provider.GateRoute{BaseURL: "https://h1.hosts.bugnet.sh", Header: map[string]string{
		"Bugnet-Vm": "vm-0123456789abcdef0123", "Bugnet-Route-Token": "tok",
	}}
	if err != nil || !reflect.DeepEqual(route, want) {
		t.Errorf("GateRoute gave %+v, %v, want %+v", route, err, want)
	}
	if f.count("OpenGate") != 0 {
		t.Error("GateRoute called the daemon")
	}
	ref.Meta = nil
	if _, err := p.GateRoute(ref, provider.DefaultGatePort); !errors.Is(err,
		provider.ErrGateUnprepared) {
		t.Errorf("a ref without _token gave %v, want ErrGateUnprepared", err)
	}
	ref.Meta = map[string]string{"_token": "tok"}
	if _, err := p.GateRoute(ref, 0); err == nil {
		t.Error("GateRoute took port 0")
	}
}

func TestPrepareGateToken(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ref := mustCreate(t, p, "key-gate")
	meta, err := p.PrepareGate(t.Context(), ref, provider.DefaultGatePort)
	if err != nil {
		t.Fatal(err)
	}
	if len(meta) != 1 {
		t.Errorf("PrepareGate stored %v, want _token alone", meta)
	}
	raw, err := base64.RawURLEncoding.DecodeString(meta["_token"])
	if err != nil || len(raw) != 32 {
		t.Fatalf("the token %q is not 32 bytes of base64url: %v", meta["_token"], err)
	}
	f.mu.Lock()
	v := f.vms[ref.ID]
	f.mu.Unlock()
	if v.tokenHash != sha256.Sum256(raw) || v.port != provider.DefaultGatePort {
		t.Errorf("the daemon keeps hash %x and port %d", v.tokenHash, v.port)
	}
	if _, err := p.PrepareGate(t.Context(), ref, 70000); err == nil {
		t.Error("PrepareGate took port 70000")
	}
}

func TestRouteTokenSealed(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	ctx := t.Context()
	ref := mustCreate(t, p, "key-seal")
	meta, err := p.PrepareGate(ctx, ref, provider.DefaultGatePort)
	if err != nil {
		t.Fatal(err)
	}
	token := meta["_token"]
	ref.Meta = meta

	url := testenv.DatabaseURL(t)
	if err := store.Migrate(ctx, url); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	_, keys := testenv.DataPlaneKeys(t)
	s := store.New(pool, store.WithRefSealer(keys))
	pl, created, err := s.CreatePlacement(ctx, store.NewPlacement{
		OrderID: "o-self-seal", HandleSHA256: []byte("o-self-seal-handle"), PackageID: "pkg",
	})
	if err != nil || !created {
		t.Fatalf("create placement: %v, %v", created, err)
	}
	now := time.Now()
	if err := s.MarkPlacementReady(ctx, pl.ID, ref, "2x2", now, now.Add(time.Minute),
		nil); err != nil {
		t.Fatal(err)
	}
	var raw string
	err = pool.QueryRow(ctx, `select provider_ref::text from placements where id = $1`,
		pl.ID).Scan(&raw)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(raw, token) {
		t.Fatalf("provider_ref holds the route token in plain text: %s", raw)
	}
	var stored provider.Ref
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(stored.Meta["_token"], "v1.") {
		t.Errorf("_token is stored as %q, want the sealed v1. form", stored.Meta["_token"])
	}
	for k, v := range stored.Meta {
		if k != "_token" && strings.Contains(v, token) {
			t.Errorf("Meta %s holds the token", k)
		}
	}
	back, err := s.PlacementByID(ctx, pl.ID)
	if err != nil || back.ProviderRef.Meta["_token"] != token {
		t.Errorf("the stored ref opens to %+v, %v", back.ProviderRef, err)
	}
	if route, err := p.GateRoute(*back.ProviderRef, provider.DefaultGatePort); err != nil ||
		route.Header["Bugnet-Route-Token"] != token {
		t.Errorf("GateRoute of the stored ref gave %+v, %v", route, err)
	}
}

func TestPushGateCertificate(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t, pollOff())
	cert, key := []byte("-----BEGIN CERTIFICATE-----\n"), []byte("key-pem-bytes")
	if err := p.PushGateCertificate(t.Context(), cert, key); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.certs) != 1 || !bytes.Equal(f.certs[0][0], cert) || !bytes.Equal(f.certs[0][1], key) {
		t.Errorf("the daemon received %q", f.certs)
	}
}

/* Host readings */

// read takes one Host reading at once and fails the test on an error
func read(t *testing.T, p *Provider) {
	t.Helper()
	if err := p.refresh(t.Context()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
}

func TestAdmits(t *testing.T) {
	f := newFakeHost(t)
	c := newClock()
	f.hostNow = c.now
	p := f.provider(t, WithClock(c.now), pollOff())
	small := sizeNamed(t, p, "2x2")
	life := 15 * time.Minute
	if p.Admits(small, life) {
		t.Error("Admits before any reading")
	}
	read(t, p)
	if !p.Admits(small, life) {
		t.Error("a fresh reading with room does not admit")
	}
	if p.Admits(provider.Size{Name: "8x16"}, life) {
		t.Error("a size the daemon does not report admits")
	}

	c.add(30 * time.Second)
	if !p.Admits(small, life) {
		t.Error("a reading 30 s old does not admit")
	}
	c.add(time.Second)
	if p.Admits(small, life) {
		t.Error("a reading 31 s old admits")
	}
	c.add(-time.Minute)
	if p.Admits(small, life) {
		t.Error("a reading taken after now admits")
	}
	c.add(31 * time.Second)

	for _, c := range []struct {
		name   string
		change func(h *hostv1.HostResponse)
	}{
		{"admits false", func(h *hostv1.HostResponse) { h.Sizes[1].Admits = false }},
		{"template not ready", func(h *hostv1.HostResponse) { h.Sizes[1].TemplateReady = false }},
		{"cordoned", func(h *hostv1.HostResponse) { h.Cordoned = true }},
	} {
		f.setHost(c.change)
		read(t, p)
		if p.Admits(small, life) {
			t.Errorf("%s admits", c.name)
		}
		f.resetHost()
	}

	read(t, p)
	if !p.Admits(small, life) {
		t.Error("a fresh reading after the refusals does not admit")
	}
	drain := c.now().Add(20 * time.Minute)
	f.setHost(func(h *hostv1.HostResponse) { h.DrainBy = timestamppb.New(drain) })
	read(t, p)
	if p.Admits(small, 25*time.Minute) {
		t.Error("a life past a future drain_by admits")
	}
	if !p.Admits(small, 20*time.Minute) || !p.Admits(small, life) {
		t.Error("a life that ends by a future drain_by does not admit")
	}
	f.setHost(func(h *hostv1.HostResponse) {
		h.DrainBy = timestamppb.New(c.now().Add(-time.Minute))
	})
	read(t, p)
	if !p.Admits(small, 24*time.Hour) {
		t.Error("a past drain_by is not ignored")
	}
}

func TestAdmitsFalseOnClockSkew(t *testing.T) {
	f := newFakeHost(t)
	c := newClock()
	var skew, trip time.Duration
	var mu sync.Mutex
	// The daemon reads its clock halfway through a call that takes trip on the router's clock
	f.hostNow = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		c.add(trip / 2)
		at := c.now().Add(skew)
		c.add(trip / 2)
		return at
	}
	p := f.provider(t, WithClock(c.now), pollOff())
	small := sizeNamed(t, p, "2x2")
	for _, s := range []struct {
		skew, trip time.Duration
		admits     bool
	}{
		{3 * time.Second, 0, false}, {-3 * time.Second, 0, false}, {2 * time.Second, 0, true},
		{-2 * time.Second, 0, true}, {0, 0, true},
		{0, 3 * time.Second, true}, {0, 5 * time.Second, false},
		{time.Second, 3 * time.Second, false},
	} {
		mu.Lock()
		skew, trip = s.skew, s.trip
		mu.Unlock()
		read(t, p)
		if got := p.Admits(small, 15*time.Minute); got != s.admits {
			t.Errorf("skew %s over a %s call: Admits %v, want %v", s.skew, s.trip, got, s.admits)
		}
		r, ok := p.HostReport()
		if !ok || r.Skew != s.skew.Abs() || r.Slack != s.trip/2 {
			t.Errorf("skew %s over a %s call: HostReport gave skew %s slack %s, %v",
				s.skew, s.trip, r.Skew, r.Slack, ok)
		}
		// The report read through ClockOf is the rule admission uses, as the worker reads it
		if within := ClockOf(r.Skew, r.Slack, r.MaxSkew) == ClockInStep; within != s.admits {
			t.Errorf("skew %s over a %s call: the report's clock reads %v, Admits %v",
				s.skew, s.trip, within, s.admits)
		}
	}
}

func TestClockOf(t *testing.T) {
	const most = 2 * time.Second
	for _, c := range []struct {
		skew, slack time.Duration
		want        Clock
	}{
		{0, 0, ClockInStep},
		{2 * time.Second, 0, ClockInStep},
		{time.Second, time.Second, ClockInStep},
		{time.Second, time.Second + 1, ClockUnsure},
		// Clocks in step over a 4.2 s round trip cannot be told from a skew past the bound
		{0, 2100 * time.Millisecond, ClockUnsure},
		{100 * time.Millisecond, 2100 * time.Millisecond, ClockUnsure},
		{2*time.Second + 1, 0, ClockSkewed},
		{3 * time.Second, time.Millisecond, ClockSkewed},
		// A round trip the router's clock stepped back through adds nothing and takes nothing
		{2 * time.Second, -time.Second, ClockInStep},
		{2*time.Second + 1, -time.Second, ClockSkewed},
	} {
		if got := ClockOf(c.skew, c.slack, most); got != c.want {
			t.Errorf("skew %s slack %s gave %d, want %d", c.skew, c.slack, got, c.want)
		}
	}
}

func TestMaxUntil(t *testing.T) {
	f := newFakeHost(t)
	c := newClock()
	f.hostNow = c.now
	p := f.provider(t, WithClock(c.now), pollOff())
	ref := provider.Ref{Provider: "self", ID: "vm-0123456789abcdef0123"}
	read(t, p)
	if at, ok := p.MaxUntil(ref); ok {
		t.Errorf("MaxUntil with no drain_by gave %s", at)
	}
	drain := c.now().Add(3 * time.Hour)
	f.setHost(func(h *hostv1.HostResponse) { h.DrainBy = timestamppb.New(drain) })
	read(t, p)
	if at, ok := p.MaxUntil(ref); !ok || !at.Equal(drain) {
		t.Errorf("MaxUntil gave %s %v, want %s", at, ok, drain)
	}
	c.add(3*time.Hour + time.Second)
	if at, ok := p.MaxUntil(ref); ok {
		t.Errorf("MaxUntil past drain_by gave %s", at)
	}
}

// healthy reads every provider healthy and fast
type healthy struct{}

func (healthy) Healthy(string) bool           { return true }
func (healthy) ReadyP95(string) time.Duration { return 0 }

func TestMaxWindowEndsByDrainBy(t *testing.T) {
	f := newFakeHost(t)
	c := newClock()
	f.hostNow = c.now
	p := f.provider(t, WithClock(c.now), pollOff())
	reg, err := provider.NewRegistry([]provider.Provider{p}, provider.Features{})
	if err != nil {
		t.Fatal(err)
	}
	e := placement.New(reg, healthy{}, nil)
	small := catalog.Package{
		ID: "small-10m", Resources: provider.Resources{VCPU: 2, MemoryMiB: 2048, DiskGiB: 10},
		Minutes: 10,
	}
	rule := pricing.Rule{MarkupBP: 1000}
	quotes := func(pkg catalog.Package) bool {
		_, ok := e.Quote(placement.Inputs{Package: pkg, Rule: rule})
		return ok
	}
	// longest reads the daemon and gives the longest window of small the engine advertises
	longest := func() int {
		t.Helper()
		read(t, p)
		cs, err := e.Candidates(placement.Inputs{Package: small, Rule: rule})
		if err != nil {
			t.Fatal(err)
		}
		return e.MaxWindow(cs, small.Minutes, 24*60)
	}
	// 24h7m less the 5-minute slack holds the whole 24-hour ceiling
	if got := longest(); got != 24*60 {
		t.Fatalf("with no drain_by the longest window is %d, want 1440", got)
	}
	f.setHost(func(h *hostv1.HostResponse) {
		h.DrainBy = timestamppb.New(c.now().Add(50 * time.Minute))
	})
	most := longest()
	if most != 40 {
		t.Fatalf("drain_by 50 minutes away advertised %d minutes, want 40", most)
	}
	if left, ok := p.DrainIn(); !ok || left != 50*time.Minute {
		t.Errorf("DrainIn gave %s %v, want 50m", left, ok)
	}
	// Every window advertised quotes available, and the next step crosses the drain
	for w := small.Minutes; w <= most+small.Minutes; w += small.Minutes {
		win, _ := small.Window(w)
		if got := quotes(win); got != (w <= most) {
			t.Errorf("%d minutes before a drain_by 50 minutes away quote available %v", w, got)
		}
	}
	// A drain_by behind the router's clock is ignored, as Admits and MaxUntil ignore it
	c.add(50*time.Minute + time.Second)
	if got := longest(); got != 24*60 {
		t.Errorf("past drain_by the longest window is %d, want 1440", got)
	}
	if left, ok := p.DrainIn(); ok {
		t.Errorf("DrainIn past drain_by gave %s", left)
	}
}

func TestReadLimits(t *testing.T) {
	f := newFakeHost(t)
	f.setHost(func(h *hostv1.HostResponse) { h.MaxVms, h.Active = 512, 7 })
	p := f.provider(t, pollOff())
	got, err := p.ReadLimits(t.Context())
	if err != nil || got != (provider.Limits{MaxConcurrent: 512, Active: 7}) {
		t.Errorf("ReadLimits gave %+v, %v", got, err)
	}
	f.fail("Host", connect.NewError(connect.CodeUnavailable, errors.New("down")))
	if _, err := p.ReadLimits(t.Context()); err == nil {
		t.Error("ReadLimits of an unreachable daemon gave no error")
	}
}

func TestHostReport(t *testing.T) {
	f := newFakeHost(t)
	c := newClock()
	f.hostNow = c.now
	p := f.provider(t, WithClock(c.now), pollOff())
	if _, ok := p.HostReport(); ok {
		t.Error("HostReport before any reading")
	}
	drain := c.now().Add(time.Hour)
	f.setHost(func(h *hostv1.HostResponse) {
		h.Problems = []string{"relay certificate expires in 12 days"}
		h.Cordoned, h.CordonReason, h.DrainBy = true, "window", timestamppb.New(drain)
	})
	read(t, p)
	want := provider.HostReport{
		At: c.now(), Problems: []string{"relay certificate expires in 12 days"}, Cordoned: true,
		CordonReason: "window", DrainBy: drain, MaxSkew: 2 * time.Second,
	}
	got, ok := p.HostReport()
	if !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("HostReport gave %+v %v, want %+v", got, ok, want)
	}
	f.fail("Host", connect.NewError(connect.CodeUnavailable, errors.New("down")))
	c.add(5 * time.Second)
	if err := p.refresh(t.Context()); err == nil {
		t.Fatal("a failed read gave no error")
	}
	if got, ok := p.HostReport(); ok || !reflect.DeepEqual(got, want) {
		t.Errorf("after a failed read HostReport gave %+v %v, want the last reading and false",
			got, ok)
	}
	read(t, p)
	if got, ok := p.HostReport(); !ok || !got.At.Equal(c.now()) {
		t.Errorf("a good read after a failed one gave %+v %v", got, ok)
	}
}

func TestPoller(t *testing.T) {
	f := newFakeHost(t)
	p := f.provider(t)
	waitFor(t, "the first reading", func() bool { return f.count("Host") >= 1 })
	ref := mustCreate(t, p, "key-poll")
	waitFor(t, "a reading after the create", func() bool { return f.count("Host") >= 2 })
	if err := p.Destroy(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a reading after the destroy", func() bool { return f.count("Host") >= 3 })
	f.mu.Lock()
	for _, v := range f.versions {
		if v != "2026.12.1" {
			t.Errorf("a Host call named image version %q", v)
		}
	}
	f.mu.Unlock()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("a second Close: %v", err)
	}
	if !testenv.GoroutinesGone("github.com/bugnet-sh/bugnet-router/internal/provider/self.New") {
		t.Error("the poller runs after Close")
	}

	g := newFakeHost(t)
	s := testSettings()
	s.PollEvery = 10 * time.Millisecond
	newOn(t, s, WithClient(g.client()))
	waitFor(t, "readings every PollEvery", func() bool { return g.count("Host") >= 5 })
}

/* Settings and the TLS client */

// pki is a CA with a server and a client pair, written as PEM files
type pki struct {
	dir                                  string
	ca, cert, key, serverCert, serverKey string
	pool                                 *x509.CertPool
	server                               tls.Certificate
}

func newPKI(t *testing.T, serverName string) pki {
	t.Helper()
	dir := t.TempDir()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test host CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	leaf := func(name string, n int64, usage x509.ExtKeyUsage) ([]byte, []byte) {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(n), Subject: pkix.Name{CommonName: name},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			DNSNames: []string{name}, ExtKeyUsage: []x509.ExtKeyUsage{usage},
			KeyUsage: x509.KeyUsageDigitalSignature,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		kDER, _ := x509.MarshalECPrivateKey(k)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDER})
	}
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	sc, sk := leaf(serverName, 2, x509.ExtKeyUsageServerAuth)
	cc, ck := leaf("self-client", 3, x509.ExtKeyUsageClientAuth)
	server, err := tls.X509KeyPair(sc, sk)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return pki{
		dir: dir, ca: write("ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE",
			Bytes: caDER})),
		cert: write("client.pem", cc), key: write("client-key.pem", ck),
		serverCert: write("server.pem", sc), serverKey: write("server-key.pem", sk),
		pool: pool, server: server,
	}
}

func TestNewDialsWithMutualTLS(t *testing.T) {
	k := newPKI(t, "h1.hosts.test")
	f := startFake(t, &tls.Config{
		Certificates: []tls.Certificate{k.server}, ClientCAs: k.pool,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12,
	})
	s := testSettings()
	s.Addr = f.srv.Listener.Addr().String()
	s.ServerName, s.CAFile, s.CertFile, s.KeyFile = "h1.hosts.test", k.ca, k.cert, k.key
	p := newOn(t, s, pollOff())
	got, err := p.ReadLimits(t.Context())
	if err != nil || got.MaxConcurrent != 512 {
		t.Fatalf("ReadLimits over mutual TLS gave %+v, %v", got, err)
	}
	f.mu.Lock()
	protos := f.protos
	f.mu.Unlock()
	if want := []string{"HTTP/2.0 772"}; !reflect.DeepEqual(protos, want) {
		t.Errorf("requests arrived as %v, want HTTP/2 over TLS 1.3 %v", protos, want)
	}

	s.ServerName = "h2.hosts.test"
	wrong := newOn(t, s, pollOff())
	if _, err := wrong.ReadLimits(t.Context()); err == nil {
		t.Error("a server certificate for another name was accepted")
	}
}

func TestClientNeverFollowsRedirects(t *testing.T) {
	k := newPKI(t, "h1.hosts.test")
	s := testSettings()
	s.Addr, s.ServerName, s.CAFile, s.CertFile, s.KeyFile = "127.0.0.1:7443", "h1.hosts.test",
		k.ca, k.cert, k.key
	c, err := httpClient(s)
	if err != nil {
		t.Fatal(err)
	}
	if c.CheckRedirect == nil || !errors.Is(c.CheckRedirect(nil, nil), http.ErrUseLastResponse) ||
		c.Timeout != 0 {
		t.Fatalf("the client follows redirects or has a timeout of %s", c.Timeout)
	}
	tr, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport %T", c.Transport)
	}
	if tr.Proxy != nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS13 ||
		tr.TLSClientConfig.ServerName != "h1.hosts.test" ||
		len(tr.TLSClientConfig.Certificates) != 1 || tr.TLSClientConfig.RootCAs == nil {
		t.Errorf("transport %+v", tr)
	}
	if tr.Protocols == nil || !tr.Protocols.HTTP2() || tr.Protocols.HTTP1() ||
		tr.Protocols.UnencryptedHTTP2() {
		t.Errorf("transport protocols %v, want HTTP/2 over TLS alone", tr.Protocols)
	}
	if tr.HTTP2 == nil || tr.HTTP2.SendPingTimeout != 30*time.Second ||
		tr.HTTP2.PingTimeout != 15*time.Second {
		t.Errorf("transport HTTP/2 settings %+v, want pings after 30 s idle, 15 s to answer",
			tr.HTTP2)
	}
}

func TestNewRefusesBadSettings(t *testing.T) {
	k := newPKI(t, "h1.hosts.test")
	tlsSettings := func() Settings {
		s := testSettings()
		s.Addr, s.ServerName, s.CAFile, s.CertFile, s.KeyFile = "127.0.0.1:7443",
			"h1.hosts.test", k.ca, k.cert, k.key
		return s
	}
	if p, err := New(tlsSettings()); err != nil {
		t.Fatalf("good settings: %v", err)
	} else {
		_ = p.Close()
	}
	cases := []struct {
		name   string
		change func(s *Settings)
	}{
		{"no sizes", func(s *Settings) { s.Sizes = nil }},
		{"a size without a name", func(s *Settings) {
			s.Sizes = []provider.Size{{Resources: provider.Resources{VCPU: 1, MemoryMiB: 512}}}
		}},
		{"two sizes of one name", func(s *Settings) {
			s.Sizes = append([]provider.Size{productionSizes[2]}, productionSizes...)
		}},
		{"a size with no memory", func(s *Settings) {
			s.Sizes = []provider.Size{{Name: "x", Resources: provider.Resources{VCPU: 1}}}
		}},
		{"a size with a GPU", func(s *Settings) {
			s.Sizes = []provider.Size{{Name: "g", Resources: provider.Resources{VCPU: 1,
				MemoryMiB: 512, GPUCount: 1}}}
		}},
		{"a vCPU price of 0", func(s *Settings) { s.VCPUHourPriceMicros = 0 }},
		{"a memory price of 0", func(s *Settings) { s.GiBHourPriceMicros = 0 }},
		{"a negative least price", func(s *Settings) { s.MinOrderMicros = -1 }},
		{"a negative markup", func(s *Settings) { s.MarkupBP = -1 }},
		{"a negative poll interval", func(s *Settings) { s.PollEvery = -time.Second }},
		{"a negative skew limit", func(s *Settings) { s.MaxSkew = -time.Second }},
		{"no gate host", func(s *Settings) { s.GateHost = "" }},
		{"a gate host with a path", func(s *Settings) { s.GateHost = "h1.hosts.bugnet.sh/x" }},
		{"no address", func(s *Settings) { s.Addr = "" }},
		{"an address with no port", func(s *Settings) { s.Addr = "62.210.129.131" }},
		{"no server name", func(s *Settings) { s.ServerName = "" }},
		{"a missing CA file", func(s *Settings) { s.CAFile = filepath.Join(k.dir, "none.pem") }},
		{"a CA file with no certificate", func(s *Settings) { s.CAFile = k.key }},
		{"a missing key file", func(s *Settings) { s.KeyFile = filepath.Join(k.dir, "none") }},
		{"a key of another pair", func(s *Settings) { s.KeyFile = k.serverKey }},
	}
	for _, c := range cases {
		s := tlsSettings()
		c.change(&s)
		if p, err := New(s); err == nil {
			_ = p.Close()
			t.Errorf("%s: New took the settings", c.name)
		} else if strings.Contains(err.Error(), "PRIVATE KEY") {
			t.Errorf("%s: the error quotes key material: %v", c.name, err)
		}
	}
}
