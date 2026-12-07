package core

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// The production router's address and a dev source, as in host.toml and the RUNBOOK
var (
	vpsAddr = netip.MustParseAddr("62.72.21.74")
	devAddr = netip.MustParseAddr("198.51.100.7")
	loop    = netip.MustParseAddr("127.0.0.1")
)

// fakeDev holds dev_sources entries and their expiry times
type fakeDev struct {
	mu    sync.Mutex
	until map[netip.Addr]time.Time
}

func (d *fakeDev) Live(a netip.Addr, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	u, ok := d.until[a]
	return ok && now.Before(u)
}

// identities is the three identities of host.toml with the given pins and self-client's source
func identities(selfFrom, selfPin, devPin, labPin string) []hostcfg.Identity {
	return []hostcfg.Identity{
		{Name: "self-client", Deployment: "main", From: selfFrom, MaxVMs: 512,
			CertSHA256: selfPin},
		{Name: "dev-client", Deployment: "dev", From: hostcfg.FromDevSources, MaxVMs: 2,
			CertSHA256: devPin},
		{Name: "lab", Deployment: "lab", From: hostcfg.FromLocal, MaxVMs: 2, CertSHA256: labPin},
	}
}

func TestCallerPinnedCert(t *testing.T) {
	p := newPKI(t)
	self, selfPin := p.client(t, "self-client")
	other, otherPin := p.client(t, "self-client")
	if selfPin == otherPin {
		t.Fatal("two certificates share a pin")
	}
	cfg := hostcfg.Config{Identities: identities(vpsAddr.String(), selfPin, "", "")}
	c, err := CallerOf(p.state(t, self), vpsAddr, cfg, nil)
	if err != nil || c.Identity.Name != "self-client" || c.Source != vpsAddr || c.Local {
		t.Fatalf("the pinned certificate reads %+v, %v", c, err)
	}
	if !c.Production() {
		t.Error("self-client from the VPS is not the production caller")
	}
	if c, err := CallerOf(p.state(t, other), vpsAddr, cfg, nil); err == nil {
		t.Errorf("a CA-signed certificate with another SHA-256 passes as %+v", c)
	}
	// An empty pin matches no certificate, never the first one shown
	cfg.Identities[0].CertSHA256 = ""
	if c, err := CallerOf(p.state(t, self), vpsAddr, cfg, nil); err == nil {
		t.Errorf("an empty pin matches a certificate as %+v", c)
	}
	cfg.Identities[0].CertSHA256 = selfPin
	unverified := p.state(t, self)
	unverified.VerifiedChains = nil
	if _, err := CallerOf(unverified, vpsAddr, cfg, nil); err == nil {
		t.Error("a certificate with no verified chain passes")
	}
	old := p.state(t, self)
	old.Version = tls.VersionTLS12
	if _, err := CallerOf(old, vpsAddr, cfg, nil); err == nil {
		t.Error("a TLS 1.2 connection passes")
	}
	if _, err := CallerOf(nil, vpsAddr, cfg, nil); err == nil {
		t.Error("a call with no TLS passes")
	}
}

func TestCallerSourceBinding(t *testing.T) {
	p := newPKI(t)
	self, selfPin := p.client(t, "self-client")
	dev, devPin := p.client(t, "dev-client")
	lab, labPin := p.client(t, "lab")
	cfg := hostcfg.Config{Identities: identities(vpsAddr.String(), selfPin, devPin, labPin)}
	expired := netip.MustParseAddr("198.51.100.8")
	srcs := &fakeDev{until: map[netip.Addr]time.Time{
		devAddr: time.Now().Add(time.Hour), expired: time.Now().Add(-time.Minute),
	}}
	if _, err := CallerOf(p.state(t, self), vpsAddr, cfg, srcs); err != nil {
		t.Errorf("self-client from 62.72.21.74: %v", err)
	}
	mapped := netip.AddrFrom16(vpsAddr.As16())
	if c, err := CallerOf(p.state(t, self), mapped, cfg, srcs); err != nil || c.Source != vpsAddr {
		t.Errorf("self-client from the mapped VPS address reads %+v, %v", c, err)
	}
	if c, err := CallerOf(p.state(t, self), devAddr, cfg, srcs); err == nil {
		t.Errorf("self-client from a dev_sources address passes as %+v", c)
	}
	c, err := CallerOf(p.state(t, dev), devAddr, cfg, srcs)
	if err != nil || c.Identity.Name != "dev-client" || c.Production() {
		t.Errorf("dev-client from a live entry reads %+v, %v", c, err)
	}
	if c, err := CallerOf(p.state(t, dev), expired, cfg, srcs); err == nil {
		t.Errorf("dev-client from an expired entry passes as %+v", c)
	}
	if c, err := CallerOf(p.state(t, dev), vpsAddr, cfg, srcs); err == nil {
		t.Errorf("dev-client from the VPS passes as %+v", c)
	}
	if c, err := CallerOf(p.state(t, dev), devAddr, cfg, nil); err == nil {
		t.Errorf("dev-client passes with no dev_sources reader as %+v", c)
	}
	if c, err := CallerOf(p.state(t, lab), loop, cfg, srcs); err == nil {
		t.Errorf("lab over TCP passes as %+v", c)
	}
	l, ok := LabCaller(cfg)
	if !ok || !l.Local || l.Identity.Name != "lab" || l.Production() {
		t.Errorf("the root socket's caller reads %+v, %v", l, ok)
	}
	if (Caller{Identity: cfg.Identities[0], Source: devAddr}).Production() {
		t.Error("self-client from another address has host-wide rights")
	}
}

// fakeVMs is a Lifecycle over a real records store that never scopes by caller itself
type fakeVMs struct {
	mu        sync.Mutex
	store     *records.Store
	calls     []string
	createErr error
	host      *hostv1.HostResponse
	hostAsked []string
}

func (f *fakeVMs) called(parts ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, strings.Join(parts, " "))
}

func (f *fakeVMs) callsWith(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if strings.Contains(c, id) {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakeVMs) Create(_ context.Context, c Caller, req *hostv1.CreateVMRequest) (
	records.Record, error,
) {
	f.called("create", c.Identity.Name, req.GetDeployment(), req.GetKey())
	f.mu.Lock()
	cerr := f.createErr
	f.mu.Unlock()
	if cerr != nil {
		return records.Record{}, cerr
	}
	id := records.VMID(c.Identity.Name, req.GetDeployment(), req.GetKey())
	if r, ok, err := f.store.Get(id); err != nil || ok {
		return r, err
	}
	all, err := f.store.All()
	if err != nil {
		return records.Record{}, err
	}
	live := 0
	for _, r := range all {
		if r.Client == c.Identity.Name && r.State != records.StateGone {
			live++
		}
	}
	if live >= c.Identity.MaxVMs {
		return records.Record{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA,
			"%s is at its cap of %d VMs", c.Identity.Name, c.Identity.MaxVMs)
	}
	now := time.Now().UTC().Truncate(time.Second)
	r := records.Record{
		ID: id, Key: req.GetKey(), Deployment: req.GetDeployment(), Client: c.Identity.Name,
		Labels: req.GetLabels(), Size: req.GetSize(), ImageVersion: req.GetImageVersion(),
		CreatedAt: now, ExpiresAt: now.Add(req.GetLifetime().AsDuration()),
		State: records.StateRunning,
	}
	return r, f.store.Put(r)
}

func (f *fakeVMs) read(id string) (records.Record, error) {
	r, ok, err := f.store.Get(id)
	if err == nil && !ok {
		err = Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "no such VM")
	}
	return r, err
}

func (f *fakeVMs) Wait(_ context.Context, _ Caller, id string) (records.Record, error) {
	f.called("wait", id)
	return f.read(id)
}

func (f *fakeVMs) Get(_ Caller, id string) (records.Record, error) {
	f.called("get", id)
	return f.read(id)
}

func (f *fakeVMs) List(Caller, map[string]string, string, int) ([]records.Record, string, error) {
	f.called("list")
	all, err := f.store.All()
	return all, "", err
}

func (f *fakeVMs) Destroy(_ context.Context, _ Caller, id, reason string) error {
	f.called("destroy", id, reason)
	return nil
}

func (f *fakeVMs) SetLifetime(_ Caller, id string, _ time.Time) error {
	f.called("lifetime", id)
	return nil
}

func (f *fakeVMs) Wake(_ context.Context, id string) error {
	f.called("wake", id)
	return nil
}

func (f *fakeVMs) OpenGate(_ context.Context, _ Caller, id string, _ int) (string, error) {
	f.called("gate", id)
	return "token-" + id, nil
}

func (f *fakeVMs) Host(c Caller, imageVersion string) *hostv1.HostResponse {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hostAsked = append(f.hostAsked, c.Identity.Name+" "+imageVersion)
	return f.host
}

func (f *fakeVMs) Call(_ context.Context, id string, _ agentwire.Request, _ io.Reader,
	_ func(envelope.Envelope) error) (envelope.End, error) {
	f.called("call", id)
	return envelope.End{}, errors.New("no agent")
}

// harness is a Server behind Listen on a loopback port, with a client per certificate
type harness struct {
	pki     *pki
	cfg     hostcfg.Config
	vms     *fakeVMs
	dev     *fakeDev
	store   *records.Store
	srv     *http.Server
	certDir string
	certs   map[string]tls.Certificate
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWith(t, nil, nil)
}

// newHarnessWith serves vms over store, or a fakeVMs over a store of its own when vms is nil
func newHarnessWith(t *testing.T, vms Lifecycle, store *records.Store) *harness {
	t.Helper()
	h := &harness{pki: newPKI(t), certs: map[string]tls.Certificate{}}
	pins := map[string]string{}
	for _, name := range []string{"self-client", "dev-client", "stranger", "lab"} {
		h.certs[name], pins[name] = h.pki.client(t, name)
	}
	h.certDir = filepath.Join(t.TempDir(), "relay")
	if err := os.Mkdir(h.certDir, 0o750); err != nil {
		t.Fatal(err)
	}
	h.cfg = hostcfg.Config{
		APIAddr:    "127.0.0.1:0",
		MaxStreams: 1000,
		Identities: identities(loop.String(), pins["self-client"], pins["dev-client"], pins["lab"]),
		Relay:      hostcfg.Relay{CertDir: h.certDir},
	}
	if store == nil {
		var err error
		if store, err = records.Open(t.TempDir()); err != nil {
			t.Fatal(err)
		}
	}
	h.store = store
	h.dev = &fakeDev{until: map[netip.Addr]time.Time{loop: time.Now().Add(time.Hour)}}
	h.vms = &fakeVMs{store: store, host: &hostv1.HostResponse{
		Now: timestamppb.Now(), MaxVms: 512, Active: 7, Cordoned: true,
		CordonReason: "escape suspected", BudgetMib: 12630, UsedMib: 900,
		MemAvailableMib: 14000, CpuSomeAvg10: 3.5, BootId: "boot", Version: "v1",
		Sizes:    []*hostv1.SizeState{{Name: "2x2", TemplateReady: true, Admits: true}},
		Problems: []string{"escape suspected"},
	}}
	if vms == nil {
		vms = h.vms
	}
	s := NewServer(Deps{Cfg: h.cfg, Records: store, VMs: vms, DevSources: h.dev})
	srv, ln, err := Listen(h.cfg, s.Handler(), h.pki.files)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.ServeTLS(ln, "", "") }()
	h.srv = srv
	t.Cleanup(func() { _ = srv.Close() })
	return h
}

// client is a HostService client over HTTP/2 and TLS 1.3 showing the named certificate
func (h *harness) client(t *testing.T, name string) hostv1connect.HostServiceClient {
	t.Helper()
	return h.clientFor(t, name, 10*time.Second)
}

// streamClient is client with no time limit, for streams that run longer than a call
func (h *harness) streamClient(t *testing.T, name string) hostv1connect.HostServiceClient {
	t.Helper()
	return h.clientFor(t, name, 0)
}

func (h *harness) clientFor(t *testing.T, name string,
	limit time.Duration) hostv1connect.HostServiceClient {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	tr := &http.Transport{Protocols: protocols, TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: h.pki.pool, ServerName: "h1.test",
		Certificates: []tls.Certificate{h.certs[name]},
	}}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: tr, Timeout: limit}
	return hostv1connect.NewHostServiceClient(hc, "https://"+h.srv.Addr)
}

func (h *harness) create(t *testing.T, cl hostv1connect.HostServiceClient, deployment,
	key string) (*hostv1.VM, error) {
	t.Helper()
	resp, err := cl.CreateVM(context.Background(), connect.NewRequest(&hostv1.CreateVMRequest{
		Key: key, Deployment: deployment, Size: "2x2", ImageVersion: "2026.12.1",
		Lifetime: durationpb.New(time.Hour), Labels: map[string]string{"bugnet": "yes"},
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetVm(), nil
}

// refusal reads the Connect code and the Refusal detail of err, 0 for none
func refusal(t *testing.T, err error) (connect.Code, hostv1.RefusalCode) {
	t.Helper()
	var ce *connect.Error
	if !errors.As(err, &ce) {
		t.Fatalf("%v is not a Connect error", err)
	}
	for _, d := range ce.Details() {
		v, derr := d.Value()
		if r, ok := v.(*hostv1.Refusal); derr == nil && ok {
			return ce.Code(), r.GetCode()
		}
	}
	return ce.Code(), 0
}

func TestRightsPerCall(t *testing.T) {
	type right struct {
		procedure        string
		self, dev, local bool
	}
	cfg := hostcfg.Config{Identities: identities(vpsAddr.String(), strings.Repeat("a", 64),
		strings.Repeat("b", 64), "")}
	self := Caller{Identity: cfg.Identities[0], Source: vpsAddr}
	dev := Caller{Identity: cfg.Identities[1], Source: devAddr}
	lab, _ := LabCaller(cfg)
	for _, r := range []right{
		{hostv1connect.HostServicePutGateCertificateProcedure, true, false, false},
		{hostv1connect.HostServiceHostProcedure, true, true, true},
		{hostv1connect.HostServiceCreateVMProcedure, true, true, true},
		{hostv1connect.HostServiceExecProcedure, true, true, true},
		{hostv1connect.HostServiceOpenWriterProcedure, true, true, true},
		{"/bugnet.host.v1.HostService/Nope", false, false, false},
		{"/bugnet.router.v1.SandboxRouterService/Exec", false, false, false},
	} {
		if got := Allowed(self, r.procedure); got != r.self {
			t.Errorf("self-client %s: %v", r.procedure, got)
		}
		if got := Allowed(dev, r.procedure); got != r.dev {
			t.Errorf("dev-client %s: %v", r.procedure, got)
		}
		if got := Allowed(lab, r.procedure); got != r.local {
			t.Errorf("lab %s: %v", r.procedure, got)
		}
	}
	if Allowed(Caller{}, hostv1connect.HostServiceHostProcedure) {
		t.Error("a caller with no identity is allowed Host")
	}

	h := newHarness(t)
	selfCl, devCl := h.client(t, "self-client"), h.client(t, "dev-client")
	if _, err := h.create(t, selfCl, "main", "k1"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.create(t, selfCl, "main", "k2"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.create(t, devCl, "dev", "k1"); err != nil {
		t.Fatal(err)
	}

	pair := gatePair(t, h.pki)
	_, err := devCl.PutGateCertificate(context.Background(), connect.NewRequest(pair))
	if code, _ := refusal(t, err); code != connect.CodePermissionDenied {
		t.Errorf("dev-client PutGateCertificate: %v", err)
	}
	gate := filepath.Join(h.certDir, hostcfg.GateCertFile)
	if _, err := os.Stat(gate); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dev-client's PutGateCertificate left a file: %v", err)
	}
	if _, err := selfCl.PutGateCertificate(context.Background(),
		connect.NewRequest(pair)); err != nil {
		t.Fatalf("self-client PutGateCertificate: %v", err)
	}
	checkGateFile(t, gate, h.certDir, pair)

	full, err := selfCl.Host(context.Background(),
		connect.NewRequest(&hostv1.HostRequest{ImageVersion: "2026.12.1"}))
	if err != nil {
		t.Fatal(err)
	}
	m := full.Msg
	if m.GetActive() != 7 || len(m.GetProblems()) != 1 || m.GetCordonReason() == "" {
		t.Errorf("self-client reads Host without its host-wide parts: %v", m)
	}
	own, err := devCl.Host(context.Background(),
		connect.NewRequest(&hostv1.HostRequest{ImageVersion: "2026.12.1"}))
	if err != nil {
		t.Fatal(err)
	}
	o := own.Msg
	if o.GetActive() != 1 || len(o.GetProblems()) != 0 || o.GetCordonReason() != "" {
		t.Errorf("dev-client reads another identity's count or a problem line: %v", o)
	}
	if o.GetBudgetMib() != 12630 || o.GetUsedMib() != 900 || o.GetMemAvailableMib() != 14000 ||
		!o.GetCordoned() || len(o.GetSizes()) != 1 || !o.GetSizes()[0].GetAdmits() ||
		o.GetMaxVms() != 512 || o.GetNow() == nil {
		t.Errorf("dev-client lost the free capacity: %v", o)
	}
	if h.vms.host.GetActive() != 7 || len(h.vms.host.GetProblems()) != 1 {
		t.Error("scoping the answer changed the core's own HostResponse")
	}
	blank, err := selfCl.Host(context.Background(), connect.NewRequest(&hostv1.HostRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range blank.Msg.GetSizes() {
		if s.GetTemplateReady() || s.GetAdmits() {
			t.Errorf("an empty image_version reads size %s ready or admitting", s.GetName())
		}
	}
	if !slices.Contains(h.vms.hostAsked, "self-client 2026.12.1") ||
		!slices.Contains(h.vms.hostAsked, "dev-client 2026.12.1") {
		t.Errorf("Host did not pass the caller and its image_version: %q", h.vms.hostAsked)
	}
}

// gatePair is a relay certificate signed by the test CA and its key
func gatePair(t *testing.T, p *pki) *hostv1.PutGateCertificateRequest {
	t.Helper()
	c, k := leaf(t, p.ca, p.caKey, "h1.test", true, time.Now().Add(90*24*time.Hour))
	return &hostv1.PutGateCertificateRequest{
		CertPem: append(certPEM(c), certPEM(p.ca)...), KeyPem: keyPEM(t, k),
	}
}

// checkGateFile asserts the relay's file holds the pair, 0640 in its folder's group
func checkGateFile(t *testing.T, path, dir string, pair *hostv1.PutGateCertificateRequest) {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	di, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode() != 0o640 ||
		fi.Sys().(*syscall.Stat_t).Gid != di.Sys().(*syscall.Stat_t).Gid {
		t.Errorf("the relay's file is %v gid %d, want -rw-r----- gid %d", fi.Mode(),
			fi.Sys().(*syscall.Stat_t).Gid, di.Sys().(*syscall.Stat_t).Gid)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := tls.X509KeyPair(b, b)
	if err != nil {
		t.Fatalf("the relay's file is no pair: %v", err)
	}
	want, err := tls.X509KeyPair(pair.GetCertPem(), pair.GetKeyPem())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Certificate) != 2 || !slices.Equal(got.Certificate[0], want.Certificate[0]) {
		t.Errorf("the relay's file holds %d certificates, not the chain sent",
			len(got.Certificate))
	}
	if n := strings.Count(string(b), "PRIVATE KEY-----"); n != 2 {
		t.Errorf("the relay's file holds %d key markers, want one key", n/2)
	}
	left, err := os.ReadDir(dir)
	if err != nil || len(left) != 1 {
		t.Errorf("the relay's folder holds %d entries, want the file alone: %v", len(left), err)
	}
}

func TestGateCertificateRefusals(t *testing.T) {
	h := newHarness(t)
	selfCl := h.client(t, "self-client")
	good := gatePair(t, h.pki)
	other := gatePair(t, h.pki)
	expiredCert, expiredKey := leaf(t, h.pki.ca, h.pki.caKey, "h1.test", true,
		time.Now().Add(-time.Minute))
	for name, req := range map[string]*hostv1.PutGateCertificateRequest{
		"empty":      {},
		"no key":     {CertPem: good.GetCertPem()},
		"mismatched": {CertPem: good.GetCertPem(), KeyPem: other.GetKeyPem()},
		"expired":    {CertPem: certPEM(expiredCert), KeyPem: keyPEM(t, expiredKey)},
		"huge":       {CertPem: make([]byte, 1<<20), KeyPem: good.GetKeyPem()},
	} {
		_, err := selfCl.PutGateCertificate(context.Background(), connect.NewRequest(req))
		code, rc := refusal(t, err)
		if code != connect.CodeInvalidArgument || rc != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("%s pair answers %v", name, err)
		}
		if err != nil && (strings.Contains(err.Error(), "PRIVATE KEY") ||
			strings.Contains(err.Error(), string(other.GetKeyPem()[40:80]))) {
			t.Errorf("%s pair's error shows the key: %v", name, err)
		}
	}
	if left, _ := os.ReadDir(h.certDir); len(left) != 0 {
		t.Errorf("refused pairs left %d files", len(left))
	}
	if err := os.Chmod(h.certDir, 0o770); err != nil {
		t.Fatal(err)
	}
	_, err := selfCl.PutGateCertificate(context.Background(), connect.NewRequest(good))
	if code, _ := refusal(t, err); code != connect.CodeInternal {
		t.Errorf("a group-writable folder takes the pair: %v", err)
	}
	if left, _ := os.ReadDir(h.certDir); len(left) != 0 {
		t.Errorf("a group-writable folder holds %d files", len(left))
	}
}

func TestDeploymentBound(t *testing.T) {
	h := newHarness(t)
	selfCl, devCl := h.client(t, "self-client"), h.client(t, "dev-client")
	for _, tc := range []struct {
		cl         hostv1connect.HostServiceClient
		deployment string
	}{{devCl, "main"}, {devCl, "lab"}, {devCl, ""}, {selfCl, "dev"}} {
		_, err := h.create(t, tc.cl, tc.deployment, "k")
		if code, rc := refusal(t, err); code != connect.CodeInvalidArgument ||
			rc != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a create for deployment %q answers %v", tc.deployment, err)
		}
	}
	if len(h.vms.callsWith("create")) != 0 {
		t.Errorf("the core saw creates for other deployments: %q", h.vms.callsWith("create"))
	}
	for _, key := range []string{"", strings.Repeat("k", 129), "a b", "k\x00"} {
		_, err := h.create(t, devCl, "dev", key)
		if code, _ := refusal(t, err); code != connect.CodeInvalidArgument {
			t.Errorf("key %q answers %v", key, err)
		}
	}
	vm, err := h.create(t, devCl, "dev", "k")
	if err != nil || vm.GetId() != records.VMID("dev-client", "dev", "k") ||
		vm.GetState() != hostv1.VMState_VM_STATE_RUNNING || vm.GetLabels()["bugnet"] != "yes" {
		t.Errorf("dev-client's own deployment reads %v, %v", vm, err)
	}
}

func TestOtherIdentityNeverSeesRecord(t *testing.T) {
	h := newHarness(t)
	selfCl, devCl := h.client(t, "self-client"), h.client(t, "dev-client")
	prod, err := h.create(t, selfCl, "main", "order-1")
	if err != nil {
		t.Fatal(err)
	}
	unknown := records.VMID("self-client", "main", "order-2")
	ctx := context.Background()
	var answers []string
	for _, id := range []string{prod.GetId(), unknown} {
		_, err := devCl.GetVM(ctx, connect.NewRequest(&hostv1.GetVMRequest{Id: id}))
		code, rc := refusal(t, err)
		if code != connect.CodeNotFound || rc != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
			t.Errorf("dev-client GetVM %s answers %v", id, err)
		}
		answers = append(answers, err.Error())
		calls := []func() error{
			func() error {
				_, err := devCl.WaitVM(ctx, connect.NewRequest(&hostv1.WaitVMRequest{Id: id}))
				return err
			},
			func() error {
				_, err := devCl.DestroyVM(ctx,
					connect.NewRequest(&hostv1.DestroyVMRequest{Id: id}))
				return err
			},
			func() error {
				_, err := devCl.SetLifetime(ctx, connect.NewRequest(&hostv1.SetLifetimeRequest{
					Id: id, Until: timestamppb.New(time.Now().Add(time.Hour)),
				}))
				return err
			},
			func() error {
				_, err := devCl.OpenGate(ctx,
					connect.NewRequest(&hostv1.OpenGateRequest{Id: id, Port: 29417}))
				return err
			},
		}
		for i, call := range calls {
			err := call()
			if code, rc := refusal(t, err); code != connect.CodeNotFound ||
				rc != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
				t.Errorf("dev-client call %d on %s answers %v", i, id, err)
			}
		}
	}
	if answers[0] != answers[1] {
		t.Errorf("a production id answers %q, an unknown one %q", answers[0], answers[1])
	}
	if got := h.vms.callsWith(prod.GetId()); len(got) != 0 {
		t.Errorf("the core acted on the production VM for dev-client: %q", got)
	}
	list, err := devCl.ListVMs(ctx, connect.NewRequest(&hostv1.ListVMsRequest{}))
	if err != nil || len(list.Msg.GetVms()) != 0 {
		t.Errorf("dev-client lists %v, %v", list.Msg.GetVms(), err)
	}
	got, err := selfCl.GetVM(ctx, connect.NewRequest(&hostv1.GetVMRequest{Id: prod.GetId()}))
	if err != nil || got.Msg.GetVm().GetId() != prod.GetId() {
		t.Errorf("self-client reads its own VM as %v, %v", got, err)
	}
	all, err := selfCl.ListVMs(ctx, connect.NewRequest(&hostv1.ListVMsRequest{}))
	if err != nil || len(all.Msg.GetVms()) != 1 {
		t.Errorf("self-client lists %v, %v", all.Msg.GetVms(), err)
	}
	_, err = devCl.GetVM(ctx, connect.NewRequest(&hostv1.GetVMRequest{Id: "vm-../../x"}))
	if code, _ := refusal(t, err); code != connect.CodeInvalidArgument {
		t.Errorf("a malformed id answers %v", err)
	}
}

func TestQuotaPerIdentity(t *testing.T) {
	h := newHarness(t)
	selfCl, devCl := h.client(t, "self-client"), h.client(t, "dev-client")
	for _, key := range []string{"a", "b"} {
		if _, err := h.create(t, devCl, "dev", key); err != nil {
			t.Fatalf("dev-client VM %s: %v", key, err)
		}
	}
	_, err := h.create(t, devCl, "dev", "c")
	code, rc := refusal(t, err)
	if code != connect.CodeResourceExhausted ||
		rc != hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA {
		t.Errorf("a third dev-client VM answers %v", err)
	}
	if _, err := h.create(t, selfCl, "main", "c"); err != nil {
		t.Errorf("self-client is held by dev-client's cap: %v", err)
	}
}

func TestRefusalCodes(t *testing.T) {
	h := newHarness(t)
	selfCl := h.client(t, "self-client")
	for _, tc := range []struct {
		err  error
		code connect.Code
		rc   hostv1.RefusalCode
	}{
		{Refuse(hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED, "torn down"),
			connect.CodeInternal, hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED},
		{Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM, "full"),
			connect.CodeResourceExhausted, hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM},
		{Refuse(hostv1.RefusalCode_REFUSAL_CODE_CORDONED, "cordoned"),
			connect.CodeUnavailable, hostv1.RefusalCode_REFUSAL_CODE_CORDONED},
		{Refuse(hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING, "no template"),
			connect.CodeFailedPrecondition, hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING},
		{Refuse(hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE, "full disk"),
			connect.CodeResourceExhausted, hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE},
		{errors.New("slot broke"), connect.CodeInternal, 0},
	} {
		h.vms.mu.Lock()
		h.vms.createErr = tc.err
		h.vms.mu.Unlock()
		_, err := h.create(t, selfCl, "main", "k")
		if code, rc := refusal(t, err); code != tc.code || rc != tc.rc {
			t.Errorf("%v answers %v %v, want %v %v", tc.err, code, rc, tc.code, tc.rc)
		}
	}
}

func TestUnpinnedCertificateNeverConnects(t *testing.T) {
	h := newHarness(t)
	_, err := h.client(t, "stranger").Host(context.Background(),
		connect.NewRequest(&hostv1.HostRequest{}))
	if err == nil {
		t.Fatal("a CA-signed certificate no pin names reads Host")
	}
	if _, rc := refusal(t, err); rc != 0 {
		t.Errorf("an unpinned certificate gets a refusal detail: %v", err)
	}
	h.dev.mu.Lock()
	h.dev.until[loop] = time.Now().Add(-time.Second)
	h.dev.mu.Unlock()
	_, err = h.client(t, "dev-client").Host(context.Background(),
		connect.NewRequest(&hostv1.HostRequest{}))
	if code, _ := refusal(t, err); code != connect.CodeUnauthenticated {
		t.Errorf("dev-client after its entry expired answers %v", err)
	}
}

func TestListenRefusesUnpinned(t *testing.T) {
	h := newHarness(t)
	cfg := h.cfg
	cfg.Identities = identities(loop.String(), h.cfg.Identities[0].CertSHA256, "", "")
	if _, ln, err := Listen(cfg, http.NotFoundHandler(), h.pki.files); err == nil {
		_ = ln.Close()
		t.Fatal("Listen serves TCP while dev-client has no pin")
	}
}

func TestListenTLS(t *testing.T) {
	h := newHarness(t)
	if h.srv.HTTP2 == nil || h.srv.HTTP2.MaxConcurrentStreams != 1000 {
		t.Errorf("HTTP/2 streams %+v, want 1000", h.srv.HTTP2)
	}
	tc := h.srv.TLSConfig
	if tc.MinVersion != tls.VersionTLS13 || tc.ClientAuth != tls.RequireAndVerifyClientCert ||
		!tc.SessionTicketsDisabled {
		t.Errorf("TLS config %+v", tc)
	}
	tr := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{
		MaxVersion: tls.VersionTLS12, RootCAs: h.pki.pool, ServerName: "h1.test",
		Certificates: []tls.Certificate{h.certs["self-client"]},
	}}
	defer tr.CloseIdleConnections()
	cl := hostv1connect.NewHostServiceClient(&http.Client{Transport: tr}, "https://"+h.srv.Addr)
	if _, err := cl.Host(context.Background(),
		connect.NewRequest(&hostv1.HostRequest{})); err == nil {
		t.Error("a TLS 1.2 client reads Host")
	}
	keyOpen := h.pki.files
	if err := os.Chmod(keyOpen.Key, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ln, err := Listen(h.cfg, http.NotFoundHandler(), keyOpen); err == nil {
		_ = ln.Close()
		t.Error("Listen takes a server key others can read")
	}
}

func TestServerTLSFiles(t *testing.T) {
	f := ServerTLSFiles(KeysDir)
	want := TLSFiles{
		Cert: "/var/lib/bugnet-host/keys/host-server.pem",
		Key:  "/var/lib/bugnet-host/keys/host-server-key.pem",
		CA:   "/var/lib/bugnet-host/keys/host-ca.pem",
	}
	if f != want {
		t.Errorf("TLS files %+v", f)
	}
}

func TestVMOf(t *testing.T) {
	now := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	r := records.Record{
		ID: records.VMID("self-client", "main", "k"), Key: "k", Deployment: "main",
		Client: "self-client", Size: "2x2", ImageVersion: "2026.12.1", CreatedAt: now,
		ExpiresAt: now.Add(time.Hour), State: records.StateGone,
		EndReason: records.EndGuestExit, EndedAt: now.Add(time.Minute), LastPing: now,
	}
	vm, err := vmOf(r)
	if err != nil || vm.GetState() != hostv1.VMState_VM_STATE_GONE ||
		vm.GetEndReason() != records.EndGuestExit || !vm.GetEndedAt().AsTime().Equal(r.EndedAt) ||
		!vm.GetExpiresAt().AsTime().Equal(r.ExpiresAt) || !vm.GetLastPing().AsTime().Equal(now) {
		t.Errorf("a tombstone reads %v, %v", vm, err)
	}
	for state, want := range map[records.State]hostv1.VMState{
		records.StateCreating: hostv1.VMState_VM_STATE_CREATING,
		records.StateRunning:  hostv1.VMState_VM_STATE_RUNNING,
		records.StateDegraded: hostv1.VMState_VM_STATE_DEGRADED,
	} {
		r := r
		r.State, r.EndReason, r.EndedAt, r.LastPing = state, "", time.Time{}, time.Time{}
		r.Paused = true
		vm, err := vmOf(r)
		if err != nil || vm.GetState() != want || vm.GetEndedAt() != nil ||
			vm.GetLastPing() != nil {
			t.Errorf("%s reads %v, %v", state, vm, err)
		}
	}
	r.State = "lost"
	if vm, err := vmOf(r); err == nil {
		t.Errorf("an unknown state reads %v", vm)
	}
}

// pemBlocks counts the PEM blocks of each type in b
func pemBlocks(b []byte) map[string]int {
	out := map[string]int{}
	for {
		var blk *pem.Block
		blk, b = pem.Decode(b)
		if blk == nil {
			return out
		}
		out[blk.Type]++
	}
}

func TestGateFileHoldsBlocksAlone(t *testing.T) {
	h := newHarness(t)
	pair := gatePair(t, h.pki)
	pair.CertPem = append([]byte("junk before\n"), pair.GetCertPem()...)
	if _, err := h.client(t, "self-client").PutGateCertificate(context.Background(),
		connect.NewRequest(pair)); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(h.certDir, hostcfg.GateCertFile))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "junk") {
		t.Error("the relay's file keeps text outside the PEM blocks")
	}
	if got := pemBlocks(b); got["CERTIFICATE"] != 2 || got["PRIVATE KEY"] != 1 || len(got) != 2 {
		t.Errorf("the relay's file holds %v", got)
	}
	if _, err := x509.ParseCertificate(mustBlock(t, b).Bytes); err != nil {
		t.Errorf("the first block is no certificate: %v", err)
	}
}

func mustBlock(t *testing.T, b []byte) *pem.Block {
	t.Helper()
	blk, _ := pem.Decode(b)
	if blk == nil {
		t.Fatal("no PEM block")
	}
	return blk
}

// TestBoundaryRefusesBadVersionsAndLabels holds R40's rule at CreateVM and Host before the core
func TestBoundaryRefusesBadVersionsAndLabels(t *testing.T) {
	h := newHarness(t)
	cl := h.client(t, "self-client")
	create := func(version string, labels map[string]string) error {
		_, err := cl.CreateVM(context.Background(), connect.NewRequest(&hostv1.CreateVMRequest{
			Key: "k-" + strconv.Itoa(len(h.vms.calls)), Deployment: "main", Size: "2x2",
			ImageVersion: version, Lifetime: durationpb.New(time.Hour), Labels: labels}))
		return err
	}
	many := map[string]string{}
	for i := range 65 {
		many["k"+strconv.Itoa(i)] = "v"
	}
	one := func(k, v string) map[string]string { return map[string]string{k: v} }
	sixtyFour := map[string]string{}
	for i := range 64 {
		sixtyFour["k"+strconv.Itoa(i)] = "v"
	}
	// every label the router's self adapter sends, with the values it puts there
	router := map[string]string{"bugnet": "1", "bugnet_deployment": "main-7f3a",
		"placement": "0b9d2c3e-6f4b-4f53-9a3c-1d2e3f4a5b6c", "bugnet_pool": "2x2",
		"pool_member": "1", "bugnet_probe": "canary", "bugnet_image_check": "1",
		"bugnet_key": "0123456789abcdef0123456789abcdef"}
	for name, tc := range map[string]struct {
		version string
		labels  map[string]string
		ok      bool
	}{
		"the router's labels":   {"2026.12.1", router, true},
		"64 labels":             {"2026.12.1", sixtyFour, true},
		"a six-digit build":     {"2026.12.123456", nil, true},
		"no version":            {"", nil, false},
		"a path":                {"../../etc", nil, false},
		"a version with a dash": {"2026.12.1-x", nil, false},
		"a seven-digit build":   {"2026.12.1234567", nil, false},
		"a short year":          {"26.12.1", nil, false},
		"65 labels":             {"2026.12.1", many, false},
		"an empty key":          {"2026.12.1", map[string]string{"": "v"}, false},
		"a 64-byte key":         {"2026.12.1", one(strings.Repeat("k", 64), "v"), false},
		"a key with a slash":    {"2026.12.1", map[string]string{"a/b": "v"}, false},
		"a key with a space":    {"2026.12.1", map[string]string{"a b": "v"}, false},
		"a 257-byte value":      {"2026.12.1", one("k", strings.Repeat("v", 257)), false},
		"a value with a NUL":    {"2026.12.1", map[string]string{"k": "a\x00b"}, false},
		"a value with a tab":    {"2026.12.1", map[string]string{"k": "a\tb"}, false},
		"a value with DEL":      {"2026.12.1", map[string]string{"k": "a\x7fb"}, false},
		"a 256-byte value":      {"2026.12.1", one("k", strings.Repeat("v", 256)), true},
		"a 63-byte key":         {"2026.12.1", one(strings.Repeat("k", 63), "v"), true},
	} {
		before := len(h.vms.calls)
		err := create(tc.version, tc.labels)
		if tc.ok {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if code, rc := refusal(t, err); code != connect.CodeInvalidArgument ||
			rc != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("%s: answered %v %v, want invalid", name, code, rc)
		}
		if len(h.vms.calls) != before {
			t.Errorf("%s: the core saw a create the boundary refuses", name)
		}
	}
	for version, ok := range map[string]bool{"2026.12.1": true, "": true, "2026.12": false,
		"../2026.12.1": false, "2026.12.1\n": false} {
		_, err := cl.Host(context.Background(),
			connect.NewRequest(&hostv1.HostRequest{ImageVersion: version}))
		if ok && err != nil {
			t.Errorf("Host %q: %v", version, err)
		}
		if !ok {
			if code, rc := refusal(t, err); code != connect.CodeInvalidArgument ||
				rc != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
				t.Errorf("Host %q answered %v %v, want invalid", version, code, rc)
			}
		}
	}
}
