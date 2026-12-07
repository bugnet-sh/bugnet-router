package core

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Lifecycle is what the handlers ask of VMs, implemented by Core
type Lifecycle interface {
	Create(ctx context.Context, c Caller, req *hostv1.CreateVMRequest) (records.Record, error)
	Wait(ctx context.Context, c Caller, id string) (records.Record, error)
	Get(c Caller, id string) (records.Record, error)
	List(c Caller, sel map[string]string, page string, size int) ([]records.Record, string, error)
	Destroy(ctx context.Context, c Caller, id, reason string) error
	SetLifetime(c Caller, id string, until time.Time) error
	Wake(ctx context.Context, id string) error
	// Call runs one agent call for a live VM, woken first and held awake until the call ends
	Call(ctx context.Context, id string, req agentwire.Request, in io.Reader,
		out func(envelope.Envelope) error) (envelope.End, error)
	OpenGate(ctx context.Context, c Caller, id string, port int) (token string, err error)
	// Host answers for imageVersion's templates, every size not ready and not admitting for ""
	Host(c Caller, imageVersion string) *hostv1.HostResponse
}

// AgentCaller runs one agent call for a VM through a helper, handing the core envelopes alone
type AgentCaller interface {
	Call(ctx context.Context, r records.Record, req agentwire.Request, in io.Reader,
		out func(envelope.Envelope) error) (envelope.End, error)
}

// Deps is what the server works with, Now defaulting to time.Now
type Deps struct {
	Cfg        hostcfg.Config
	Records    *records.Store
	Now        func() time.Time
	VMs        Lifecycle
	DevSources DevSources
}

// Server is the HostService handler, a call it does not define answering unimplemented
type Server struct {
	hostv1connect.UnimplementedHostServiceHandler
	d Deps
}

// NewServer makes the server over d
func NewServer(d Deps) *Server {
	if d.Now == nil {
		d.Now = time.Now
	}
	return &Server{d: d}
}

// Caps on what a call carries
const (
	// MaxMessage bounds one message either way, the self adapter's own bound
	MaxMessage = 16 << 20
	// maxLabels bounds a selector and a create's labels, maxLabelKey and maxLabelValue each label
	maxLabels, maxLabelKey, maxLabelValue = 64, 63, 256
	// maxToken bounds a page token
	maxToken = 256
	// defaultPage and maxPage bound a ListVMs page
	defaultPage, maxPage = 100, 1000
	// maxGatePEM bounds the relay's certificate chain and its key, each
	maxGatePEM = 64 << 10
)

// keyRE is an idempotency key, the router's 32 hex among them
var keyRE = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// labelKeyRE is a label's key, every key the router's self adapter sends among them (R40)
var labelKeyRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,63}$`)

// checkLabels refuses more than 64 labels, a key outside labelKeyRE or a long or control value
func checkLabels(labels map[string]string) error {
	if len(labels) > maxLabels {
		return invalid("at most %d labels", maxLabels)
	}
	for k, v := range labels {
		if !labelKeyRE.MatchString(k) {
			return invalid("a label key is 1 to %d of A-Z, a-z, 0-9, dot, underscore, dash",
				maxLabelKey)
		}
		if len(v) > maxLabelValue {
			return invalid("label %s is over %d bytes", k, maxLabelValue)
		}
		for i := 0; i < len(v); i++ {
			if v[i] < 0x20 || v[i] == 0x7f {
				return invalid("label %s holds a control byte", k)
			}
		}
	}
	return nil
}

// Refused is a refusal of a call, which the server answers with its Refusal detail
type Refused struct {
	Code hostv1.RefusalCode
	Msg  string
}

func (e *Refused) Error() string { return e.Msg }

// Refuse makes a refusal of code with a message
func Refuse(code hostv1.RefusalCode, format string, args ...any) error {
	return &Refused{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// refusalCodes is the Connect code of each refusal, create_failed under internal (R27)
var refusalCodes = map[hostv1.RefusalCode]connect.Code{
	hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM:          connect.CodeResourceExhausted,
	hostv1.RefusalCode_REFUSAL_CODE_CORDONED:         connect.CodeUnavailable,
	hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING: connect.CodeFailedPrecondition,
	hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND:        connect.CodeNotFound,
	hostv1.RefusalCode_REFUSAL_CODE_INVALID:          connect.CodeInvalidArgument,
	hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE:         connect.CodeResourceExhausted,
	hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA: connect.CodeResourceExhausted,
	hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED:    connect.CodeInternal,
}

// answer turns an error into its Connect error, a refusal carrying its Refusal detail
func answer(err error) error {
	var rf *Refused
	var ce *connect.Error
	switch {
	case errors.As(err, &rf):
		code, ok := refusalCodes[rf.Code]
		if !ok {
			return connect.NewError(connect.CodeInternal, errors.New(rf.Msg))
		}
		out := connect.NewError(code, errors.New(rf.Msg))
		d, derr := connect.NewErrorDetail(&hostv1.Refusal{Code: rf.Code})
		if derr != nil {
			return connect.NewError(connect.CodeInternal, errors.New(rf.Msg))
		}
		out.AddDetail(d)
		return out
	case errors.As(err, &ce):
		return ce
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	}
	return connect.NewError(connect.CodeInternal, err)
}

func invalid(format string, args ...any) error {
	return answer(Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, format, args...))
}

// notFound is the one answer for an unknown id and for another caller's
func notFound() error {
	return Refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "no such VM")
}

// callerKey keys the caller the identity check puts on a call's context
type callerKey struct{}

// Handler serves HostService behind the identity check every call passes first
func (s *Server) Handler() http.Handler {
	path, h := hostv1connect.NewHostServiceHandler(s, connect.WithReadMaxBytes(MaxMessage),
		connect.WithSendMaxBytes(MaxMessage), connect.WithInterceptors(scrub{}))
	mux := http.NewServeMux()
	mux.Handle(path, h)
	errs := connect.NewErrorWriter()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := s.callerOf(r)
		if err != nil {
			_ = errs.Write(w, r, connect.NewError(connect.CodeUnauthenticated, err))
			return
		}
		if !Allowed(c, r.URL.Path) {
			_ = errs.Write(w, r, connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("%s may not make this call", c.Identity.Name)))
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey{}, c)))
	})
}

// errInternal is the one text a caller other than the production router reads for a fault
var errInternal = errors.New("the host failed the call")

// scrub gives a caller other than the production router a fixed internal text, its detail kept
type scrub struct{}

func (scrub) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		res, err := next(ctx, req)
		return res, scrubbed(ctx, err)
	}
}

func (scrub) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (scrub) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		return scrubbed(ctx, next(ctx, conn))
	}
}

// scrubbed is err as the caller on ctx may read it, an internal fault's text only for production
func scrubbed(ctx context.Context, err error) error {
	c, ok := ctx.Value(callerKey{}).(Caller)
	if code := connect.CodeOf(err); err == nil || ok && c.Production() ||
		code != connect.CodeInternal && code != connect.CodeUnknown {
		return err
	}
	out := connect.NewError(connect.CodeInternal, errInternal)
	if ce := new(connect.Error); errors.As(err, &ce) {
		for _, d := range ce.Details() {
			out.AddDetail(d)
		}
	}
	return out
}

func (s *Server) callerOf(r *http.Request) (Caller, error) {
	ap, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return Caller{}, errors.New("the call has no source address")
	}
	return callerAt(r.TLS, ap.Addr(), s.d.Cfg, s.d.DevSources, s.d.Now())
}

// enter reads the caller the identity check put on ctx and checks its right to procedure
func (s *Server) enter(ctx context.Context, procedure string) (Caller, error) {
	c, ok := ctx.Value(callerKey{}).(Caller)
	if !ok {
		return Caller{}, connect.NewError(connect.CodeUnauthenticated,
			errors.New("the call passed no identity check"))
	}
	if !Allowed(c, procedure) {
		return Caller{}, connect.NewError(connect.CodePermissionDenied,
			fmt.Errorf("%s may not make this call", c.Identity.Name))
	}
	return c, nil
}

// owns reports a record the caller made, whose id its identity, deployment and key give
func owns(c Caller, r records.Record) bool {
	return r.Client == c.Identity.Name && r.Deployment == c.Identity.Deployment &&
		r.ID == records.VMID(r.Client, r.Deployment, r.Key)
}

// mine reads the caller's own record of id, an unknown id and another caller's answering alike
func (s *Server) mine(c Caller, id string) (records.Record, error) {
	if !records.ValidID(id) {
		return records.Record{}, Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID,
			"id is not a VM id")
	}
	r, ok, err := s.d.Records.Get(id)
	switch {
	case err != nil:
		return records.Record{}, err
	case !ok || !owns(c, r):
		return records.Record{}, notFound()
	}
	return r, nil
}

// vmStates maps each record state, a paused VM reading running
var vmStates = map[records.State]hostv1.VMState{
	records.StateCreating: hostv1.VMState_VM_STATE_CREATING,
	records.StateRunning:  hostv1.VMState_VM_STATE_RUNNING,
	records.StateDegraded: hostv1.VMState_VM_STATE_DEGRADED,
	records.StateGone:     hostv1.VMState_VM_STATE_GONE,
}

// vmOf is a record as the API shows it, an unknown state an error and never a guess
func vmOf(r records.Record) (*hostv1.VM, error) {
	st, ok := vmStates[r.State]
	if !ok {
		return nil, fmt.Errorf("VM %s has no state %q", r.ID, r.State)
	}
	vm := &hostv1.VM{
		Id: r.ID, State: st, Labels: r.Labels, Size: r.Size, ImageVersion: r.ImageVersion,
		CreatedAt: stamp(r.CreatedAt), ExpiresAt: stamp(r.ExpiresAt), LastPing: stamp(r.LastPing),
	}
	if r.State == records.StateGone {
		vm.EndReason, vm.EndedAt = r.EndReason, stamp(r.EndedAt)
	}
	return vm, nil
}

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// vmFor answers the caller's own record, another caller's being a fault of the core
func vmFor(c Caller, r records.Record) (*hostv1.VM, error) {
	if !owns(c, r) {
		return nil, connect.NewError(connect.CodeInternal,
			errors.New("the core answered another caller's VM"))
	}
	vm, err := vmOf(r)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return vm, nil
}

// CreateVM makes a VM in the caller's own deployment, or answers the one its key made
func (s *Server) CreateVM(ctx context.Context, req *connect.Request[hostv1.CreateVMRequest]) (
	*connect.Response[hostv1.CreateVMResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceCreateVMProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	if m.GetDeployment() != c.Identity.Deployment {
		return nil, invalid("%s creates in deployment %s alone", c.Identity.Name,
			c.Identity.Deployment)
	}
	if !keyRE.MatchString(m.GetKey()) {
		return nil, invalid("key must be 1 to 128 of A-Z, a-z, 0-9, dot, underscore, colon, dash")
	}
	if !records.ValidImageVersion(m.GetImageVersion()) {
		return nil, invalid("image_version must look like 2026.12.1")
	}
	if err := checkLabels(m.GetLabels()); err != nil {
		return nil, err
	}
	r, err := s.d.VMs.Create(ctx, c, m)
	if err != nil {
		return nil, answer(err)
	}
	vm, err := vmFor(c, r)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&hostv1.CreateVMResponse{Vm: vm}), nil
}

// WaitVM waits until the caller's VM runs
func (s *Server) WaitVM(ctx context.Context, req *connect.Request[hostv1.WaitVMRequest]) (
	*connect.Response[hostv1.WaitVMResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceWaitVMProcedure)
	if err != nil {
		return nil, err
	}
	if _, err := s.mine(c, req.Msg.GetId()); err != nil {
		return nil, answer(err)
	}
	r, err := s.d.VMs.Wait(ctx, c, req.Msg.GetId())
	if err != nil {
		return nil, answer(err)
	}
	vm, err := vmFor(c, r)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&hostv1.WaitVMResponse{Vm: vm}), nil
}

// GetVM reads one of the caller's VMs, a tombstone as gone
func (s *Server) GetVM(ctx context.Context, req *connect.Request[hostv1.GetVMRequest]) (
	*connect.Response[hostv1.GetVMResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceGetVMProcedure)
	if err != nil {
		return nil, err
	}
	if _, err := s.mine(c, req.Msg.GetId()); err != nil {
		return nil, answer(err)
	}
	r, err := s.d.VMs.Get(c, req.Msg.GetId())
	if err != nil {
		return nil, answer(err)
	}
	vm, err := vmFor(c, r)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&hostv1.GetVMResponse{Vm: vm}), nil
}

// ListVMs lists the caller's live VMs that carry every selector label
func (s *Server) ListVMs(ctx context.Context, req *connect.Request[hostv1.ListVMsRequest]) (
	*connect.Response[hostv1.ListVMsResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceListVMsProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	if len(m.GetSelector()) > maxLabels || len(m.GetPageToken()) > maxToken {
		return nil, invalid("a selector holds at most %d labels and a page token %d bytes",
			maxLabels, maxToken)
	}
	size := int(m.GetPageSize())
	if size == 0 {
		size = defaultPage
	}
	rs, next, err := s.d.VMs.List(c, m.GetSelector(), m.GetPageToken(), min(size, maxPage))
	if err != nil {
		return nil, answer(err)
	}
	out := &hostv1.ListVMsResponse{NextPageToken: next}
	for _, r := range rs {
		if !owns(c, r) || r.State == records.StateGone || !carries(r.Labels, m.GetSelector()) {
			continue
		}
		vm, err := vmOf(r)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		out.Vms = append(out.Vms, vm)
	}
	return connect.NewResponse(out), nil
}

// carries reports labels holding every selector pair
func carries(labels, sel map[string]string) bool {
	for k, v := range sel {
		if got, ok := labels[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// DestroyVM ends the caller's VM as destroyed
func (s *Server) DestroyVM(ctx context.Context, req *connect.Request[hostv1.DestroyVMRequest]) (
	*connect.Response[hostv1.DestroyVMResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceDestroyVMProcedure)
	if err != nil {
		return nil, err
	}
	if _, err := s.mine(c, req.Msg.GetId()); err != nil {
		return nil, answer(err)
	}
	if err := s.d.VMs.Destroy(ctx, c, req.Msg.GetId(), records.EndDestroyed); err != nil {
		return nil, answer(err)
	}
	return connect.NewResponse(&hostv1.DestroyVMResponse{}), nil
}

// SetLifetime moves the time the core ends the caller's VM as lifetime
func (s *Server) SetLifetime(ctx context.Context,
	req *connect.Request[hostv1.SetLifetimeRequest]) (
	*connect.Response[hostv1.SetLifetimeResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceSetLifetimeProcedure)
	if err != nil {
		return nil, err
	}
	until := req.Msg.GetUntil()
	if until == nil || until.CheckValid() != nil {
		return nil, invalid("until must be a time")
	}
	if _, err := s.mine(c, req.Msg.GetId()); err != nil {
		return nil, answer(err)
	}
	if err := s.d.VMs.SetLifetime(c, req.Msg.GetId(), until.AsTime()); err != nil {
		return nil, answer(err)
	}
	return connect.NewResponse(&hostv1.SetLifetimeResponse{}), nil
}

// OpenGate answers a new route token for the caller's VM's gate
func (s *Server) OpenGate(ctx context.Context, req *connect.Request[hostv1.OpenGateRequest]) (
	*connect.Response[hostv1.OpenGateResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceOpenGateProcedure)
	if err != nil {
		return nil, err
	}
	port := req.Msg.GetPort()
	if port == 0 || port > 65535 {
		return nil, invalid("port must be 1 to 65535, not %d", port)
	}
	if _, err := s.mine(c, req.Msg.GetId()); err != nil {
		return nil, answer(err)
	}
	token, err := s.d.VMs.OpenGate(ctx, c, req.Msg.GetId(), int(port))
	if err != nil {
		return nil, answer(err)
	}
	if token == "" {
		return nil, connect.NewError(connect.CodeInternal, errors.New("the core made no token"))
	}
	return connect.NewResponse(&hostv1.OpenGateResponse{RouteToken: token}), nil
}

// Host reads the server's capacity and clock, the host-wide parts for the production router alone
func (s *Server) Host(ctx context.Context, req *connect.Request[hostv1.HostRequest]) (
	*connect.Response[hostv1.HostResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceHostProcedure)
	if err != nil {
		return nil, err
	}
	version := req.Msg.GetImageVersion()
	// an empty version reads every size not ready and not admitting (R16)
	if version != "" && !records.ValidImageVersion(version) {
		return nil, invalid("image_version must look like 2026.12.1")
	}
	h := s.d.VMs.Host(c, version)
	if h == nil {
		return nil, connect.NewError(connect.CodeInternal, errors.New("the core has no reading"))
	}
	var own uint32
	if !c.Production() {
		if own, err = s.live(c); err != nil {
			return nil, answer(err)
		}
	}
	out := scopeHost(c, h, own)
	if version == "" {
		for _, sz := range out.GetSizes() {
			sz.TemplateReady, sz.Admits = false, false
		}
	}
	return connect.NewResponse(out), nil
}

// live counts the caller's own VMs that are not gone, as the core holds them
func (s *Server) live(c Caller) (uint32, error) {
	var n uint32
	page := ""
	for {
		rs, next, err := s.d.VMs.List(c, nil, page, maxPage)
		if err != nil {
			return 0, err
		}
		for _, r := range rs {
			if owns(c, r) && r.State != records.StateGone {
				n++
			}
		}
		if next == "" {
			return n, nil
		}
		page = next
	}
}

// PutGateCertificate replaces the relay's certificate and key, never logging either
func (s *Server) PutGateCertificate(ctx context.Context,
	req *connect.Request[hostv1.PutGateCertificateRequest]) (
	*connect.Response[hostv1.PutGateCertificateResponse], error,
) {
	if _, err := s.enter(ctx, hostv1connect.HostServicePutGateCertificateProcedure); err != nil {
		return nil, err
	}
	b, err := GateFile(req.Msg.GetCertPem(), req.Msg.GetKeyPem(), s.d.Now())
	if err != nil {
		return nil, invalid("%v", err)
	}
	if err := WriteGateFile(s.d.Cfg.Relay.CertDir, b); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&hostv1.PutGateCertificateResponse{}), nil
}

// GateFile checks a certificate chain and its key and answers them as the relay's one file
func GateFile(chain, key []byte, now time.Time) ([]byte, error) {
	if len(chain) == 0 || len(key) == 0 {
		return nil, errors.New("the certificate and its key are both needed")
	}
	if len(chain) > maxGatePEM || len(key) > maxGatePEM {
		return nil, fmt.Errorf("the certificate and the key are each at most %d bytes",
			maxGatePEM)
	}
	pair, err := tls.X509KeyPair(chain, key)
	if err != nil {
		return nil, errors.New("the certificate and the key do not form a pair")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, errors.New("the certificate does not parse")
	}
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil, fmt.Errorf("the certificate is valid from %s to %s, not now",
			leaf.NotBefore.UTC().Format(time.RFC3339), leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	var out bytes.Buffer
	for _, der := range pair.Certificate {
		if err := pem.Encode(&out, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
			return nil, err
		}
	}
	for rest := key; ; {
		var blk *pem.Block
		if blk, rest = pem.Decode(rest); blk == nil {
			return nil, errors.New("the key holds no private key block")
		}
		if blk.Type == "PRIVATE KEY" || strings.HasSuffix(blk.Type, " PRIVATE KEY") {
			if err := pem.Encode(&out, &pem.Block{Type: blk.Type, Bytes: blk.Bytes}); err != nil {
				return nil, errors.New("the key does not encode")
			}
			return out.Bytes(), nil
		}
	}
}

// WriteGateFile replaces dir's gate file whole, 0640 in dir's group, by a fsynced rename
func WriteGateFile(dir string, b []byte) (err error) {
	fi, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("the relay's certificate folder: %w", err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.IsDir() || fi.Mode().Perm()&0o022 != 0 || int(st.Uid) != os.Geteuid() {
		return fmt.Errorf("%s must be a folder of the core's user that no other may write", dir)
	}
	f, err := os.CreateTemp(dir, ".gate-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if err := f.Chown(-1, int(st.Gid)); err != nil {
		return err
	}
	if err := f.Chmod(0o640); err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, hostcfg.GateCertFile)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// TLSFiles names the server's certificate, its key and the CA that signs client certificates
type TLSFiles struct {
	Cert, Key, CA string
}

// KeysDir holds the core's keys, mode 0700
const KeysDir = "/var/lib/bugnet-host/keys"

// ServerTLSFiles names, in dir, the server pair and CA that mtls init --host writes
func ServerTLSFiles(dir string) TLSFiles {
	return TLSFiles{
		Cert: filepath.Join(dir, "host-server.pem"),
		Key:  filepath.Join(dir, "host-server-key.pem"),
		CA:   filepath.Join(dir, "host-ca.pem"),
	}
}

// Listen binds the API for TLS 1.3, client certificates and 1,000 streams, the caller serves it
func Listen(cfg hostcfg.Config, h http.Handler, f TLSFiles) (*http.Server, net.Listener, error) {
	if err := cfg.CheckPins(); err != nil {
		return nil, nil, err
	}
	tc, err := serverTLS(cfg, f)
	if err != nil {
		return nil, nil, err
	}
	ln, err := net.Listen("tcp4", cfg.APIAddr)
	if err != nil {
		return nil, nil, err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	srv := &http.Server{
		Addr: ln.Addr().String(), Handler: h, TLSConfig: tc, Protocols: protocols,
		HTTP2:             &http.HTTP2Config{MaxConcurrentStreams: int(cfg.MaxStreams)},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    64 << 10,
	}
	return srv, ln, nil
}

// serverTLS loads the server pair and the client CA, and refuses a handshake no pin names
func serverTLS(cfg hostcfg.Config, f TLSFiles) (*tls.Config, error) {
	fi, err := os.Stat(f.Key)
	if err != nil {
		return nil, err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("the server key %s must be readable by its owner alone", f.Key)
	}
	pair, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("the server pair: %w", err)
	}
	pool, err := clientCAs(f.CA)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{pair},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              pool,
		SessionTicketsDisabled: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("no client certificate")
			}
			id, err := pinned(cfg, cs.PeerCertificates[0])
			if err != nil {
				return err
			}
			if id.From == hostcfg.FromLocal {
				return fmt.Errorf("%s calls over the root socket alone", id.Name)
			}
			return nil
		},
	}, nil
}

// clientCAs reads the CA file, every block a CA certificate and at least one
func clientCAs(path string) (*x509.CertPool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	n := 0
	for rest := b; ; {
		var blk *pem.Block
		if blk, rest = pem.Decode(rest); blk == nil {
			break
		}
		c, err := x509.ParseCertificate(blk.Bytes)
		if blk.Type != "CERTIFICATE" || err != nil || !c.IsCA {
			return nil, fmt.Errorf("%s must hold CA certificates alone", path)
		}
		pool.AddCert(c)
		n++
	}
	if n == 0 {
		return nil, fmt.Errorf("%s holds no CA certificate", path)
	}
	return pool, nil
}
