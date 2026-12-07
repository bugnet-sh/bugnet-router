package self

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

// fakeIdentity is the TLS identity the fake daemon gives every caller
const fakeIdentity = "self-client"

// fakeVM is one VM the fake daemon keeps
type fakeVM struct {
	vm        *hostv1.VM
	tokenHash [32]byte
	port      uint32
}

// fakeHost is an in-memory HostService whose VMs run commands and keep files on this machine
type fakeHost struct {
	hostv1connect.UnimplementedHostServiceHandler
	srv *httptest.Server

	mu        sync.Mutex
	vms       map[string]*fakeVM
	calls     map[string]int
	faults    map[string]error
	aborts    map[string]bool
	creates   []*hostv1.CreateVMRequest
	versions  []string
	host      *hostv1.HostResponse
	hostNow   func() time.Time
	certs     [][2][]byte
	pageSize  int
	cutReads  bool
	chunks    []int
	waitsLeft map[string]int
	// protos holds each request's protocol and TLS version, as HTTP/2.0 and 772 for TLS 1.3
	protos []string
	// dirs are the directories WriteFile and OpenWriter wrote into
	dirs []string
	// spills is the local folder that stands in for the guest's spillDir
	spills string
	// execs holds the argv of each exec the fake ran, as the router sent it
	execs [][]string
}

func newFakeHost(t *testing.T) *fakeHost { return startFake(t, nil) }

// startFake serves the fake over HTTP/2 with TLS, from conf when it is set
func startFake(t *testing.T, conf *tls.Config) *fakeHost {
	t.Helper()
	f := &fakeHost{
		vms: map[string]*fakeVM{}, calls: map[string]int{}, faults: map[string]error{},
		aborts: map[string]bool{}, hostNow: time.Now, pageSize: 100, waitsLeft: map[string]int{},
		host: roomyHost(), spills: t.TempDir(),
	}
	path, h := hostv1connect.NewHostServiceHandler(f)
	mux := http.NewServeMux()
	mux.Handle(path, h)
	f.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter,
		r *http.Request) {
		f.mu.Lock()
		f.protos = append(f.protos, fmt.Sprintf("%s %d", r.Proto, r.TLS.Version))
		f.mu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	f.srv.EnableHTTP2 = true
	f.srv.TLS = conf
	f.srv.StartTLS()
	t.Cleanup(f.srv.Close)
	t.Cleanup(f.removeContractDirs)
	return f
}

// contractDirs starts the directories the contract run writes outside the test's own temp dirs
const contractDirs = "/tmp/bugnet-contract-"

// removeContractDirs removes the contract run's directories the fake wrote files into
func (f *fakeHost) removeContractDirs() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, dir := range f.dirs {
		if top, _, ok := strings.Cut(strings.TrimPrefix(dir, contractDirs), "/"); ok ||
			strings.HasPrefix(dir, contractDirs) {
			_ = os.RemoveAll(contractDirs + top)
		}
	}
}

// madeDir makes the parents of name and remembers them for removeContractDirs
func (f *fakeHost) madeDir(name string) error {
	dir := filepath.Dir(name)
	f.mu.Lock()
	f.dirs = append(f.dirs, dir)
	f.mu.Unlock()
	return os.MkdirAll(dir, 0o755)
}

// local maps a guest path under spillDir to the fake's own folder, any other path as it is
func (f *fakeHost) local(name string) string {
	if rest, ok := strings.CutPrefix(name, spillDir+"/"); ok {
		return filepath.Join(f.spills, rest)
	}
	return name
}

// client is a HostService client that reaches the fake over HTTP/2
func (f *fakeHost) client() hostv1connect.HostServiceClient {
	return hostv1connect.NewHostServiceClient(f.srv.Client(), f.srv.URL)
}

// provider builds an adapter on the fake with test settings, closed when the test ends
func (f *fakeHost) provider(t *testing.T, opts ...Option) *Provider {
	t.Helper()
	return newOn(t, testSettings(), append([]Option{WithClient(f.client())}, opts...)...)
}

// newOn builds an adapter from s and opts, closed when the test ends
func newOn(t *testing.T, s Settings, opts ...Option) *Provider {
	t.Helper()
	p, err := New(s, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// count is how often method was called
func (f *fakeHost) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

// fail makes the next call of method answer err
func (f *fakeHost) fail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults[method] = err
}

// abort makes the next call of method reset its stream after reading the request
func (f *fakeHost) abort(method string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.aborts[method] = true
}

// enter counts a call of method and answers its injected fault
func (f *fakeHost) enter(method string) error {
	f.mu.Lock()
	f.calls[method]++
	abort := f.aborts[method]
	delete(f.aborts, method)
	err := f.faults[method]
	delete(f.faults, method)
	f.mu.Unlock()
	if abort {
		panic(http.ErrAbortHandler)
	}
	return err
}

// roomyHost is a Host answer of a server with room for every size
func roomyHost() *hostv1.HostResponse {
	return &hostv1.HostResponse{
		MaxVms: 512, Sizes: []*hostv1.SizeState{
			{Name: "canary", TemplateReady: true, Admits: true},
			{Name: "2x2", TemplateReady: true, Admits: true},
			{Name: "2x4", TemplateReady: true, Admits: true},
			{Name: "4x8", TemplateReady: true, Admits: true},
			{Name: "4x12", TemplateReady: true, Admits: true},
		},
	}
}

// setHost changes the Host answer under the fake's lock
func (f *fakeHost) setHost(change func(h *hostv1.HostResponse)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f.host)
}

// resetHost makes the Host answer a server with room for every size again
func (f *fakeHost) resetHost() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.host = roomyHost()
}

// setVM changes one VM under the fake's lock
func (f *fakeHost) setVM(t *testing.T, id string, change func(vm *hostv1.VM)) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vms[id]
	if !ok {
		t.Fatalf("the fake has no VM %s", id)
	}
	change(v.vm)
}

// lastCreate is the newest CreateVM request the fake received
func (f *fakeHost) lastCreate() *hostv1.CreateVMRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) == 0 {
		return nil
	}
	return f.creates[len(f.creates)-1]
}

// refuse is a daemon refusal carrying code as its Refusal detail
func refuse(code hostv1.RefusalCode, format string, args ...any) error {
	e := connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(format, args...))
	d, err := connect.NewErrorDetail(&hostv1.Refusal{Code: code})
	if err != nil {
		panic(err)
	}
	e.AddDetail(d)
	return e
}

// fakeID is the VM id the daemon derives from the identity, the deployment and the key
func fakeID(deployment, key string) string {
	sum := sha256.Sum256([]byte(fakeIdentity + "\x00" + deployment + "\x00" + key))
	return "vm-" + hex.EncodeToString(sum[:])[:20]
}

// live finds a VM that has not ended
func (f *fakeHost) live(id string) (*fakeVM, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vms[id]
	if !ok || v.vm.GetState() == hostv1.VMState_VM_STATE_GONE {
		return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "no live VM %s", id)
	}
	return v, nil
}

func clone(vm *hostv1.VM) *hostv1.VM { return proto.Clone(vm).(*hostv1.VM) }

/* VMs */

func (f *fakeHost) CreateVM(
	_ context.Context, req *connect.Request[hostv1.CreateVMRequest],
) (*connect.Response[hostv1.CreateVMResponse], error) {
	if err := f.enter("CreateVM"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, proto.Clone(req.Msg).(*hostv1.CreateVMRequest))
	id := fakeID(req.Msg.GetDeployment(), req.Msg.GetKey())
	if v, ok := f.vms[id]; ok {
		return connect.NewResponse(&hostv1.CreateVMResponse{Vm: clone(v.vm)}), nil
	}
	now := time.Now()
	v := &fakeVM{vm: &hostv1.VM{
		Id: id, State: hostv1.VMState_VM_STATE_RUNNING, Labels: maps.Clone(req.Msg.GetLabels()),
		Size: req.Msg.GetSize(), ImageVersion: req.Msg.GetImageVersion(),
		CreatedAt: timestamppb.New(now),
		ExpiresAt: timestamppb.New(now.Add(req.Msg.GetLifetime().AsDuration())),
	}}
	f.vms[id] = v
	return connect.NewResponse(&hostv1.CreateVMResponse{Vm: clone(v.vm)}), nil
}

func (f *fakeHost) WaitVM(
	_ context.Context, req *connect.Request[hostv1.WaitVMRequest],
) (*connect.Response[hostv1.WaitVMResponse], error) {
	if err := f.enter("WaitVM"); err != nil {
		return nil, err
	}
	v, err := f.live(req.Msg.GetId())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if left := f.waitsLeft[v.vm.GetId()]; left > 0 {
		if f.waitsLeft[v.vm.GetId()] = left - 1; left == 1 {
			v.vm.State = hostv1.VMState_VM_STATE_RUNNING
		}
	}
	return connect.NewResponse(&hostv1.WaitVMResponse{Vm: clone(v.vm)}), nil
}

func (f *fakeHost) GetVM(
	_ context.Context, req *connect.Request[hostv1.GetVMRequest],
) (*connect.Response[hostv1.GetVMResponse], error) {
	if err := f.enter("GetVM"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vms[req.Msg.GetId()]
	if !ok {
		return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "no VM %s", req.Msg.GetId())
	}
	return connect.NewResponse(&hostv1.GetVMResponse{Vm: clone(v.vm)}), nil
}

func (f *fakeHost) ListVMs(
	_ context.Context, req *connect.Request[hostv1.ListVMsRequest],
) (*connect.Response[hostv1.ListVMsResponse], error) {
	if err := f.enter("ListVMs"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var all []*hostv1.VM
	for _, id := range slices.Sorted(maps.Keys(f.vms)) {
		vm := f.vms[id].vm
		if vm.GetState() == hostv1.VMState_VM_STATE_GONE {
			continue
		}
		match := true
		for k, want := range req.Msg.GetSelector() {
			if vm.GetLabels()[k] != want {
				match = false
			}
		}
		if match {
			all = append(all, clone(vm))
		}
	}
	from := 0
	if tok := req.Msg.GetPageToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil {
			return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "bad page token")
		}
		from = n
	}
	to := min(from+f.pageSize, len(all))
	resp := &hostv1.ListVMsResponse{Vms: all[min(from, len(all)):to]}
	if to < len(all) {
		resp.NextPageToken = strconv.Itoa(to)
	}
	return connect.NewResponse(resp), nil
}

func (f *fakeHost) DestroyVM(
	_ context.Context, req *connect.Request[hostv1.DestroyVMRequest],
) (*connect.Response[hostv1.DestroyVMResponse], error) {
	if err := f.enter("DestroyVM"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vms[req.Msg.GetId()]
	if !ok {
		return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "no VM %s", req.Msg.GetId())
	}
	if v.vm.GetState() != hostv1.VMState_VM_STATE_GONE {
		v.vm.State = hostv1.VMState_VM_STATE_GONE
		v.vm.EndReason = "destroyed"
		v.vm.EndedAt = timestamppb.Now()
	}
	return connect.NewResponse(&hostv1.DestroyVMResponse{}), nil
}

func (f *fakeHost) SetLifetime(
	_ context.Context, req *connect.Request[hostv1.SetLifetimeRequest],
) (*connect.Response[hostv1.SetLifetimeResponse], error) {
	if err := f.enter("SetLifetime"); err != nil {
		return nil, err
	}
	v, err := f.live(req.Msg.GetId())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v.vm.ExpiresAt = req.Msg.GetUntil()
	return connect.NewResponse(&hostv1.SetLifetimeResponse{}), nil
}

func (f *fakeHost) OpenGate(
	_ context.Context, req *connect.Request[hostv1.OpenGateRequest],
) (*connect.Response[hostv1.OpenGateResponse], error) {
	if err := f.enter("OpenGate"); err != nil {
		return nil, err
	}
	v, err := f.live(req.Msg.GetId())
	if err != nil {
		return nil, err
	}
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	f.mu.Lock()
	defer f.mu.Unlock()
	v.tokenHash, v.port = sha256.Sum256(raw), req.Msg.GetPort()
	token := base64.RawURLEncoding.EncodeToString(raw)
	return connect.NewResponse(&hostv1.OpenGateResponse{RouteToken: token}), nil
}

/* Exec and files */

func (f *fakeHost) Exec(
	ctx context.Context, req *connect.Request[hostv1.ExecRequest],
	stream *connect.ServerStream[hostv1.ExecResponse],
) error {
	if err := f.enter("Exec"); err != nil {
		return err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return err
	}
	argv := req.Msg.GetArgv()
	if len(argv) == 0 {
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "no argv")
	}
	// The daemon's helper refuses a request whose agent wire JSON passes the wire's cap
	js, err := json.Marshal(agentwire.Request{Call: agentwire.CallExec, Argv: argv,
		Cwd: req.Msg.GetCwd(), Env: req.Msg.GetEnv()})
	if err != nil || len(js) > agentwire.DefaultLimits().MaxJSON {
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "a request of %d bytes", len(js))
	}
	f.mu.Lock()
	f.execs = append(f.execs, slices.Clone(argv))
	f.mu.Unlock()
	argv = slices.Clone(argv)
	for i, a := range argv {
		argv[i] = f.local(a)
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = req.Msg.GetCwd()
	cmd.Env = os.Environ()
	for k, v := range req.Msg.GetEnv() {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "start: %v", err)
	}
	buf := make([]byte, 32<<10)
	for {
		n, rerr := out.Read(buf)
		if n > 0 {
			frame := &hostv1.ExecResponse_Stdout{Stdout: slices.Clone(buf[:n])}
			if err := stream.Send(&hostv1.ExecResponse{Frame: frame}); err != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				return err
			}
		}
		if rerr != nil {
			break
		}
	}
	code := 0
	if err := cmd.Wait(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return err
		}
		code = ee.ExitCode()
	}
	frame := &hostv1.ExecResponse_ExitCode{ExitCode: int32(code)}
	return stream.Send(&hostv1.ExecResponse{Frame: frame})
}

// fsError maps a local file error to the daemon's refusal
func fsError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND, "%v", err)
	case err != nil:
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "%v", err)
	}
	return nil
}

func localEntry(name string, info fs.FileInfo) *hostv1.FileEntry {
	return &hostv1.FileEntry{
		Path: name, Size: uint64(info.Size()), IsDir: info.IsDir(),
		Regular: info.Mode().IsRegular(), Mode: uint32(info.Mode()),
		Modified: timestamppb.New(info.ModTime()),
	}
}

func (f *fakeHost) ReadFile(
	_ context.Context, req *connect.Request[hostv1.ReadFileRequest],
) (*connect.Response[hostv1.ReadFileResponse], error) {
	if err := f.enter("ReadFile"); err != nil {
		return nil, err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return nil, err
	}
	file, err := os.Open(req.Msg.GetPath())
	if err != nil {
		return nil, fsError(err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, fsError(err)
	}
	buf := make([]byte, req.Msg.GetLength())
	n, err := file.ReadAt(buf, int64(req.Msg.GetOffset()))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fsError(err)
	}
	eof := int64(req.Msg.GetOffset())+int64(n) >= info.Size()
	return connect.NewResponse(&hostv1.ReadFileResponse{Data: buf[:n], Eof: eof}), nil
}

func (f *fakeHost) WriteFile(
	_ context.Context, req *connect.Request[hostv1.WriteFileRequest],
) (*connect.Response[hostv1.WriteFileResponse], error) {
	if err := f.enter("WriteFile"); err != nil {
		return nil, err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return nil, err
	}
	name := f.local(req.Msg.GetPath())
	if err := f.madeDir(name); err != nil {
		return nil, fsError(err)
	}
	tmp := filepath.Join(filepath.Dir(name), provider.TempName(filepath.Base(name)))
	if err := os.WriteFile(tmp, req.Msg.GetData(), 0o600); err != nil {
		return nil, fsError(err)
	}
	if err := os.Chmod(tmp, fs.FileMode(req.Msg.GetMode())); err != nil {
		return nil, fsError(err)
	}
	if err := os.Rename(tmp, name); err != nil {
		_ = os.Remove(tmp)
		return nil, fsError(err)
	}
	return connect.NewResponse(&hostv1.WriteFileResponse{}), nil
}

func (f *fakeHost) ListFiles(
	_ context.Context, req *connect.Request[hostv1.ListFilesRequest],
) (*connect.Response[hostv1.ListFilesResponse], error) {
	if err := f.enter("ListFiles"); err != nil {
		return nil, err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return nil, err
	}
	resp := &hostv1.ListFilesResponse{}
	limit := int(req.Msg.GetLimit())
	var walk func(dir string, depth uint32) error
	walk = func(dir string, depth uint32) error {
		des, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, de := range des {
			if len(resp.Entries) >= limit {
				resp.Truncated = true
				return nil
			}
			info, err := de.Info()
			if err != nil {
				continue
			}
			name := filepath.Join(dir, de.Name())
			resp.Entries = append(resp.Entries, localEntry(name, info))
			if de.IsDir() && depth > 1 {
				if err := walk(name, depth-1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(req.Msg.GetPath(), max(req.Msg.GetDepth(), 1)); err != nil {
		return nil, fsError(err)
	}
	return connect.NewResponse(resp), nil
}

func (f *fakeHost) StatFile(
	_ context.Context, req *connect.Request[hostv1.StatFileRequest],
) (*connect.Response[hostv1.StatFileResponse], error) {
	if err := f.enter("StatFile"); err != nil {
		return nil, err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return nil, err
	}
	info, err := os.Lstat(req.Msg.GetPath())
	if err != nil {
		return nil, fsError(err)
	}
	return connect.NewResponse(&hostv1.StatFileResponse{
		Entry: localEntry(req.Msg.GetPath(), info),
	}), nil
}

func (f *fakeHost) OpenReader(
	_ context.Context, req *connect.Request[hostv1.OpenReaderRequest],
	stream *connect.ServerStream[hostv1.OpenReaderResponse],
) error {
	if err := f.enter("OpenReader"); err != nil {
		return err
	}
	if _, err := f.live(req.Msg.GetId()); err != nil {
		return err
	}
	name := req.Msg.GetPath()
	info, err := os.Lstat(name)
	if err != nil {
		return fsError(err)
	}
	if !info.Mode().IsRegular() {
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "%s is not a regular file", name)
	}
	offset := int64(req.Msg.GetOffset())
	if offset > info.Size() {
		return refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "offset past the end")
	}
	file, err := os.Open(name)
	if err != nil {
		return fsError(err)
	}
	defer func() { _ = file.Close() }()
	first := &hostv1.OpenReaderResponse_Entry{Entry: localEntry(name, info)}
	if err := stream.Send(&hostv1.OpenReaderResponse{Frame: first}); err != nil {
		return err
	}
	left := info.Size() - offset
	f.mu.Lock()
	if f.cutReads {
		left = max(left-3, 0)
	}
	f.mu.Unlock()
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return fsError(err)
	}
	r := io.LimitReader(file, left)
	buf := make([]byte, 64<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			data := &hostv1.OpenReaderResponse_Data{Data: slices.Clone(buf[:n])}
			if err := stream.Send(&hostv1.OpenReaderResponse{Frame: data}); err != nil {
				return err
			}
		}
		if err != nil {
			return nil
		}
	}
}

func (f *fakeHost) OpenWriter(
	_ context.Context, stream *connect.ClientStream[hostv1.OpenWriterRequest],
) (*connect.Response[hostv1.OpenWriterResponse], error) {
	if err := f.enter("OpenWriter"); err != nil {
		return nil, err
	}
	if !stream.Receive() {
		return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "no header")
	}
	h := stream.Msg().GetHeader()
	if h == nil {
		return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "no header first")
	}
	if _, err := f.live(h.GetId()); err != nil {
		return nil, err
	}
	name := h.GetPath()
	if err := f.madeDir(name); err != nil {
		return nil, fsError(err)
	}
	tmp := filepath.Join(filepath.Dir(name), provider.TempName(filepath.Base(name)))
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fsError(err)
	}
	committed := false
	defer func() {
		_ = file.Close()
		if !committed {
			_ = os.Remove(tmp)
		}
	}()
	sum := sha256.New()
	var n uint64
	for stream.Receive() {
		switch fr := stream.Msg().GetFrame().(type) {
		case *hostv1.OpenWriterRequest_Chunk:
			f.mu.Lock()
			f.chunks = append(f.chunks, len(fr.Chunk))
			f.mu.Unlock()
			if _, err := file.Write(fr.Chunk); err != nil {
				return nil, fsError(err)
			}
			sum.Write(fr.Chunk)
			n += uint64(len(fr.Chunk))
		case *hostv1.OpenWriterRequest_Commit:
			got := sum.Sum(nil)
			switch {
			case n != h.GetSize():
				return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "%d of %d bytes", n,
					h.GetSize())
			case string(fr.Commit.GetSha256()) != string(got):
				return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "commit sum differs")
			case len(h.GetSha256()) > 0 && string(h.GetSha256()) != string(got):
				return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "header sum differs")
			}
			if err := file.Chmod(fs.FileMode(h.GetMode())); err != nil {
				return nil, fsError(err)
			}
			if err := os.Rename(tmp, name); err != nil {
				return nil, fsError(err)
			}
			committed = true
			info, err := os.Lstat(name)
			if err != nil {
				return nil, fsError(err)
			}
			entry := localEntry(name, info)
			return connect.NewResponse(&hostv1.OpenWriterResponse{Entry: entry}), nil
		default:
			return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "a second header")
		}
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	return nil, refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "the stream ended with no commit")
}

/* Host */

func (f *fakeHost) Host(
	_ context.Context, req *connect.Request[hostv1.HostRequest],
) (*connect.Response[hostv1.HostResponse], error) {
	if err := f.enter("Host"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.versions = append(f.versions, req.Msg.GetImageVersion())
	out := proto.Clone(f.host).(*hostv1.HostResponse)
	out.Now = timestamppb.New(f.hostNow())
	active := 0
	for _, v := range f.vms {
		if v.vm.GetState() != hostv1.VMState_VM_STATE_GONE {
			active++
		}
	}
	if out.Active == 0 {
		out.Active = uint32(active)
	}
	return connect.NewResponse(out), nil
}

func (f *fakeHost) PutGateCertificate(
	_ context.Context, req *connect.Request[hostv1.PutGateCertificateRequest],
) (*connect.Response[hostv1.PutGateCertificateResponse], error) {
	if err := f.enter("PutGateCertificate"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.certs = append(f.certs, [2][]byte{req.Msg.GetCertPem(), req.Msg.GetKeyPem()})
	return connect.NewResponse(&hostv1.PutGateCertificateResponse{}), nil
}
