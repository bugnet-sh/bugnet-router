package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/durationpb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// app is what the control socket's handlers act on, the core and its stores
type app struct {
	cfg     hostcfg.Config
	core    *core.Core
	records *records.Store
	tdeps   templates.Deps
	images  string
	keys    string
	exe     string
	helpers string
	pool    interface{ AttachOrigin(string) (string, error) }
	pull    func(ctx context.Context, exe, parent string, rec images.Record, dst string,
		cred pullCred) error
	// pullMu lets one image pull or template retire run at a time
	pullMu sync.Mutex
	now    func() time.Time
	// life is the core's context, which a window runs on so a dropped call never ends it
	life context.Context
	// runWindow is the core's RunWindow unless a test sets it
	runWindow func(ctx context.Context, now bool) ([]string, error)
}

// handler answers one parsed command
type handler func(ctx context.Context, p ctl.Parsed) ctl.Response

// The bounds of what a lab command reads back and how long a lab VM lives
const (
	labLife      = time.Hour
	labExecWait  = 10 * time.Minute
	maxLabOutput = 1 << 20
	maxPEMBytes  = 64 << 10
)

// dispatch parses a request and runs its handler, every command ctl.Serve passes having one
func dispatch(h map[string]handler) func(context.Context, ctl.Request) ctl.Response {
	return func(ctx context.Context, r ctl.Request) ctl.Response {
		c, ok := ctl.Find(r.Cmd)
		if !ok {
			return fail("no command %q", r.Cmd)
		}
		p, err := c.Parse(r.Args)
		if err != nil {
			return fail("%v", err)
		}
		f, ok := h[c.Name]
		if !ok {
			return fail("the core has no handler for %s", c.Name)
		}
		return f(ctx, p)
	}
}

func fail(format string, args ...any) ctl.Response {
	return ctl.Response{Err: fmt.Sprintf(format, args...)}
}

func done(lines ...string) ctl.Response { return ctl.Response{OK: true, Lines: lines} }

// failed is a command that failed with err, the lines it got to kept
func failed(err error, lines ...string) ctl.Response {
	return ctl.Response{Lines: lines, Err: err.Error()}
}

// handlers maps every bugnet-hostctl command the core runs to its handler (S21)
func (a *app) handlers() map[string]handler {
	return map[string]handler{
		"status":          a.status,
		"cordon":          a.cordon,
		"uncordon":        a.uncordon,
		"drain-by":        a.drainBy,
		"destroy":         a.destroy,
		"image pull":      a.imagePull,
		"template build":  a.templateBuild,
		"template check":  a.templateCheck,
		"template retire": a.templateRetire,
		"template list":   a.templateList,
		"allow":           a.allow,
		"certs":           a.certs,
		"certs put":       a.certsPut,
		"lab create":      a.labCreate,
		"lab exec":        a.labExec,
		"lab destroy":     a.labDestroy,
		"whois":           a.whois,
		"window now":      a.window(true),
		"window run":      a.window(false),
		"ping":            a.ping,
	}
}

// status reads ok while the core holds no problem line, as a ship waits for (spec 8.2)
func (a *app) status(context.Context, ctl.Parsed) ctl.Response {
	h := a.core.Host(core.Caller{Identity: hostcfg.Identity{Name: core.SelfClient,
		Deployment: core.MainDeployment}}, "")
	lines := []string{fmt.Sprintf("version %s boot %s", h.GetVersion(), h.GetBootId())}
	if h.GetCordoned() {
		lines = append(lines, "cordoned: "+h.GetCordonReason())
	} else {
		lines = append(lines, "taking creates")
	}
	if d := h.GetDrainBy(); d != nil {
		lines = append(lines, "drain_by "+d.AsTime().UTC().Format(time.RFC3339))
	}
	lines = append(lines, fmt.Sprintf("vms %d of %d", h.GetActive(), h.GetMaxVms()),
		fmt.Sprintf("memory used %d MiB of a budget of %d MiB, %d MiB available, cpu some %.1f%%",
			h.GetUsedMib(), h.GetBudgetMib(), h.GetMemAvailableMib(), h.GetCpuSomeAvg10()))
	for _, t := range a.tdeps.Store.List() {
		state := "building"
		if t.Ready {
			state = fmt.Sprintf("ready, %d MiB non-zero", (t.NonZeroBytes+1<<20-1)>>20)
		}
		lines = append(lines, fmt.Sprintf("template %s %s %s", t.Version, t.Size, state))
	}
	// the Host answer's lines, a host the core has not read yet among them
	return statusOf(lines, h.GetProblems())
}

// statusOf reads ok, first, with no problem line, and fails naming each line otherwise
func statusOf(lines, problems []string) ctl.Response {
	for _, p := range problems {
		lines = append(lines, "problem: "+p)
	}
	if len(problems) > 0 {
		return ctl.Response{Lines: lines, Err: fmt.Sprintf("%d problem lines", len(problems))}
	}
	return done(append([]string{"ok"}, lines...)...)
}

func (a *app) cordon(_ context.Context, p ctl.Parsed) ctl.Response {
	a.core.Cordon(p.Flags["reason"])
	return done("cordoned")
}

func (a *app) uncordon(context.Context, ctl.Parsed) ctl.Response {
	a.core.Uncordon()
	return done("uncordoned")
}

func (a *app) drainBy(_ context.Context, p ctl.Parsed) ctl.Response {
	if p.Args[0] == "clear" {
		a.core.SetOperatorDrainBy(time.Time{})
		return done("drain_by cleared")
	}
	t, err := time.Parse(time.RFC3339, p.Args[0])
	if err != nil {
		return failed(err)
	}
	a.core.SetOperatorDrainBy(t)
	return done("drain_by " + t.UTC().Format(time.RFC3339))
}

// destroy ends any VM as destroyed, which the router reads as an operator's end (spec 2.8)
func (a *app) destroy(ctx context.Context, p ctl.Parsed) ctl.Response {
	if err := a.core.Destroy(ctx, core.Caller{Local: true}, p.Args[0],
		records.EndDestroyed); err != nil {
		return failed(err)
	}
	return done("destroyed " + p.Args[0])
}

// imagePull fetches the base CI made by its digest as bnimage, checked against the record
func (a *app) imagePull(ctx context.Context, p ctl.Parsed) ctl.Response {
	rec := images.Record{Version: p.Flags["version"], Digest: p.Args[0],
		BaseSHA256: p.Flags["base-sha256"], KernelSHA256: p.Flags["kernel-sha256"],
		BlobSHA256: strings.TrimPrefix(p.Args[0], "sha256:")}
	base, err := a.pullImage(ctx, rec)
	if err != nil {
		return failed(err)
	}
	return done(fmt.Sprintf("pulled %s to %s", rec.Version, base))
}

// sizes names the size flag's one size or every size of host.toml
func (a *app) sizes(p ctl.Parsed) ([]string, error) {
	if s, ok := p.Flags["size"]; ok {
		if _, ok := a.cfg.SizeNamed(s); !ok {
			return nil, fmt.Errorf("host.toml has no size %s", s)
		}
		return []string{s}, nil
	}
	var out []string
	for _, s := range a.cfg.Sizes {
		out = append(out, s.Name)
	}
	return out, nil
}

// templateBuild builds each size the version lacks, one after another
func (a *app) templateBuild(ctx context.Context, p ctl.Parsed) ctl.Response {
	version := p.Flags["version"]
	sizes, err := a.sizes(p)
	if err != nil {
		return failed(err)
	}
	var lines []string
	for _, s := range sizes {
		if a.tdeps.Store.Ready(version, s) {
			lines = append(lines, fmt.Sprintf("%s %s is built already", version, s))
			continue
		}
		b, err := templates.Build(ctx, a.tdeps, version, s)
		if err != nil {
			return failed(fmt.Errorf("%s %s: %w", version, s, err), lines...)
		}
		lines = append(lines, fmt.Sprintf("built %s %s: %d of %d MiB non-zero", version, s,
			(b.NonZeroBytes+1<<20-1)>>20, b.MemBytes>>20))
	}
	return done(lines...)
}

// templateCheck clones each ready template twice and fails on any problem (spec 4.4 step 3)
func (a *app) templateCheck(ctx context.Context, p ctl.Parsed) ctl.Response {
	version := p.Flags["version"]
	sizes, err := a.sizes(p)
	if err != nil {
		return failed(err)
	}
	clones, err := a.core.Clones()
	if err != nil {
		return failed(err)
	}
	var lines []string
	bad := 0
	for _, s := range sizes {
		if !a.tdeps.Store.Ready(version, s) {
			if _, given := p.Flags["size"]; given {
				return failed(fmt.Errorf("%s %s is not built", version, s), lines...)
			}
			continue
		}
		problems, err := templates.Check(ctx, clones, version, s)
		if err != nil {
			return failed(fmt.Errorf("check %s %s: %w", version, s, err), lines...)
		}
		if len(problems) == 0 {
			lines = append(lines, fmt.Sprintf("check %s %s: ok", version, s))
		}
		for _, pr := range problems {
			lines = append(lines, fmt.Sprintf("check %s %s: %s", version, s, pr))
		}
		bad += len(problems)
	}
	if len(lines) == 0 {
		return failed(fmt.Errorf("%s has no template to check", version))
	}
	if bad > 0 {
		return ctl.Response{Lines: lines, Err: fmt.Sprintf("%d problems", bad)}
	}
	return done(lines...)
}

// templateRetire retires a version, never beside a pull that may install it
func (a *app) templateRetire(_ context.Context, p ctl.Parsed) ctl.Response {
	if !a.pullMu.TryLock() {
		return failed(errors.New("an image pull or a template retire runs, retire again once " +
			"it ends"))
	}
	defer a.pullMu.Unlock()
	if err := templates.Retire(a.tdeps, p.Args[0]); err != nil {
		return failed(err)
	}
	return done("retired " + p.Args[0])
}

// templateList prints one JSON object a line, which scripts/image.sh build self reads
func (a *app) templateList(context.Context, ctl.Parsed) ctl.Response {
	var lines []string
	for _, t := range a.tdeps.Store.List() {
		b, err := json.Marshal(t)
		if err != nil {
			return failed(err)
		}
		lines = append(lines, string(b))
	}
	return done(lines...)
}

func (a *app) allow(_ context.Context, p ctl.Parsed) ctl.Response {
	addr, err := netip.ParseAddr(p.Args[0])
	if err != nil {
		return failed(err)
	}
	d, err := time.ParseDuration(p.Flags["for"])
	if err != nil {
		return failed(err)
	}
	until := a.now().Add(d)
	if err := a.core.Allow(addr, until); err != nil {
		return failed(err)
	}
	return done(fmt.Sprintf("dev_sources %s until %s", addr, until.UTC().Format(time.RFC3339)))
}

// certs prints the end of each certificate the host serves or trusts
func (a *app) certs(context.Context, ctl.Parsed) ctl.Response {
	var lines []string
	files := a.certFiles()
	for _, name := range slices.Sorted(maps.Keys(files)) {
		path := files[name]
		end, err := certEnd(path)
		if err != nil {
			lines = append(lines, fmt.Sprintf("%s %s: %v", name, path, err))
			continue
		}
		lines = append(lines, fmt.Sprintf("%s %s: until %s", name, path,
			end.UTC().Format(time.RFC3339)))
	}
	return done(lines...)
}

// certFiles names the server's pair, the client CA and the relay's certificate
func (a *app) certFiles() map[string]string {
	f := core.ServerTLSFiles(a.keys)
	return map[string]string{"api": f.Cert, "client-ca": f.CA,
		"relay": filepath.Join(a.cfg.Relay.CertDir, hostcfg.GateCertFile)}
}

// certsPut installs the relay's chain and key from two root-owned files (S23)
func (a *app) certsPut(_ context.Context, p ctl.Parsed) ctl.Response {
	chain, err := readRootFile(p.Args[0])
	if err != nil {
		return failed(err)
	}
	key, err := readRootFile(p.Args[1])
	if err != nil {
		return failed(err)
	}
	b, err := core.GateFile(chain, key, a.now())
	if err != nil {
		return failed(err)
	}
	if err := core.WriteGateFile(a.cfg.Relay.CertDir, b); err != nil {
		return failed(err)
	}
	return done("the relay's certificate is in " + a.cfg.Relay.CertDir)
}

// readRootFile reads a regular file root owns, never through a link, at most maxPEMBytes
func readRootFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Uid != 0 {
		return nil, fmt.Errorf("%s is not a regular file of root's", path)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxPEMBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxPEMBytes {
		return nil, fmt.Errorf("%s is over %d bytes", path, maxPEMBytes)
	}
	return b, nil
}

// labCaller is the root socket's identity, a refusal when host.toml has none
func (a *app) labCaller() (core.Caller, error) {
	cl, ok := core.LabCaller(a.cfg)
	if !ok {
		return core.Caller{}, fmt.Errorf("host.toml has no identity from %s", hostcfg.FromLocal)
	}
	return cl, nil
}

// newestReady is the newest version whose template of size takes creates
func (a *app) newestReady(size string) (string, error) {
	var best string
	for _, t := range a.tdeps.Store.List() {
		if t.Ready && t.Size == size && (best == "" || window.CompareVersions(t.Version,
			best) > 0) {
			best = t.Version
		}
	}
	if best == "" {
		return "", fmt.Errorf("no template of %s is built", size)
	}
	return best, nil
}

// labCreate makes a lab VM through the core's own create, under the lab's caps (spec 3.12)
func (a *app) labCreate(ctx context.Context, p ctl.Parsed) ctl.Response {
	cl, err := a.labCaller()
	if err != nil {
		return failed(err)
	}
	size := p.Flags["size"]
	version, ok := p.Flags["version"]
	if !ok {
		if version, err = a.newestReady(size); err != nil {
			return failed(err)
		}
	}
	b := make([]byte, 8)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return failed(err)
	}
	rec, err := a.core.Create(ctx, cl, &hostv1.CreateVMRequest{
		Key: "lab-" + hex.EncodeToString(b), Deployment: cl.Identity.Deployment, Size: size,
		ImageVersion: version, Lifetime: durationpb.New(labLife),
		Labels: map[string]string{"lab": "1"}})
	if err != nil {
		return failed(err)
	}
	return done(rec.ID, fmt.Sprintf("%s at %s until %s", size, version,
		rec.ExpiresAt.UTC().Format(time.RFC3339)))
}

// labVM refuses an id that is not a lab VM of the root socket's identity
func (a *app) labVM(id string) (core.Caller, error) {
	cl, err := a.labCaller()
	if err != nil {
		return cl, err
	}
	rec, err := a.core.Get(cl, id)
	if err != nil {
		return cl, err
	}
	if rec.Client != cl.Identity.Name || rec.Deployment != cl.Identity.Deployment {
		return cl, fmt.Errorf("%s is not a lab VM", id)
	}
	return cl, nil
}

// labExec runs a command in a lab VM, its stdout printed and its exit status last
func (a *app) labExec(ctx context.Context, p ctl.Parsed) ctl.Response {
	id := p.Args[0]
	if _, err := a.labVM(id); err != nil {
		return failed(err)
	}
	ctx, cancel := context.WithTimeout(ctx, labExecWait)
	defer cancel()
	var out []byte
	end, err := a.core.Call(ctx, id, agentwire.Request{Call: agentwire.CallExec, Argv: p.Argv},
		nil, func(e envelope.Envelope) error {
			if e.Kind == envelope.KindOut && len(out) < maxLabOutput {
				out = append(out, e.Body[:min(len(e.Body), maxLabOutput-len(out))]...)
			}
			return nil
		})
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(out) == 0 {
		lines = nil
	}
	if err != nil {
		return failed(err, lines...)
	}
	if !end.HasExit {
		return failed(fmt.Errorf("the call ended with code %d and no exit", end.Code), lines...)
	}
	lines = append(lines, "exit "+strconv.Itoa(int(end.Exit)))
	if end.Exit != 0 {
		return ctl.Response{Lines: lines, Err: fmt.Sprintf("exit %d", end.Exit)}
	}
	return done(lines...)
}

func (a *app) labDestroy(ctx context.Context, p ctl.Parsed) ctl.Response {
	cl, err := a.labVM(p.Args[0])
	if err != nil {
		return failed(err)
	}
	if err := a.core.Destroy(ctx, cl, p.Args[0], records.EndDestroyed); err != nil {
		return failed(err)
	}
	return done("destroyed " + p.Args[0])
}

// whois names the VM whose slot held a source port at a time (spec 3.7, 8.7)
func (a *app) whois(_ context.Context, p ctl.Parsed) ctl.Response {
	port, err := strconv.Atoi(p.Args[0])
	if err != nil {
		return failed(err)
	}
	at, err := time.Parse(time.RFC3339, p.Args[1])
	if err != nil {
		return failed(err)
	}
	id, ok, err := a.core.Whois(port, at)
	switch {
	case err != nil:
		return failed(err)
	case !ok:
		return done(fmt.Sprintf("no VM held port %d at %s", port, at.UTC().Format(time.RFC3339)))
	}
	return done(id)
}

// window runs the patch window, now at once, else only at the announced window (S30)
func (a *app) window(now bool) handler {
	return func(context.Context, ctl.Parsed) ctl.Response {
		run := a.runWindow
		if run == nil {
			run = a.core.RunWindow
		}
		// the run outlives its call, so a dropped bugnet-hostctl never leaves its cordon standing
		ctx := a.life
		if ctx == nil {
			ctx = context.Background()
		}
		lines, err := run(ctx, now)
		if err != nil {
			return failed(err, lines...)
		}
		return done(lines...)
	}
}

// ping answers the problem lines, which bugnet-hostctl sends to the outside heartbeat
func (a *app) ping(context.Context, ctl.Parsed) ctl.Response {
	return done(a.core.Problems()...)
}
