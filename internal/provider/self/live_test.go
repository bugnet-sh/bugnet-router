package self

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/contract"
	"github.com/bugnet-sh/bugnet-router/internal/provider/livetest"
)

// The switches and places of the live rows (spec 9.1 and 9.2)
const (
	// liveEnv set to 1 runs the rows against the server, which they skip otherwise
	liveEnv = "BUGNET_SELF_LIVE"
	// sshEnv holds the admin SSH arguments with the destination last, as host-test.sh reads it
	sshEnv = "BUGNET_HOST_SSH"
	// shipEnv holds the ship-host.sh command line SELF5 runs during its create loop
	shipEnv = "BUGNET_SELF_SHIP"
	// devDeployment is the dev-client identity's one deployment
	devDeployment = "dev"
	// liveLabel holds each test's run id, which its cleanup destroys by
	liveLabel = "bugnet-live"

	hostctl    = "/opt/bugnet/host/current/bugnet-hostctl"
	hostTOML   = "/etc/bugnet-host/host.toml"
	recordsDir = "/var/lib/bugnet-host/vms"
	logsDir    = "/var/lib/bugnet-host/logs"
	pingSent   = "/var/lib/bugnet-host-ping/sent"
	cgroupRoot = "/sys/fs/cgroup"

	// liveOp bounds one call or exec of a row
	liveOp = 3 * time.Minute
	// liveLife is the lifetime of a row's sandbox, which outlives every row
	liveLife = 2 * time.Hour
	// sshWait bounds one admin SSH command that is not a long watch
	sshWait = 2 * time.Minute
	// guestHome is where file rows write inside the guest, on its disk and not a tmpfs
	guestHome = "/var/tmp"
	// cleanupWait bounds a row's cleanup, whose destroys may wait on a disk backlog (LR 3b)
	cleanupWait = 20 * time.Minute
	// slowDestroy is a destroy the cleanup logs, as one waits on another VM's writes
	slowDestroy = 30 * time.Second
)

// productionDeployment is the self-client identity's deployment, whose live VMs pause a big run
const productionDeployment = "main"

// moduleRoot is the router module's folder, found from this file's own path
func moduleRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("the source path of the live rows is unknown")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "..")
}

// liveSettings reads the dev identity of config/dev.toml, skipping unless BUGNET_SELF_LIVE is 1
func liveSettings(t *testing.T) Settings {
	t.Helper()
	if os.Getenv(liveEnv) != "1" {
		t.Skipf("%s=1 runs the self live rows against the server", liveEnv)
	}
	// dev.toml's paths are relative to the module root, as dev-up.sh runs from there
	t.Chdir(moduleRoot(t))
	cfg := livetest.Settings(t)
	c := cfg.Self
	if c.Addr == "" || c.ServerName == "" || c.GateHost == "" || c.CAFile == "" ||
		c.CertFile == "" || len(c.Sizes) == 0 {
		t.Fatal("config/dev.toml has no [self] dev identity")
	}
	if cfg.Images.Self.Version == "" {
		t.Fatal("config/dev.toml has no [images.self] version")
	}
	// the dev pair sits beside its certificate unless CREDENTIALS_DIRECTORY names another folder
	dir := cmp.Or(os.Getenv("CREDENTIALS_DIRECTORY"), filepath.Dir(c.CertFile))
	sizes := make([]provider.Size, 0, len(c.Sizes))
	for _, z := range c.Sizes {
		sizes = append(sizes, provider.Size{Name: z.Name, Resources: provider.Resources{
			VCPU: z.VCPU, MemoryMiB: z.MemoryMiB, DiskGiB: z.DiskGiB,
		}})
	}
	return Settings{
		Addr: c.Addr, ServerName: c.ServerName, GateHost: c.GateHost, CAFile: c.CAFile,
		CertFile: c.CertFile, KeyFile: filepath.Join(dir, c.KeyCredential),
		ImageVersion: cfg.Images.Self.Version, VCPUHourPriceMicros: c.VCPUHourPriceMicros,
		GiBHourPriceMicros: c.GiBHourPriceMicros, MinOrderMicros: c.MinOrderMicros,
		MarkupBP: cfg.Pricing.Rule.MarkupBP, MaxLifetime: c.MaxLifetime,
		ReadyTimeout: cfg.ReadyTimeouts["self"], Sizes: sizes,
	}
}

// liveProvider is the adapter on the dev identity, once its first Host reading reached the daemon
func liveProvider(t *testing.T) *Provider {
	t.Helper()
	s := liveSettings(t)
	p, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if _, err := p.read(ctx); err != nil {
		t.Fatalf("the daemon at %s does not answer the dev identity, is a dev_sources entry "+
			"live (bugnet-hostctl allow <this machine's address> --for 4h)? %v", s.Addr, err)
	}
	return p
}

// devDeployed labels each create with the dev deployment, as the dev identity must
type devDeployed struct{ *Provider }

func (d devDeployed) Create(ctx context.Context, req provider.CreateRequest) (provider.Ref, error) {
	req.Labels = maps.Clone(req.Labels)
	if req.Labels == nil {
		req.Labels = map[string]string{}
	}
	req.Labels[labelDeployment] = devDeployment
	return d.Provider.Create(ctx, req)
}

func TestSelfLiveContract(t *testing.T) {
	p := liveProvider(t)
	dev := devDeployed{p}
	t.Run("Run", func(t *testing.T) {
		contract.Run(t, func(*testing.T) provider.Provider { return dev },
			contract.ReadyTimeout(p.s.ReadyTimeout))
	})
	ref := livetest.Sandbox(t, dev)
	dir := guestHome + "/bugnet-streams"
	t.Run("Streams", func(t *testing.T) { contract.Streams(t, p, ref, dir) })
	t.Run("ListLimit", func(t *testing.T) { contract.ListLimit(t, p, ref, dir+"-limit") })
	t.Run("Redirector", func(t *testing.T) {
		// the client built from the dev identity is the one every call to the daemon goes through
		c, err := httpClient(p.s)
		if err != nil {
			t.Fatal(err)
		}
		agent, reached := contract.Redirector(t)
		resp, err := c.Get(agent)
		if err == nil {
			_ = resp.Body.Close()
		}
		if reached.Load() {
			t.Error("the daemon's client followed a redirect to another server")
		}
	})
	t.Run("SHA256", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), liveOp)
		defer cancel()
		data := randomBytes(t, 1<<20+7)
		name := guestHome + "/bugnet-sha256"
		if err := p.WriteFile(ctx, ref, name, data, 0o644); err != nil {
			t.Fatal(err)
		}
		want := sha256.Sum256(data)
		if got := livetest.SHA256(ctx, t, p, ref, name); got != hex.EncodeToString(want[:]) {
			t.Errorf("sha256sum in the guest reads %s, want %x", got, want)
		}
	})
	t.Run("RoundTrips", func(t *testing.T) { livetest.RoundTrips(t, p, ref, dir+"-trips") })
	t.Run("FilesystemTypes", func(t *testing.T) {
		livetest.FilesystemTypes(t, p, ref, guestHome)
	})
}

/* The server over admin SSH */

// host runs commands on the server over admin SSH, as root through sudo -n where they ask
type host struct {
	args []string
}

// liveHost reads BUGNET_HOST_SSH, the admin key's line of host-test.sh when it is unset
func liveHost(t *testing.T) host {
	t.Helper()
	line := os.Getenv(sshEnv)
	if line == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		line = "-i " + home + "/.ssh/bugnet_sandbox -o BatchMode=yes bugnet@62.210.129.131"
	}
	f := strings.Fields(line)
	if len(f) == 0 {
		t.Fatalf("%s holds no destination", sshEnv)
	}
	// the options go in front of the destination, which stays last
	args := append(slices.Clone(f[:len(f)-1]), "-o", "ConnectTimeout=10",
		"-o", "ServerAliveInterval=15", f[len(f)-1])
	return host{args: args}
}

// command is ssh with script as the remote command line
func (h host) command(ctx context.Context, script string) *exec.Cmd {
	return exec.CommandContext(ctx, "ssh", append(slices.Clone(h.args), script)...)
}

// run runs script on the server and returns its stdout, an error naming its stderr on a failure
func (h host) run(ctx context.Context, script string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, sshWait)
	defer cancel()
	cmd := h.command(ctx, script)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("on the server %q: %w, %s", script, err,
			strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// must runs script on the server and fails the test unless it exits 0
func (h host) must(ctx context.Context, t *testing.T, script string) string {
	t.Helper()
	out, err := h.run(ctx, script)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// watch is a command left running on the server, whose stdout Wait returns
type watch struct {
	cmd    *exec.Cmd
	out    *syncBuffer
	cancel context.CancelFunc
	done   chan error
}

// start runs script on the server in the background, until it ends or ctx does
func (h host) start(ctx context.Context, t *testing.T, script string) *watch {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	cmd := h.command(ctx, script)
	w := &watch{cmd: cmd, out: &syncBuffer{}, cancel: cancel, done: make(chan error, 1)}
	cmd.Stdout = w.out
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() { w.done <- cmd.Wait() }()
	t.Cleanup(func() { w.stop() })
	return w
}

// wait waits for the command to end and returns its stdout
func (w *watch) wait() (string, error) {
	err := <-w.done
	w.done <- err
	return w.out.String(), err
}

// stop ends the command and returns what it wrote so far
func (w *watch) stop() string {
	w.cancel()
	_, _ = w.wait()
	return w.out.String()
}

// syncBuffer is a buffer one goroutine writes while another reads
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// hostRecord is the part of a daemon record the rows read (spec 3.2)
type hostRecord struct {
	ID         string            `json:"id"`
	Deployment string            `json:"deployment"`
	Client     string            `json:"client"`
	Labels     map[string]string `json:"labels"`
	Size       string            `json:"size"`
	Slot       int               `json:"slot"`
	Cgroup     string            `json:"cgroup"`
	PID        int               `json:"pid"`
	CreatedAt  time.Time         `json:"created_at"`
	ExpiresAt  time.Time         `json:"expires_at"`
	State      string            `json:"state"`
	EndReason  string            `json:"end_reason"`
	EndedAt    time.Time         `json:"ended_at"`
	Paused     bool              `json:"paused"`
}

var (
	vmIDRE   = regexp.MustCompile(`^vm-[0-9a-f]{20}$`)
	cgroupRE = regexp.MustCompile(`^[A-Za-z0-9_.@/-]+$`)
)

// record reads one VM's record from the daemon's state folder
func (h host) record(ctx context.Context, t *testing.T, id string) hostRecord {
	t.Helper()
	if !vmIDRE.MatchString(id) {
		t.Fatalf("%q is not a VM id", id)
	}
	var r hostRecord
	out := h.must(ctx, t, "sudo -n cat "+recordsDir+"/"+id+".json")
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("the record of %s: %v", id, err)
	}
	return r
}

// records reads every record the daemon keeps, tombstones among them
func (h host) records(ctx context.Context, t *testing.T) []hostRecord {
	t.Helper()
	out := h.must(ctx, t, "sudo -n sh -c 'for f in "+recordsDir+"/*.json; do "+
		"[ -e \"$f\" ] && cat \"$f\" && echo; done'")
	var all []hostRecord
	dec := json.NewDecoder(strings.NewReader(out))
	for {
		var r hostRecord
		err := dec.Decode(&r)
		if errors.Is(err, io.EOF) {
			return all
		}
		if err != nil {
			t.Fatalf("the daemon's records: %v", err)
		}
		all = append(all, r)
	}
}

// cgroupFile is a file of a record's cgroup, refused for a path a shell would read otherwise
func cgroupFile(t *testing.T, r hostRecord, name string) string {
	t.Helper()
	if !cgroupRE.MatchString(r.Cgroup) || strings.Contains(r.Cgroup, "..") {
		t.Fatalf("the record of %s names cgroup %q", r.ID, r.Cgroup)
	}
	return cgroupRoot + "/" + r.Cgroup + "/" + name
}

// memoryCurrent is the bytes a VM's cgroup holds now
func (h host) memoryCurrent(ctx context.Context, t *testing.T, r hostRecord) int64 {
	t.Helper()
	return atoi64(t, h.must(ctx, t, "cat "+cgroupFile(t, r, "memory.current")))
}

// hostConfig is the part of host.toml the rows read
type hostConfig struct {
	Identities []struct {
		Name       string `toml:"name"`
		Deployment string `toml:"deployment"`
		MaxVMs     int    `toml:"max_vms"`
	} `toml:"identities"`
	Admission struct {
		ShareTemplate     bool   `toml:"share_template"`
		StartLinePercent  int    `toml:"start_line_percent"`
		IdleAfter         string `toml:"idle_after"`
		MaxVMs            int    `toml:"max_vms"`
		HostFloorMiB      int64  `toml:"host_floor_mib"`
		ReclaimBelowMiB   int64  `toml:"reclaim_below_mib"`
		TemplateBudgetMiB int64  `toml:"template_budget_mib"`
	} `toml:"admission"`
	Network struct {
		Interface   string `toml:"interface"`
		HostAddr    string `toml:"host_addr"`
		MiningPools string `toml:"mining_pools"`
	} `toml:"network"`
	IO struct {
		ReadBps   int64 `toml:"read_bps"`
		WriteBps  int64 `toml:"write_bps"`
		ReadIOPS  int64 `toml:"read_iops"`
		WriteIOPS int64 `toml:"write_iops"`
	} `toml:"io"`
	Detector struct {
		FloodFor string `toml:"flood_for"`
	} `toml:"detector"`
}

// floodFor is how long a VM floods at a cap before the detector ends it
func (c hostConfig) floodFor(t *testing.T) time.Duration {
	t.Helper()
	d, err := time.ParseDuration(c.Detector.FloodFor)
	if err != nil || d <= 0 {
		t.Fatalf("host.toml detector.flood_for %q: %v", c.Detector.FloodFor, err)
	}
	return d
}

// config reads the host.toml the daemon runs with
func (h host) config(ctx context.Context, t *testing.T) hostConfig {
	t.Helper()
	var c hostConfig
	if err := toml.Unmarshal([]byte(h.must(ctx, t, "sudo -n cat "+hostTOML)), &c); err != nil {
		t.Fatalf("%s: %v", hostTOML, err)
	}
	return c
}

// devCap is the dev-client identity's count cap in host.toml
func (c hostConfig) devCap() int {
	for _, id := range c.Identities {
		if id.Name == "dev-client" {
			return id.MaxVMs
		}
	}
	return 0
}

// idleAfter is how long a VM stays idle before the core pauses it
func (c hostConfig) idleAfter(t *testing.T) time.Duration {
	t.Helper()
	d, err := time.ParseDuration(c.Admission.IdleAfter)
	if err != nil {
		t.Fatalf("host.toml admission.idle_after %q: %v", c.Admission.IdleAfter, err)
	}
	return d
}

// needVMs fails a row whose VMs pass the dev-client cap host.toml holds
func needVMs(ctx context.Context, t *testing.T, h host, n int) hostConfig {
	t.Helper()
	c := h.config(ctx, t)
	if got := c.devCap(); got < n {
		t.Fatalf("this row needs %d dev VMs and host.toml caps dev-client at %d, raise its "+
			"max_vms with a ship-host.sh run while no production VM is live (spec 9)", n, got)
	}
	return c
}

// quiet fails a row that may end or stall production VMs while one is live (spec 9)
func quiet(ctx context.Context, t *testing.T, h host) {
	t.Helper()
	var live []string
	for _, r := range h.records(ctx, t) {
		if r.Deployment == productionDeployment && r.State != "gone" {
			live = append(live, r.ID)
		}
	}
	if len(live) > 0 {
		t.Fatalf("this row runs only while no production VM is live, %d are: %v", len(live),
			live)
	}
}

// myAddress is this machine's address as the server sees it, the one dev_sources must hold
func (h host) myAddress(ctx context.Context, t *testing.T) netip.Addr {
	t.Helper()
	out := strings.TrimSpace(h.must(ctx, t, `printf %s "${SSH_CLIENT%% *}"`))
	a, err := netip.ParseAddr(out)
	if err != nil || !a.Is4() {
		t.Fatalf("the server sees this machine as %q, which is no IPv4 address", out)
	}
	return a
}

// allow adds this machine to dev_sources for 4 hours, again after anything that drops the set
func (h host) allow(ctx context.Context, t *testing.T, me netip.Addr) {
	t.Helper()
	h.must(ctx, t, "sudo -n "+hostctl+" allow "+me.String()+" --for 4h")
}

// bootID is the server's kernel boot id
func (h host) bootID(ctx context.Context) (string, error) {
	out, err := h.run(ctx, "cat /proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(out), err
}

// reboot reboots the server 2 s from now and returns that time on the server's clock
func (h host) reboot(ctx context.Context, t *testing.T) time.Time {
	t.Helper()
	const after = 2 * time.Second
	now := epoch(t, h.must(ctx, t, "date +%s.%N"))
	// a timer reboots, so the call returns before the host goes down
	h.must(ctx, t, "sudo -n systemd-run --on-active=2 /usr/bin/systemctl reboot")
	return now.Add(after)
}

// back waits for the server to answer SSH on a boot other than was, then for its core
func (h host) back(ctx context.Context, t *testing.T, was string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		id, err := h.bootID(ctx)
		if err == nil && id != "" && id != was {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the server is not back on a new boot after %v, last %q %v", within, id,
				err)
		}
		pause(ctx, t, 5*time.Second)
	}
	h.coreUp(ctx, t, time.Until(deadline))
}

// coreUp waits for the core's control socket to answer status, problem lines or not
func (h host) coreUp(ctx context.Context, t *testing.T, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(max(within, time.Minute))
	for {
		out, _ := h.run(ctx, "sudo -n "+hostctl+" status 2>&1")
		// status reads ok first with no problem line, else its lines from version on
		if strings.HasPrefix(out, "ok") || strings.HasPrefix(out, "version ") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the core does not answer status, last %q", out)
		}
		pause(ctx, t, 3*time.Second)
	}
}

// unit is a systemd unit's main PID and restart count
type unit struct {
	pid, restarts string
}

// units reads the main PID and restart count of the core, the relay and the log drain
func (h host) units(ctx context.Context, t *testing.T) map[string]unit {
	t.Helper()
	out := h.must(ctx, t, "for u in bugnet-host bugnet-host-relay bugnet-host-logs; do "+
		"echo \"$u $(systemctl show -p MainPID --value $u) "+
		"$(systemctl show -p NRestarts --value $u)\"; done")
	got := map[string]unit{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		f := strings.Fields(l)
		if len(f) == 3 {
			got[f[0]] = unit{pid: f[1], restarts: f[2]}
		}
	}
	return got
}

// slotAddrs are a slot's two ends, H(N) the host's and G(N) the guest side's (spec 3.7)
func slotAddrs(n int) (h, g netip.Addr) {
	base := netip.MustParseAddr("10.12.0.0").As4()
	v := binary.BigEndian.Uint32(base[:]) + uint32(2*n)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	h = netip.AddrFrom4(b)
	return h, h.Next()
}

/* Sandboxes for the rows */

// rig is one row's adapter, server and run label, whose cleanup destroys all the row made
type rig struct {
	p   *Provider
	h   host
	run string
	n   int
	mu  sync.Mutex
	// me is this machine's address, which dev_sources holds while the rows run
	me netip.Addr
}

// newRig builds a row's adapter and server and destroys every VM of its run at the end
func newRig(t *testing.T) *rig {
	t.Helper()
	p := liveProvider(t)
	r := &rig{p: p, h: liveHost(t), run: hex.EncodeToString(randomBytes(t, 6))}
	ctx, cancel := context.WithTimeout(t.Context(), liveOp)
	defer cancel()
	r.me = r.h.myAddress(ctx, t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupWait)
		defer cancel()
		owned, err := p.ListOwned(ctx, r.labels())
		if err != nil {
			t.Errorf("list the VMs the row left: %v", err)
		}
		for _, s := range owned {
			// a destroy behind a heavy writer's disk backlog is retried, as the router does
			start := time.Now()
			for {
				cctx, ccancel := context.WithTimeout(ctx, liveOp)
				err := p.Destroy(cctx, s.Ref)
				ccancel()
				if err == nil {
					break
				}
				if ctx.Err() != nil {
					t.Errorf("destroy %s: %v", s.Ref.ID, err)
					break
				}
				time.Sleep(5 * time.Second)
			}
			if d := time.Since(start); d > slowDestroy {
				t.Logf("the destroy of %s took %v", s.Ref.ID, d.Round(time.Second))
			}
		}
	})
	return r
}

// labels are the run's labels, the deployment's among them
func (r *rig) labels() map[string]string {
	return map[string]string{liveLabel: r.run, labelDeployment: devDeployment}
}

// key is a fresh idempotency key of the run
func (r *rig) key() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n++
	return r.run + "-" + strconv.Itoa(r.n)
}

// size is the settings' size by name
func (r *rig) size(t *testing.T, name string) provider.Size {
	t.Helper()
	s, ok := r.p.sizeNamed(name)
	if !ok {
		t.Fatalf("config/dev.toml sells no size %s", name)
	}
	return s
}

// create sends one create of size under the run's labels
func (r *rig) create(ctx context.Context, size string, life time.Duration) (provider.Ref, error) {
	s, ok := r.p.sizeNamed(size)
	if !ok {
		return provider.Ref{}, fmt.Errorf("config/dev.toml sells no size %s", size)
	}
	return r.p.Create(ctx, provider.CreateRequest{
		IdempotencyKey: r.key(), Size: s, Labels: r.labels(), Lifetime: life,
	})
}

// vm creates a ready VM of size that lives liveLife
func (r *rig) vm(t *testing.T, size string) provider.Ref {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), liveOp)
	defer cancel()
	ref, err := r.create(ctx, size, liveLife)
	if err != nil {
		t.Fatalf("create %s: %v", size, err)
	}
	if err := r.p.WaitReady(ctx, ref); err != nil {
		t.Fatalf("wait for %s: %v", ref.ID, err)
	}
	return ref
}

// smallest is the cheapest size, the one the contract places too
func (r *rig) smallest(t *testing.T) string {
	t.Helper()
	s, ok := r.p.SizeFor(provider.Resources{})
	if !ok {
		t.Fatal("no size")
	}
	return s.Name
}

// exec runs argv in the VM and returns its stdout and exit code
func (r *rig) exec(ctx context.Context, ref provider.Ref, argv ...string) (string, int, error) {
	stream, err := r.p.Exec(ctx, ref, provider.ExecSpec{Argv: argv})
	if err != nil {
		return "", -1, err
	}
	defer func() { _ = stream.Close() }()
	var out bytes.Buffer
	_, rerr := io.Copy(&out, stream)
	code, werr := stream.Wait()
	if werr != nil {
		return out.String(), code, werr
	}
	if rerr != nil {
		return out.String(), code, rerr
	}
	return out.String(), code, nil
}

// sh runs script with sh in the VM and fails the test unless it exits 0
func (r *rig) sh(ctx context.Context, t *testing.T, ref provider.Ref, script string,
	args ...string,
) string {
	t.Helper()
	out, code, err := r.exec(ctx, ref, append([]string{"sh", "-c", script, "sh"}, args...)...)
	if err != nil || code != 0 {
		t.Fatalf("%s in %s gave exit %d, %v, output %q", script, ref.ID, code, err, out)
	}
	return out
}

// py runs a Python program in the VM and fails the test unless it exits 0
func (r *rig) py(ctx context.Context, t *testing.T, ref provider.Ref, program string,
	args ...string,
) string {
	t.Helper()
	out, code, err := r.exec(ctx, ref, append([]string{"python3", "-c", program}, args...)...)
	if err != nil || code != 0 {
		t.Fatalf("python3 in %s gave exit %d, %v, output %q", ref.ID, code, err, out)
	}
	return out
}

// bg starts argv in the VM in a session of its own, so the exec returns at once
func (r *rig) bg(ctx context.Context, t *testing.T, ref provider.Ref, argv ...string) {
	t.Helper()
	full := append([]string{"sh", "-c", `setsid -f "$@" >/dev/null 2>&1 </dev/null`, "sh"},
		argv...)
	if out, code, err := r.exec(ctx, ref, full...); err != nil || code != 0 {
		t.Fatalf("start %v in %s gave exit %d, %v, output %q", argv, ref.ID, code, err, out)
	}
}

// inspect reads a VM through the adapter
func (r *rig) inspect(ctx context.Context, t *testing.T, ref provider.Ref) provider.Status {
	t.Helper()
	st, err := r.p.Inspect(ctx, ref)
	if err != nil {
		t.Fatalf("inspect %s: %v", ref.ID, err)
	}
	return st
}

// ended waits up to within for the VM to read gone and returns its status
func (r *rig) ended(ctx context.Context, t *testing.T, ref provider.Ref,
	within time.Duration,
) provider.Status {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		st, err := r.p.Inspect(ctx, ref)
		if err == nil && st.State == provider.StateGone {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not end within %v, it reads %+v %v", ref.ID, within, st, err)
		}
		pause(ctx, t, time.Second)
	}
}

// endsWith waits for the VM to end and fails the row unless it ended with reason
func (r *rig) endsWith(ctx context.Context, t *testing.T, ref provider.Ref, reason string,
	within time.Duration,
) provider.Status {
	t.Helper()
	st := r.ended(ctx, t, ref, within)
	if st.KillReason != reason {
		t.Fatalf("%s ended %q, want %q", ref.ID, st.KillReason, reason)
	}
	return st
}

// state waits up to within for the VM to read want
func (r *rig) state(ctx context.Context, t *testing.T, ref provider.Ref, want provider.State,
	within time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		st, err := r.p.Inspect(ctx, ref)
		if err == nil && st.State == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not read %s within %v, it reads %+v %v", ref.ID, want, within, st,
				err)
		}
		pause(ctx, t, 2*time.Second)
	}
}

// fresh takes a Host reading now, which Admits then reads
func (r *rig) fresh(ctx context.Context, t *testing.T) *hostv1.HostResponse {
	t.Helper()
	h, err := r.p.read(ctx)
	if err != nil {
		t.Fatalf("read the daemon: %v", err)
	}
	return h
}

// answers waits for the daemon to answer the dev identity again, as after a restart or a reboot
func (r *rig) answers(ctx context.Context, t *testing.T, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		if _, err := r.p.read(ctx); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the daemon does not answer within %v", within)
		}
		pause(ctx, t, 3*time.Second)
	}
}

// admitsAny reports whether a fresh reading admits a start of some size
func (r *rig) admitsAny(ctx context.Context, t *testing.T, life time.Duration) bool {
	t.Helper()
	r.fresh(ctx, t)
	for _, s := range r.p.Sizes() {
		if r.p.Admits(s, life) {
			return true
		}
	}
	return false
}

// record is the server's record of a VM the rig made
func (r *rig) record(ctx context.Context, t *testing.T, ref provider.Ref) hostRecord {
	t.Helper()
	return r.h.record(ctx, t, ref.ID)
}

/* Clocks and numbers */

// hostOffset is how far the daemon's clock stands from this machine's, and how far off that is
func (r *rig) hostOffset(ctx context.Context, t *testing.T) (time.Duration, time.Duration) {
	t.Helper()
	sent := time.Now()
	h := r.fresh(ctx, t)
	got := time.Now()
	mid := sent.Add(got.Sub(sent) / 2)
	return h.GetNow().AsTime().Sub(mid), got.Sub(mid)
}

// guestOffset is how far the guest's clock stands from this machine's, and how far off that is
func (r *rig) guestOffset(ctx context.Context, t *testing.T, ref provider.Ref,
) (time.Duration, time.Duration) {
	t.Helper()
	sent := time.Now()
	out := r.sh(ctx, t, ref, "date +%s.%N")
	got := time.Now()
	mid := sent.Add(got.Sub(sent) / 2)
	return epoch(t, strings.TrimSpace(out)).Sub(mid), got.Sub(mid)
}

// clockInStep fails the row unless the guest's clock is within most of the host's
func (r *rig) clockInStep(ctx context.Context, t *testing.T, ref provider.Ref,
	most time.Duration,
) {
	t.Helper()
	hOff, hSlack := r.hostOffset(ctx, t)
	gOff, gSlack := r.guestOffset(ctx, t, ref)
	skew := (gOff - hOff).Abs()
	t.Logf("%s clock stands %v from the host's, reading slack %v", ref.ID, skew,
		hSlack+gSlack)
	if skew > most+hSlack+gSlack {
		t.Errorf("%s clock stands %v from the host's, more than %v", ref.ID, skew, most)
	}
}

// epoch reads seconds since 1970 with an optional fraction
func epoch(t *testing.T, s string) time.Time {
	t.Helper()
	whole, frac, _ := strings.Cut(strings.TrimSpace(s), ".")
	sec, err := strconv.ParseInt(whole, 10, 64)
	if err != nil {
		t.Fatalf("%q is no time in seconds: %v", s, err)
	}
	var nsec int64
	if frac != "" {
		frac = (frac + "000000000")[:9]
		if nsec, err = strconv.ParseInt(frac, 10, 64); err != nil {
			t.Fatalf("%q is no time in seconds: %v", s, err)
		}
	}
	return time.Unix(sec, nsec)
}

func atoi64(t *testing.T, s string) int64 {
	t.Helper()
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		t.Fatalf("%q is no number: %v", s, err)
	}
	return v
}

// percentile is the p-th percentile of ds by the nearest rank
func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	i := int(float64(len(s))*p/100+0.999999) - 1
	return s[min(max(i, 0), len(s)-1)]
}

// pause waits d unless ctx ends first, which fails the row
func pause(ctx context.Context, t *testing.T, d time.Duration) {
	t.Helper()
	tm := time.NewTimer(d)
	defer tm.Stop()
	select {
	case <-ctx.Done():
		t.Fatalf("the row ran out of time: %v", ctx.Err())
	case <-tm.C:
	}
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// code is a provider error's code, empty for another error or none
func code(err error) provider.Code {
	if e, ok := provider.AsError(err); ok {
		return e.Code
	}
	return ""
}

// timed runs f and returns how long it took
func timed(f func() error) (time.Duration, error) {
	start := time.Now()
	err := f()
	return time.Since(start), err
}

// noRedirectClient is an HTTP/1.1 client that follows no redirect and keeps no connection
func noRedirectClient() *http.Client {
	return &http.Client{
		Timeout:       time.Minute,
		CheckRedirect: provider.NoRedirect,
		Transport: &http.Transport{
			DisableKeepAlives: true, ForceAttemptHTTP2: false,
			TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		},
	}
}
