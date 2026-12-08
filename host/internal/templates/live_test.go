//go:build linux

package templates_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
	"github.com/bugnet-sh/bugnet-router/host/internal/testvm"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// liveVersion is the image version of the live tests' base, a well-formed one no image takes
const liveVersion = "0000.00.1"

// reach exits 0 when the guest reaches a public address or the resolver, as a slot allows
const reach = "echo | timeout 5 nc 1.1.1.1 80 >/dev/null 2>&1 || " +
	"timeout 5 nslookup bugnet.sh 51.159.69.156 >/dev/null 2>&1"

func TestMain(m *testing.M) {
	testvm.Dispatch()
	code := m.Run()
	liveMu.Lock()
	if theLive != nil {
		if err := theLive.close(); err != nil {
			fmt.Fprintln(os.Stderr, "live close:", err)
			code = max(code, 1)
		}
	}
	liveMu.Unlock()
	if err := testvm.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "testvm close:", err)
		code = max(code, 1)
	}
	os.Exit(code)
}

// live is a core over testvm's pool and helpers, with a pulled base of the Alpine stand-in
type live struct {
	cfg    hostcfg.Config
	core   *core.Core
	deps   templates.Deps
	work   string
	bin    string
	runner string
	built  map[string]templates.Built
}

var (
	liveMu  sync.Mutex
	theLive *live
)

func sha(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// healthy is the facts of a host with nothing to say, the server's own come from the wiring
type healthy struct{}

func (healthy) RebootRequired() (bool, error)    { return false, nil }
func (healthy) ClockSynced() (bool, error)       { return true, nil }
func (healthy) SMARTWarnings() ([]string, error) { return nil, nil }
func (healthy) CertExpiries() (map[string]time.Time, error) {
	return nil, nil
}
func (healthy) FCRelease() (window.Release, error) {
	return window.Release{Latest: "v1.18.0", SeenAt: time.Now()}, nil
}
func (healthy) FCShipped() (string, error)  { return "v1.18.0", nil }
func (healthy) SecurityFC() (string, error) { return "", nil }
func (healthy) HostTable() error            { return nil }
func (healthy) DiskIOError() (string, bool) { return "", false }
func (healthy) BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b)), err
}

type hostReader struct{}

func (hostReader) Read() (admit.Reading, error) { return admit.ReadHost() }

// theRig makes the live rig once per binary, pulling the stand-in's base as image pull would
func theRig(t *testing.T) *live {
	t.Helper()
	bin := testvm.Live(t)
	liveMu.Lock()
	defer liveMu.Unlock()
	if theLive != nil {
		return theLive
	}
	l, err := newLive(t, bin)
	if err != nil {
		t.Fatalf("live rig: %v", err)
	}
	theLive = l
	return l
}

func newLive(t *testing.T, bin string) (*live, error) {
	if err := os.MkdirAll("/var/tmp/bugnet-host-test", 0o755); err != nil {
		return nil, err
	}
	work, err := os.MkdirTemp("/var/tmp/bugnet-host-test", "tpl-")
	if err != nil {
		return nil, err
	}
	l := &live{work: work, bin: bin, built: map[string]templates.Built{}}
	for _, d := range []string{"templates", "images", "state"} {
		if err := os.Mkdir(filepath.Join(work, d), 0o711); err != nil {
			return l, err
		}
	}
	if err := os.Chmod(work, 0o711); err != nil {
		return l, err
	}
	// the image ships /etc/hostname and the hosts line, which the clone check reads (R32)
	etc := map[string]string{"hostname": "bugnet\n", "hosts": "127.0.0.1 localhost\n" +
		"127.0.1.1 bugnet\n"}
	var extra []string
	for name, body := range etc {
		p := filepath.Join(work, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			return l, err
		}
		extra = append(extra, "rm /etc/"+name, "write "+p+" /etc/"+name,
			"sif /etc/"+name+" mode 0100644")
	}
	l.runner = filepath.Join(bin, "bugnet-run")
	base, err := testvm.LabBase(work, l.runner, extra...)
	if err != nil {
		return l, err
	}
	blob := sha256.Sum256([]byte("live " + work))
	rec := images.Record{Version: liveVersion, BlobSHA256: hex.EncodeToString(blob[:]),
		BaseSHA256: sha(t, base), KernelSHA256: sha(t, filepath.Join(bin, "vmlinux"))}
	rec.Digest = "sha256:" + rec.BlobSHA256
	imagesDir := filepath.Join(work, "images")
	stage, err := images.Stage(imagesDir, 0, 0)
	if err != nil {
		return l, err
	}
	staged := filepath.Join(stage, images.BaseFile)
	if err := os.Rename(base, staged); err != nil {
		return l, err
	}
	if _, err := images.Install(staged, imagesDir, rec, 0); err != nil {
		return l, err
	}
	l.cfg = testvm.Config(t)
	l.cfg.Firecracker.TemplatesDir = filepath.Join(work, "templates")
	store, err := records.Open(filepath.Join(work, "state"))
	if err != nil {
		return l, err
	}
	policy, err := netslot.NewPolicy(l.cfg.Network)
	if err != nil {
		return l, err
	}
	exe, err := os.Executable()
	if err != nil {
		return l, err
	}
	pool := testvm.Pool(t)
	fc := window.CleanVersion(testvm.FCVersion(t))
	tpls := templates.NewStore(l.cfg.Firecracker.TemplatesDir, fc, pool.PreRead)
	l.core = core.NewCore(core.CoreDeps{
		Cfg: l.cfg, Records: store, Gate: admit.NewGate(l.cfg.Admission), Disks: pool.Pool,
		Memory: core.SystemMemory{}, Cgroups: core.SystemCgroups{}, Templates: tpls,
		Host: hostReader{}, Jails: core.SystemJails{}, Waiters: core.SystemWaiters{Exe: exe},
		VMMs: core.SystemVMMs{}, Slots: core.SystemSlots{},
		Agents:   core.NewAgents(l.cfg, testvm.Exe(t), testvm.HelpersCgroup(t)),
		Detector: abuse.New(l.cfg.Detector), Facts: healthy{}, Policy: policy,
		Heartbeat: records.NewHeartbeat(filepath.Join(work, "state", "heartbeat")),
		LogsDir:   filepath.Join(work, "state", "logs"), HelpersCgroup: testvm.HelpersCgroup(t),
		Version: "live", FCVersion: testvm.FCVersion(t),
	})
	// a core on fresh state has nothing to recover, its first sweep reads use and templates
	l.core.EndRecovery()
	l.core.Sweep()
	l.deps = templates.Deps{Cfg: l.cfg, Store: tpls, Images: imagesDir,
		Kernel: filepath.Join(bin, "vmlinux"), Disks: pool, Builders: l.core,
		FCVersion: fc}
	return l, nil
}

// close retires the live version, its templates' volumes and its base, then the folders
func (l *live) close() error {
	var err error
	if l.core != nil {
		err = templates.Retire(l.deps, liveVersion)
		l.core.Close()
	}
	if rerr := os.RemoveAll(l.work); err == nil {
		err = rerr
	}
	return err
}

// build builds the size once per binary, the guest's grow step a no-network probe (no resize2fs)
func (l *live) build(t *testing.T, size string) templates.Built {
	t.Helper()
	liveMu.Lock()
	defer liveMu.Unlock()
	if b, ok := l.built[size]; ok {
		return b
	}
	old, oldItable := *templates.GrowArgv, *templates.ItableArgv
	defer func() { *templates.GrowArgv, *templates.ItableArgv = old, oldItable }()
	// the stand-in grows nothing, so it has no inode tables to leave unzeroed
	*templates.ItableArgv = []string{"true"}
	// the step exits 0 only while the builder reaches neither the internet nor the resolver
	*templates.GrowArgv = []string{"sh", "-c", "! { " + reach + "; }"}
	start := time.Now()
	b, err := templates.Build(context.Background(), l.deps, liveVersion, size)
	if err != nil {
		t.Fatalf("build %s: %v", size, err)
	}
	t.Logf("built %s %s in %v: %d of %d bytes non-zero", liveVersion, size,
		time.Since(start).Round(time.Millisecond), b.NonZeroBytes, b.MemBytes)
	l.built[size] = b
	return b
}

func canary(t *testing.T, cfg hostcfg.Config) hostcfg.Size {
	t.Helper()
	s, ok := cfg.SizeNamed("canary")
	if !ok {
		t.Fatal("host.toml has no canary")
	}
	return s
}

// TestBuildTemplateNoNetwork builds a template whose builder reaches nothing, its record whole
func TestBuildTemplateNoNetwork(t *testing.T) {
	l := theRig(t)
	ctx := context.Background()
	size := canary(t, l.cfg)
	// the builder slot's out chain drops everything but the gate's replies to the host end
	b, err := l.core.NewBuilder(ctx, size)
	if err != nil {
		t.Fatal(err)
	}
	ns := netslot.New(b.UID()-l.cfg.Firecracker.JailUIDBase, l.cfg.Admission.MaxVMs)
	out, err := exec.Command("/usr/sbin/ip", "netns", "exec", ns.NS, "/usr/sbin/nft", "list",
		"chain", "inet", netslot.SlotTable, "vm_out").CombinedOutput()
	if cerr := b.Close(); cerr != nil {
		t.Error(cerr)
	}
	if err != nil {
		t.Fatalf("nft list vm_out in %s: %v: %s", ns.NS, err, out)
	}
	var accepts []string
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.Contains(line, "accept") {
			accepts = append(accepts, strings.TrimSpace(line))
		}
	}
	want := fmt.Sprintf("tcp sport %d ct state established accept", netslot.GatePort)
	if len(accepts) != 1 || !strings.Contains(accepts[0], want) ||
		!strings.Contains(string(out), "drop") {
		t.Errorf("the builder's vm_out keeps\n%s", out)
	}
	// the build's guest step runs the no-network probe inside the real builder
	built := l.build(t, "canary")
	dir := filepath.Join(l.cfg.Firecracker.TemplatesDir, liveVersion, "canary")
	fi, err := os.Stat(filepath.Join(dir, memory.MemFile))
	if err != nil {
		t.Fatal(err)
	}
	st := fi.Sys().(*syscall.Stat_t)
	want2 := templates.Built{Version: liveVersion, Size: "canary", VCPU: size.VCPU,
		MemoryMiB: size.MemoryMiB, DiskGiB: size.DiskGiB,
		KernelSHA256: sha(t, filepath.Join(l.bin, "vmlinux")), FCVersion: l.deps.FCVersion,
		RunnerSHA256: sha(t, l.runner), MemBytes: int64(size.MemoryMiB) << 20,
		NonZeroBytes: built.NonZeroBytes, Created: built.Created}
	if built != want2 {
		t.Errorf("built\n%+v\nwant\n%+v", built, want2)
	}
	if built.NonZeroBytes <= 0 || built.NonZeroBytes >= built.MemBytes ||
		st.Blocks*512 != built.NonZeroBytes || time.Since(built.Created) > 10*time.Minute {
		t.Errorf("the template holds %d bytes on disk, %d recorded of %d, made %v",
			st.Blocks*512, built.NonZeroBytes, built.MemBytes, built.Created)
	}
	raw, err := os.ReadFile(filepath.Join(dir, templates.RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"version", "size", "vcpu", "memory_mib", "disk_gib",
		"kernel_sha256", "fc_version", "runner_sha256", "mem_bytes", "non_zero_bytes",
		"created", "thin_id"} {
		if v, ok := fields[k]; !ok || v == "" || v == float64(0) {
			t.Errorf("the record's %s is %v", k, v)
		}
	}
	// nothing of the build stays beside the template
	left, _ := filepath.Glob(filepath.Join(l.cfg.Firecracker.TemplatesDir, ".*"))
	if len(left) != 0 {
		t.Errorf("the build left %v", left)
	}
	// a clone's slot reaches out as the policy allows, so the probe would have seen a network
	clones, err := l.core.Clones()
	if err != nil {
		t.Fatal(err)
	}
	id, err := clones.Clone(ctx, liveVersion, "canary")
	if err != nil {
		t.Fatal(err)
	}
	_, xerr := clones.Exec(ctx, id, []string{"sh", "-c", reach})
	if err := clones.End(ctx, id); err != nil {
		t.Error(err)
	}
	if xerr != nil {
		t.Errorf("a clone with the slot's own policy reached nothing, so the probe proves "+
			"nothing: %v", xerr)
	}
}

// TestTwoClonesDiffer runs the image check's logic on two clones of the built template
func TestTwoClonesDiffer(t *testing.T) {
	l := theRig(t)
	l.build(t, "canary")
	clones, err := l.core.Clones()
	if err != nil {
		t.Fatal(err)
	}
	problems, err := templates.Check(context.Background(), clones, liveVersion, "canary")
	if err != nil {
		t.Fatal(err)
	}
	// the Alpine stand-in has no ssh-keygen, the image check of 2026.12.1 compares host keys
	if i := slices.Index(problems, templates.NoHostKey); i >= 0 {
		t.Logf("%s (the Alpine stand-in)", problems[i])
		problems = slices.Delete(problems, i, i+1)
	}
	if len(problems) != 0 {
		t.Errorf("two clones of one template: %v", problems)
	}
}

// TestSparsePreReadChargesItsData charges a cache group a file's data bytes, not its size (R5)
func TestSparsePreReadChargesItsData(t *testing.T) {
	testvm.Live(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/var/tmp/bugnet-host-test", "sparse-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	const size, data = 256 << 20, 8 << 20
	p := filepath.Join(dir, memory.MemFile)
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte{0xb7}, data)
	if _, err := f.WriteAt(chunk, 100<<20); err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	b := make([]byte, 4)
	_, _ = io.ReadFull(rand.Reader, b)
	scope := cgroup.CacheScope(hostcfg.Admission{TemplateBudgetMiB: 64, OriginCacheMiB: 64})
	scope.Unit = "bugnet-host-cache-tsp" + hex.EncodeToString(b) + ".scope"
	g, err := scope.Hold()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = scope.Remove() })
	preRead := disk.CachePreRead(g, exe)
	// the writer's pages stay its own, so a pre-read without the drop charges the group nothing
	if err := preRead(p); err != nil {
		t.Fatal(err)
	}
	before := fileBytes(t, g)
	if before > 2<<20 {
		t.Logf("the group holds %d file bytes before the drop", before)
	}
	if err := images.DropCache(p); err != nil {
		t.Fatal(err)
	}
	if err := preRead(p); err != nil {
		t.Fatal(err)
	}
	after := fileBytes(t, g)
	t.Logf("the cache group holds %d file bytes for %d of data in a file of %d (%d before the "+
		"drop)", after, data, size, before)
	if after-before < data*7/8 || after > 2*data {
		t.Errorf("the pre-read charged %d bytes, want about the %d of data, not the %d size",
			after-before, data, size)
	}
}

// fileBytes reads the file line of a group's memory.stat
func fileBytes(t *testing.T, g *cgroup.Group) int64 {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(g.Path, "memory.stat"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "file "); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("memory.stat has no file line")
	return 0
}

// scopeUse is the most a VM scope used while a test watched it
type scopeUse struct {
	max, anon, current, oomKills int64
}

// readKeyed reads one key of a cgroup file of key and value lines, -1 when it does not read
func readKeyed(path, key string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return -1
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, key+" "); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err == nil {
				return n
			}
		}
	}
	return -1
}

// TestBuilderOfTheLargestSizeFitsItsCap builds the largest size in a builder capped at its charge
func TestBuilderOfTheLargestSizeFitsItsCap(t *testing.T) {
	l := theRig(t)
	largest := l.cfg.Sizes[0]
	for _, s := range l.cfg.Sizes {
		if s.MemoryMiB > largest.MemoryMiB {
			largest = s
		}
	}
	pattern := cgroup.VMScope("*", cgroup.Limits{}).Group().Path
	seen := map[string]*scopeUse{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			scopes, _ := filepath.Glob(pattern)
			for _, sc := range scopes {
				u := seen[sc]
				if u == nil {
					u = &scopeUse{}
					seen[sc] = u
				}
				if b, err := os.ReadFile(filepath.Join(sc, "memory.max")); err == nil {
					if n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10,
						64); err == nil {
						u.max = n
					}
				}
				if b, err := os.ReadFile(filepath.Join(sc, "memory.current")); err == nil {
					if n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10,
						64); err == nil {
						u.current = max(u.current, n)
					}
				}
				u.anon = max(u.anon, readKeyed(filepath.Join(sc, "memory.stat"), "anon"))
				u.oomKills = max(u.oomKills, readKeyed(filepath.Join(sc, "memory.events"),
					"oom_kill"))
			}
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	built := l.build(t, largest.Name)
	close(stop)
	<-done
	guest := int64(largest.MemoryMiB) << 20
	var builder *scopeUse
	for sc, u := range seen {
		t.Logf("%s: memory.max %d MiB, at most %d MiB anon and %d MiB in all, %d OOM kills",
			filepath.Base(sc), u.max>>20, u.anon>>20, u.current>>20, u.oomKills)
		if u.max > 0 && u.max < guest {
			builder = u
		}
	}
	if builder == nil {
		t.Fatalf("no builder scope capped under its %d MiB guest was seen", largest.MemoryMiB)
	}
	if builder.oomKills != 0 || builder.anon <= 0 || builder.anon >= builder.max {
		t.Errorf("the %s builder used %d of %d bytes anon with %d OOM kills", largest.Name,
			builder.anon, builder.max, builder.oomKills)
	}
	t.Logf("built %s %s in a builder capped at %d MiB: the guest of %d MiB touched %d MiB, "+
		"%d of %d bytes non-zero", liveVersion, largest.Name, builder.max>>20, largest.MemoryMiB,
		builder.anon>>20, built.NonZeroBytes, built.MemBytes)
}
