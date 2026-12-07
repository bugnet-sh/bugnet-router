package templates

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/vmm"
)

// globalBootArgs is the Global Constraints' line as R6 and R28 amend it, the guest address fixed
const globalBootArgs = "reboot=k panic=1 pci=off quiet loglevel=1 8250.nr_uarts=0 " +
	"clocksource=kvm-clock ipv6.disable=1 init=/sbin/bugnet-init " +
	"ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off"

// fakeFiles stands in for the jail binds and the hole punching, a dig answering the file's size
type fakeFiles struct {
	mu    sync.Mutex
	binds []string
}

func (f *fakeFiles) Bind(_ *os.File, rel, src string, rw bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.binds = append(f.binds, fmt.Sprintf("bind %s %s rw=%t", rel, filepath.Base(src), rw))
	return nil
}

func (f *fakeFiles) Unbind(_ *os.File, rel string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.binds = append(f.binds, "unbind "+rel)
	return nil
}

func (f *fakeFiles) Dig(path string) (int64, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return fi.Size() / 2, nil
}

func (f *fakeFiles) Chown(string, int) error { return nil }

// fakeBooter records the boot and writes the snapshot files where the jail binds them
type fakeBooter struct {
	steps []string
	spec  vmm.BootSpec
	stage string
}

func (b *fakeBooter) Boot(_ context.Context, s vmm.BootSpec) error {
	b.steps, b.spec = append(b.steps, "boot"), s
	return nil
}

func (b *fakeBooter) Pause(context.Context) error {
	b.steps = append(b.steps, "pause")
	return nil
}

func (b *fakeBooter) Snapshot(_ context.Context, state, mem string) error {
	b.steps = append(b.steps, "snapshot "+state+" "+mem)
	// the stage is the one .build- folder, where the bound files live
	stages, _ := filepath.Glob(filepath.Join(b.stage, ".build-*"))
	if len(stages) != 1 {
		return fmt.Errorf("stages %v", stages)
	}
	for name, n := range map[string]int{memory.StateFile: 100, memory.MemFile: 8192} {
		if err := os.WriteFile(filepath.Join(stages[0], name), make([]byte, n), 0o600); err != nil {
			return err
		}
	}
	return nil
}

// guest answers the build's agent calls as a healthy guest of the image would
type guest struct {
	mu    sync.Mutex
	calls []string
	tmp   string
}

func (g *guest) agent(_ context.Context, req agentwire.Request,
	out func(envelope.Envelope) error) (envelope.End, error) {
	g.mu.Lock()
	g.calls = append(g.calls, strings.Join(append([]string{string(req.Call)}, req.Argv...), " "))
	tmp := g.tmp
	g.mu.Unlock()
	ok := envelope.End{Code: envelope.CodeOK, HasExit: true}
	if req.Call != agentwire.CallExec {
		return envelope.End{Code: envelope.CodeOK}, nil
	}
	say := func(s string) (envelope.End, error) {
		return ok, out(envelope.Envelope{Kind: envelope.KindOut, Body: []byte(s)})
	}
	switch {
	case slices.Equal(req.Argv, []string{"sha256sum", runnerPath}):
		return say(strings.Repeat("ab", 32) + "  " + runnerPath + "\n")
	case len(req.Argv) == 3 && req.Argv[2] == tmpCheck:
		return say(tmp)
	}
	return ok, nil
}

func (g *guest) seen() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func size2x2() hostcfg.Size {
	return hostcfg.Size{Name: "2x2", VCPU: 2, MemoryMiB: 2048, DiskGiB: 10}
}

func TestBootArgs(t *testing.T) {
	dir := t.TempDir()
	vm := &fakeBooter{stage: dir}
	g := &guest{tmp: "1777\n"}
	locked := 0
	b := Boot{ID: "2026.12.1/2x2", Size: size2x2(), VMM: vm, Agent: g.agent, Jail: os.Stdin,
		UID: 200511, Kernel: "/opt/bugnet/host/current/vmlinux", Dir: filepath.Join(dir, "t"),
		Stage: dir, Locked: func(boot func() error) error { locked++; return boot() }}
	if _, err := bootAndSnapshot(context.Background(), b, &fakeFiles{}); err != nil {
		t.Fatal(err)
	}
	if locked != 1 || vm.steps[0] != "boot" {
		t.Errorf("the boot ran %d times under the KVM lock, steps %v", locked, vm.steps)
	}
	reqs, err := vmm.BootRequests(vm.spec)
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string]map[string]any{}
	for _, r := range reqs {
		byPath[r.Path] = r.Body
	}
	src := byPath["/boot-source"]
	if src["boot_args"] != globalBootArgs {
		t.Errorf("the builder boots with\n%v\nnot the Global Constraints'\n%s", src["boot_args"],
			globalBootArgs)
	}
	if !strings.Contains(globalBootArgs, "init=/sbin/bugnet-init") ||
		strings.Contains(globalBootArgs, "init_on_free") {
		t.Error("the constraint line itself is wrong")
	}
	if src["kernel_image_path"] != KernelPath {
		t.Errorf("kernel %v", src["kernel_image_path"])
	}
	drive := byPath["/drives/rootfs"]
	if drive["is_read_only"] != false || drive["is_root_device"] != true ||
		drive["path_on_host"] != RootPath {
		t.Errorf("the root drive is %v, want read-write at %s", drive, RootPath)
	}
	if mc := byPath["/machine-config"]; mc["vcpu_count"] != 2 || mc["mem_size_mib"] != 2048 {
		t.Errorf("machine %v", mc)
	}
	if _, ok := byPath["/entropy"]; !ok {
		t.Error("the builder boots with no entropy device (R11)")
	}
	if bl := byPath["/balloon"]; bl["amount_mib"] != 0 || bl["deflate_on_oom"] != true ||
		bl["free_page_reporting"] != true {
		t.Errorf("balloon %v, want R6's at 0 MiB with deflate_on_oom and free page reporting", bl)
	}
}

// TestRoutineStepsAreBounded ends a build whose guest hangs in a step, its builder freed
func TestRoutineStepsAreBounded(t *testing.T) {
	old := guestWait
	t.Cleanup(func() { guestWait = old })
	guestWait = 50 * time.Millisecond
	for _, hung := range []string{"head", "sync", "sh"} {
		t.Run(hung, func(t *testing.T) {
			dir := t.TempDir()
			g := &guest{tmp: "1777\n"}
			agent := func(ctx context.Context, req agentwire.Request,
				out func(envelope.Envelope) error) (envelope.End, error) {
				if len(req.Argv) > 0 && req.Argv[0] == hung {
					<-ctx.Done()
					return envelope.End{}, ctx.Err()
				}
				return g.agent(ctx, req, out)
			}
			b := Boot{ID: "2026.12.1/2x2", Size: size2x2(), VMM: &fakeBooter{stage: dir},
				Agent: agent, Jail: os.Stdin, UID: 200511, Kernel: "/k/vmlinux",
				Dir: filepath.Join(dir, "t"), Stage: dir}
			done := make(chan error, 1)
			go func() {
				_, err := bootAndSnapshot(context.Background(), b, &fakeFiles{})
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("a guest hung in %s gave %v", hung, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("a guest hung in %s held the build", hung)
			}
		})
	}
}

func TestRoutineOrder(t *testing.T) {
	dir := t.TempDir()
	vm := &fakeBooter{stage: dir}
	g := &guest{tmp: "1777\n"}
	files := &fakeFiles{}
	prepared := false
	b := Boot{ID: "2026.12.1/2x2", Size: size2x2(), VMM: vm, Agent: g.agent, Jail: os.Stdin,
		UID: 200511, Kernel: "/k/vmlinux", Dir: filepath.Join(dir, "t"), Stage: dir,
		Prepare: func(context.Context, Agent) error { prepared = true; return nil }}
	tpl, err := bootAndSnapshot(context.Background(), b, files)
	if err != nil {
		t.Fatal(err)
	}
	if !prepared {
		t.Error("the guest steps never ran")
	}
	want := []string{"ping", "exec head -c 1 /dev/random", "exec sync",
		"exec sh -c echo 3 > /proc/sys/vm/drop_caches"}
	if got := g.seen(); !slices.Equal(got, want) {
		t.Errorf("guest calls %q, want %q", got, want)
	}
	if !slices.Equal(vm.steps, []string{"boot", "pause", "snapshot /vmstate /mem"}) {
		t.Errorf("VMM steps %v", vm.steps)
	}
	wantBinds := []string{"bind vmlinux vmlinux rw=false", "bind vmstate vmstate rw=true",
		"bind mem mem rw=true", "unbind vmstate", "unbind mem", "unbind vmlinux"}
	if !slices.Equal(files.binds, wantBinds) {
		t.Errorf("binds %q, want %q", files.binds, wantBinds)
	}
	if tpl.NonZeroBytes != 4096 || tpl.Dir != b.Dir {
		t.Errorf("template %+v", tpl)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".build-*")); len(left) != 0 {
		t.Errorf("the stage stayed: %v", left)
	}
}

// fakeDisks is the thin pool, its ids from 40 up
type fakeDisks struct {
	mu        sync.Mutex
	next      uint32
	live      map[uint32]bool
	calls     []string
	newErr    error
	busyTimes int
	// onDelete sees each volume a delete takes
	onDelete func(id uint32)
}

func (d *fakeDisks) note(s string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, s)
}

func (d *fakeDisks) AttachOrigin(base string) (string, error) {
	d.note("attach " + filepath.Base(filepath.Dir(base)))
	return "/dev/loop7", nil
}

func (d *fakeDisks) NewFromOrigin(gib int, origin string) (uint32, string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.newErr != nil {
		return 0, "", d.newErr
	}
	if d.live == nil {
		d.live, d.next = map[uint32]bool{}, 40
	}
	id := d.next
	d.next++
	d.live[id] = true
	d.calls = append(d.calls, fmt.Sprintf("new %d GiB over %s = %d", gib, origin, id))
	return id, fmt.Sprintf("/dev/mapper/bugnet-thin-%d", id), nil
}

func (d *fakeDisks) Deactivate(id uint32) error {
	d.note(fmt.Sprintf("deactivate %d", id))
	return nil
}

func (d *fakeDisks) Delete(id uint32) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.busyTimes > 0 {
		d.busyTimes--
		return disk.ErrBusy
	}
	if d.onDelete != nil {
		d.onDelete(id)
	}
	delete(d.live, id)
	d.calls = append(d.calls, fmt.Sprintf("delete %d", id))
	return nil
}

func (d *fakeDisks) DetachOrigin(base string) error {
	d.mu.Lock()
	live := len(d.live)
	d.mu.Unlock()
	// the pool refuses while a volume reads the base, every volume of the rig reads its one base
	if live > 0 {
		return fmt.Errorf("disk: %d volumes still read %s", live, base)
	}
	d.note("detach " + filepath.Base(filepath.Dir(base)))
	return nil
}

// fakeBuilders hands out builder slots and counts the VMs of each version
type fakeBuilders struct {
	mu       sync.Mutex
	vms      map[string][2]int
	built    []string
	closed   int
	disk     string
	guest    *guest
	stage    string
	buildErr error
	// disks is the rig's pool, pending the volumes a delete left for the sweep
	disks   *fakeDisks
	pending []uint32
	// recovering is what Recovered answers, nil once the core's recovery has finished
	recovering error
}

func (f *fakeBuilders) Recovered() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.recovering
}

func (f *fakeBuilders) NewBuilder(_ context.Context, s hostcfg.Size) (Builder, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.buildErr != nil {
		return nil, f.buildErr
	}
	f.built = append(f.built, s.Name)
	return &fakeBuilder{f: f}, nil
}

// DeleteVolume tries a delete once, a busy volume left for sweep as the core's sweep retries it
func (f *fakeBuilders) DeleteVolume(id uint32) error {
	err := f.disks.Delete(id)
	if err != nil {
		f.mu.Lock()
		f.pending = append(f.pending, id)
		f.mu.Unlock()
	}
	return err
}

// sweep deletes the volumes left pending, as the core's sweep does once a device lets go
func (f *fakeBuilders) sweep() {
	f.mu.Lock()
	ids := f.pending
	f.pending = nil
	f.mu.Unlock()
	f.disks.mu.Lock()
	f.disks.busyTimes = 0
	f.disks.mu.Unlock()
	for _, id := range ids {
		_ = f.DeleteVolume(id)
	}
}

func (f *fakeBuilders) Using(version string) (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.vms[version]
	return n[0], n[1]
}

type fakeBuilder struct{ f *fakeBuilders }

func (b *fakeBuilder) Jail() *os.File { return os.Stdin }
func (b *fakeBuilder) UID() int       { return 200511 }
func (b *fakeBuilder) VMM() Booter    { return &fakeBooter{stage: b.f.stage} }
func (b *fakeBuilder) Agent(ctx context.Context, req agentwire.Request,
	out func(envelope.Envelope) error) (envelope.End, error) {
	return b.f.guest.agent(ctx, req, out)
}
func (b *fakeBuilder) Disk(dev string) error       { b.f.disk = dev; return nil }
func (b *fakeBuilder) KVM(boot func() error) error { return boot() }
func (b *fakeBuilder) Close() error                { b.f.closed++; return nil }

// rig is a host with one pulled version, the fake pool, builders and routine
type rig struct {
	d       Deps
	disks   *fakeDisks
	builds  *fakeBuilders
	reads   []string
	kernel  string
	version string
}

func sha(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func newRig(t *testing.T, share bool) *rig {
	t.Helper()
	root := t.TempDir()
	r := &rig{version: "2026.12.1", disks: &fakeDisks{}}
	kernel := []byte("the guest kernel")
	r.kernel = filepath.Join(root, "vmlinux")
	if err := os.WriteFile(r.kernel, kernel, 0o644); err != nil {
		t.Fatal(err)
	}
	imgs := filepath.Join(root, "images")
	tpls := filepath.Join(root, "templates")
	for _, d := range []string{imgs, tpls} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	pullFor(t, imgs, r.version, sha(kernel))
	r.builds = &fakeBuilders{vms: map[string][2]int{}, guest: &guest{tmp: "1777\n"}, stage: tpls,
		disks: r.disks}
	var mu sync.Mutex
	store := NewStore(tpls, "1.18.0", func(p string) error {
		mu.Lock()
		defer mu.Unlock()
		r.reads = append(r.reads, filepath.Base(p))
		return nil
	})
	cfg := hostcfg.Config{Sizes: []hostcfg.Size{
		{Name: "canary", VCPU: 1, MemoryMiB: 512, DiskGiB: 4}, size2x2()}}
	cfg.Admission.ShareTemplate = share
	r.d = Deps{Cfg: cfg, Store: store, Images: imgs, Kernel: r.kernel, FCVersion: "1.18.0",
		Disks: r.disks, Builders: r.builds,
		Now: func() time.Time { return time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC) },
		snap: func(ctx context.Context, b Boot) (memory.Template, error) {
			return bootAndSnapshot(ctx, b, &fakeFiles{})
		}}
	return r
}

// pullFor installs a pulled base of version as image pull leaves it
func pullFor(t *testing.T, dir, version, kernel string) {
	t.Helper()
	raw := make([]byte, 4096)
	copy(raw, version)
	rec := images.Record{Version: version, BaseSHA256: sha(raw), BlobSHA256: sha([]byte("gz")),
		KernelSHA256: kernel}
	rec.Digest = "sha256:" + rec.BlobSHA256
	stage := filepath.Join(dir, ".pull-"+version)
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, images.BaseFile), raw, 0o444); err != nil {
		t.Fatal(err)
	}
	if _, err := images.Install(filepath.Join(stage, images.BaseFile), dir, rec,
		os.Getuid()); err != nil {
		t.Fatal(err)
	}
}

func TestBuildRecordsEveryField(t *testing.T) {
	r := newRig(t, true)
	built, err := Build(context.Background(), r.d, r.version, "2x2")
	if err != nil {
		t.Fatal(err)
	}
	want := Built{Version: "2026.12.1", Size: "2x2", VCPU: 2, MemoryMiB: 2048, DiskGiB: 10,
		KernelSHA256: sha([]byte("the guest kernel")), FCVersion: "1.18.0",
		RunnerSHA256: strings.Repeat("ab", 32), MemBytes: 8192, NonZeroBytes: 4096,
		Created: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)}
	if built != want {
		t.Fatalf("built\n%+v\nwant\n%+v", built, want)
	}
	// the record on disk has every field, and the thin volume the clones snapshot
	dir := filepath.Join(r.d.Store.dir, "2026.12.1", "2x2")
	b, err := os.ReadFile(filepath.Join(dir, RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"version", "size", "vcpu", "memory_mib", "disk_gib",
		"kernel_sha256", "fc_version", "runner_sha256", "mem_bytes", "non_zero_bytes",
		"created", "thin_id"} {
		if v, ok := fields[k]; !ok || v == "" || v == float64(0) {
			t.Errorf("the record's %s is %v", k, v)
		}
	}
	tpl, thin, ok := r.d.Store.Get("2026.12.1", "2x2")
	if !ok || thin != 40 || tpl.Dir != dir || tpl.NonZeroBytes != 4096 ||
		tpl.ID != "2026.12.1/2x2" {
		t.Errorf("Get gave %+v %d %v", tpl, thin, ok)
	}
	if !r.d.Store.Ready("2026.12.1", "2x2") || r.d.Store.NonZeroMiB("2026.12.1", "2x2") != 1 {
		t.Error("the template does not read ready with its 1 MiB")
	}
	// the guest grew its disk, stopped the inode table zeroing, read its runner, found /tmp empty
	calls := r.builds.guest.seen()
	grow, itable := slices.Index(calls, "exec resize2fs /dev/vda"),
		slices.Index(calls, "exec mount -o remount,noinit_itable /")
	runner, tmp := slices.Index(calls, "exec sha256sum "+runnerPath),
		slices.Index(calls, "exec sh -c "+tmpCheck)
	if grow < 0 || itable < grow || runner < itable || tmp < runner {
		t.Errorf("guest steps %q", calls)
	}
	wantDisks := []string{"attach 2026.12.1", "new 10 GiB over /dev/loop7 = 40",
		"deactivate 40"}
	if !slices.Equal(r.disks.calls, wantDisks) {
		t.Errorf("pool calls %q, want %q", r.disks.calls, wantDisks)
	}
	if r.builds.disk != "/dev/mapper/bugnet-thin-40" || r.builds.closed != 1 {
		t.Errorf("builder disk %s closed %d", r.builds.disk, r.builds.closed)
	}
	// the template's pages were read from the cache group once it was stored
	if !slices.Contains(r.reads, memory.MemFile) || !slices.Contains(r.reads, memory.StateFile) {
		t.Errorf("pre-reads %v", r.reads)
	}
	// a second build of the same template is refused, never written over
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err == nil {
		t.Error("a second build of 2026.12.1 2x2 ran")
	}
	vols, err := r.d.Store.Volumes()
	if err != nil || !slices.Equal(vols, []uint32{40}) {
		t.Errorf("Volumes %v %v", vols, err)
	}
	lines := r.d.Store.List()
	if len(lines) != 1 || !lines[0].Ready || lines[0].ThinID != 40 || lines[0].Built != want {
		t.Errorf("List %+v", lines)
	}
}

func TestBuildFailsClosed(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(r *rig)
		want   string
	}{
		"another kernel": {func(r *rig) {
			if err := os.WriteFile(r.kernel, []byte("a newer kernel"), 0o644); err != nil {
				panic(err)
			}
		}, "kernel"},
		"no pulled base":    {func(r *rig) { r.version = "2026.12.2" }, "not pulled"},
		"a path as version": {func(r *rig) { r.version = "../2026.12.1" }, "2026.12.1"},
		"/tmp holds a file": {func(r *rig) { r.builds.guest.tmp = "1777\nleft\n" }, "/tmp"},
		"/tmp is 0755":      {func(r *rig) { r.builds.guest.tmp = "755\n" }, "/tmp"},
		"no builder slot":   {func(r *rig) { r.builds.buildErr = errors.New("full") }, "full"},
		"no volume":         {func(r *rig) { r.disks.newErr = errors.New("pool full") }, "pool"},
		"no Firecracker":    {func(r *rig) { r.d.FCVersion = "" }, "Firecracker"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, true)
			tc.mutate(r)
			_, err := Build(context.Background(), r.d, r.version, "2x2")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error naming %q", err, tc.want)
			}
			if len(r.disks.live) != 0 {
				t.Errorf("the failed build kept volumes %v", r.disks.live)
			}
			if r.d.Store.Ready(r.version, "2x2") {
				t.Error("a failed build reads ready")
			}
			left, _ := filepath.Glob(filepath.Join(r.d.Store.dir, "*"))
			hidden, _ := filepath.Glob(filepath.Join(r.d.Store.dir, ".*"))
			if len(left)+len(hidden) != 0 {
				t.Errorf("the failed build left %v %v", left, hidden)
			}
			if len(r.builds.built) != r.builds.closed {
				t.Errorf("%d builders made, %d closed", len(r.builds.built), r.builds.closed)
			}
		})
	}
}

func TestRetireRefusesWhileUsed(t *testing.T) {
	ctx := context.Background()
	for _, share := range []bool{true, false} {
		t.Run(fmt.Sprintf("share_template=%t", share), func(t *testing.T) {
			r := newRig(t, share)
			for _, s := range []string{"canary", "2x2"} {
				if _, err := Build(ctx, r.d, r.version, s); err != nil {
					t.Fatal(err)
				}
			}
			tplDir := filepath.Join(r.d.Store.dir, r.version, "2x2")
			base := filepath.Join(r.d.Images, r.version, images.BaseFile)
			// a create under way keeps everything in both ways
			r.builds.vms[r.version] = [2]int{1, 1}
			if err := Retire(r.d, r.version); err == nil {
				t.Fatal("a retire ran while a create used the version")
			}
			if !r.d.Store.Ready(r.version, "2x2") {
				t.Fatal("a refused retire took the template")
			}
			// one live VM, no create
			r.builds.vms[r.version] = [2]int{1, 0}
			if share {
				// way C keeps a copy bound in the folder while its VM runs, way S maps the file
				err := Retire(r.d, r.version)
				if err == nil {
					t.Fatal("a template a live VM maps was retired")
				}
				if _, err := os.Stat(filepath.Join(tplDir, memory.MemFile)); err != nil {
					t.Errorf("the mapped template left: %v", err)
				}
				if !r.d.Store.Ready(r.version, "2x2") {
					t.Error("the mapped template reads not ready")
				}
			} else {
				copyFile := filepath.Join(tplDir, memory.CopyPrefix+"0123456789abcdef")
				if err := os.WriteFile(copyFile, []byte("copy"), 0o600); err != nil {
					t.Fatal(err)
				}
				err := Retire(r.d, r.version)
				if err == nil || !strings.Contains(err.Error(), "base") {
					t.Fatalf("a retire with a live VM gave %v, want the base kept", err)
				}
				if r.d.Store.Ready(r.version, "2x2") || r.d.Store.Ready(r.version, "canary") {
					t.Error("the templates still read ready once no create uses them")
				}
				if _, err := os.Stat(filepath.Join(tplDir, memory.MemFile)); err == nil {
					t.Error("the template's memory stayed")
				}
				if _, err := os.Stat(copyFile); err != nil {
					t.Errorf("the live VM's copy left: %v", err)
				}
				if _, err := os.Stat(base); err != nil {
					t.Errorf("the base left while its VM lives: %v", err)
				}
				// a folder of copies alone reads as no template, and no error
				if vols, err := r.d.Store.Volumes(); err != nil || len(vols) != 0 {
					t.Errorf("Volumes %v %v", vols, err)
				}
				if err := os.Remove(copyFile); err != nil {
					t.Fatal(err)
				}
			}
			// the last VM ended
			r.builds.vms[r.version] = [2]int{}
			if err := Retire(r.d, r.version); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(r.d.Store.dir, r.version)); err == nil {
				t.Error("the version's templates stayed")
			}
			if _, err := os.Stat(filepath.Join(r.d.Images, r.version)); err == nil {
				t.Error("the base stayed once no VM uses the version")
			}
			if !slices.Contains(r.disks.calls, "detach 2026.12.1") || len(r.disks.live) != 0 {
				t.Errorf("pool calls %v, live %v", r.disks.calls, r.disks.live)
			}
		})
	}
}

func TestStoreReload(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Fatal(err)
	}
	root := r.d.Store.dir
	// leftovers of a crashed build, which a reload removes, and a way C copy it ignores
	for _, d := range []string{".build-aa", ".ready-bb"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	tplDir := filepath.Join(root, r.version, "2x2")
	if err := os.WriteFile(filepath.Join(tplDir, memory.CopyPrefix+"aa"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	fresh := NewStore(root, "1.18.0", func(string) error { return nil })
	if fresh.Ready(r.version, "2x2") {
		t.Fatal("a store reads ready before its reload")
	}
	vols, err := fresh.Volumes()
	if err != nil || !slices.Equal(vols, []uint32{40}) {
		t.Fatalf("Volumes before the reload %v %v", vols, err)
	}
	if err := fresh.Reload(); err != nil {
		t.Fatal(err)
	}
	if !fresh.Ready(r.version, "2x2") {
		t.Error("the reloaded template does not read ready")
	}
	for _, d := range []string{".build-aa", ".ready-bb"} {
		if _, err := os.Stat(filepath.Join(root, d)); err == nil {
			t.Errorf("the reload left %s", d)
		}
	}
	// a folder with no record is what a crashed retire left, no template, its volume no one's
	left := filepath.Join(root, "2026.12.9", "2x2")
	if err := os.MkdirAll(left, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, memory.MemFile), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if vols, err := fresh.Volumes(); err != nil || !slices.Equal(vols, []uint32{40}) {
		t.Errorf("Volumes with a retire's leftovers %v %v", vols, err)
	}
	if err := fresh.Reload(); err != nil || fresh.Ready("2026.12.9", "2x2") {
		t.Errorf("Reload with a retire's leftovers %v, ready %v", err,
			fresh.Ready("2026.12.9", "2x2"))
	}
	// a record that does not read fails both, as recovery's contract wants
	if err := os.WriteFile(filepath.Join(left, RecordFile), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.Volumes(); err == nil {
		t.Error("Volumes read past a template record that does not read")
	}
	if err := fresh.Reload(); err == nil {
		t.Error("Reload read past a template record that does not read")
	}
	if err := os.RemoveAll(filepath.Join(root, "2026.12.9")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "notes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := fresh.Volumes(); err == nil {
		t.Error("Volumes read past a folder that is no version")
	}
}

func TestGetNeverBuildsAPathFromABadVersion(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Fatal(err)
	}
	// an entry under a malformed name stands for any way one could get in, the check is Get's
	good := r.d.Store.ready[key{r.version, "2x2"}]
	for _, v := range []string{"", "../2026.12.1", "2026.12.1/../2026.12.1", "2026.12"} {
		r.d.Store.ready[key{v, "2x2"}] = good
		if tpl, _, ok := r.d.Store.Get(v, "2x2"); ok {
			t.Errorf("Get %q answered %s", v, tpl.Dir)
		}
	}
	r.d.Store.ready[key{r.version, "../2x2"}] = good
	if _, _, ok := r.d.Store.Get(r.version, "../2x2"); ok {
		t.Error("Get answered a size that is a path")
	}
}

// TestStoreTakesOnlyItsFirecracker never answers a template another Firecracker took (spec 4.3)
func TestStoreTakesOnlyItsFirecracker(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Fatal(err)
	}
	_, thin, _ := r.d.Store.Get(r.version, "2x2")
	for _, fc := range []string{"1.19.0", ""} {
		var reads []string
		other := NewStore(r.d.Store.dir, fc, func(p string) error {
			reads = append(reads, p)
			return nil
		})
		if err := other.Reload(); err != nil {
			t.Fatal(err)
		}
		if other.Ready(r.version, "2x2") || other.NonZeroMiB(r.version, "2x2") != 0 {
			t.Errorf("a template of 1.18.0 reads ready under Firecracker %q", fc)
		}
		if l := other.List(); len(l) != 1 || l[0].Ready || l[0].FCVersion != "1.18.0" {
			t.Errorf("the list under Firecracker %q is %+v", fc, l)
		}
		if len(reads) != 0 {
			t.Errorf("a template no create loads was read in: %v", reads)
		}
		// its volume is still the template's, so recovery never takes it for an orphan
		if vols, err := other.Volumes(); err != nil || !slices.Equal(vols, []uint32{thin}) {
			t.Errorf("Volumes %v %v", vols, err)
		}
	}
	// a rebuild under the new Firecracker says why it waits for a retire
	d := r.d
	d.Store = NewStore(r.d.Store.dir, "1.19.0", func(string) error { return nil })
	d.FCVersion = "1.19.0"
	if err := d.Store.Reload(); err != nil {
		t.Fatal(err)
	}
	_, err := Build(context.Background(), d, r.version, "2x2")
	if err == nil || !strings.Contains(err.Error(), "exists from Firecracker 1.18.0") {
		t.Errorf("a build over a template of another Firecracker gave %v", err)
	}
	// a build whose Firecracker is not the store's would make a template it never answers
	d.FCVersion = "1.18.0"
	if _, err := Build(context.Background(), d, r.version, "canary"); err == nil {
		t.Error("a build ran for a Firecracker the store does not take")
	}
}

// TestRetireTakesTheRecordBeforeTheVolume leaves no record naming a deleted volume
func TestRetireTakesTheRecordBeforeTheVolume(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(r.d.Store.dir, r.version, "2x2")
	r.disks.onDelete = func(id uint32) {
		if _, err := os.Stat(filepath.Join(dir, RecordFile)); err == nil {
			t.Errorf("volume %d was deleted while its record stayed", id)
		}
	}
	if os.Geteuid() != 0 {
		// an unlink that fails keeps the volume, so the record names a live one
		_, thin, _ := r.d.Store.Get(r.version, "2x2")
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		err := Retire(r.d, r.version)
		if cerr := os.Chmod(dir, 0o755); cerr != nil {
			t.Fatal(cerr)
		}
		if err == nil {
			t.Fatal("a retire whose unlink failed answered nil")
		}
		fresh := NewStore(r.d.Store.dir, "1.18.0", func(string) error { return nil })
		if err := fresh.Reload(); err != nil {
			t.Fatal(err)
		}
		if _, got, ok := fresh.Get(r.version, "2x2"); !ok || !r.disks.live[got] || got != thin {
			t.Errorf("after the failed retire the template reads %v on volume %d, live %v", ok,
				got, r.disks.live)
		}
	}
	if err := Retire(r.d, r.version); err != nil {
		t.Fatal(err)
	}
	if len(r.disks.live) != 0 {
		t.Errorf("volumes left %v", r.disks.live)
	}
}

// TestRetireClearsWhatACrashLeft removes a template folder with no record and a half pulled base
func TestRetireClearsWhatACrashLeft(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "canary"); err != nil {
		t.Fatal(err)
	}
	// a retire that took the record and the volume, then stopped
	left := filepath.Join(r.d.Store.dir, r.version, "2x2")
	if err := os.MkdirAll(left, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{memory.MemFile, memory.StateFile} {
		if err := os.WriteFile(filepath.Join(left, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err == nil {
		t.Fatal("a build ran over a retire's leftovers")
	}
	if err := Retire(r.d, r.version); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(r.d.Store.dir, r.version)); err == nil {
		t.Error("the leftovers stayed")
	}
	// a version folder whose base never landed reads as not pulled, and the retire removes it
	vdir := filepath.Join(r.d.Images, r.version)
	if err := os.MkdirAll(vdir, 0o755); err != nil {
		t.Fatal(err)
	}
	rec := images.Record{Version: r.version, BaseSHA256: strings.Repeat("1a", 32),
		BlobSHA256: strings.Repeat("2b", 32), KernelSHA256: strings.Repeat("3c", 32)}
	rec.Digest = "sha256:" + rec.BlobSHA256
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vdir, images.RecordFile), b, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := Retire(r.d, r.version); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(vdir); err == nil {
		t.Fatal("the retire left a version folder that does not read")
	}
	if err := os.RemoveAll(filepath.Join(r.d.Images, ".pull-"+r.version)); err != nil {
		t.Fatal(err)
	}
	pullFor(t, r.d.Images, r.version, sha([]byte("the guest kernel")))
}

// TestARetireLeavesABusyVolumeToTheCore hands a volume still busy to the core's sweep
func TestARetireLeavesABusyVolumeToTheCore(t *testing.T) {
	r := newRig(t, true)
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Fatal(err)
	}
	_, thin, _ := r.d.Store.Get(r.version, "2x2")
	r.disks.mu.Lock()
	r.disks.busyTimes = 100
	r.disks.mu.Unlock()
	if err := Retire(r.d, r.version); err == nil {
		t.Fatal("a retire whose volume stays busy answered nil")
	}
	// the record is gone, so no retire names the volume, and the base stays while it lives
	if err := Retire(r.d, r.version); err == nil {
		t.Errorf("a second retire answered nil while volume %d lives", thin)
	}
	r.builds.sweep()
	if err := Retire(r.d, r.version); err != nil {
		t.Fatalf("a retire after the core's sweep deleted the volume: %v", err)
	}
	r.disks.mu.Lock()
	live := r.disks.live[thin]
	r.disks.mu.Unlock()
	if live {
		t.Errorf("volume %d lives after the retire", thin)
	}
	if _, _, err := images.Read(r.d.Images, r.version); err == nil {
		t.Error("the retired version's base stays")
	}
}

// TestBuildOverLeftoversNamesNoNilError says what a folder with no record is, no nil error
func TestBuildOverLeftoversNamesNoNilError(t *testing.T) {
	r := newRig(t, true)
	left := filepath.Join(r.d.Store.dir, r.version, "2x2")
	if err := os.MkdirAll(left, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, memory.MemFile), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Build(context.Background(), r.d, r.version, "2x2")
	if err == nil || strings.Contains(err.Error(), "<nil>") ||
		!strings.Contains(err.Error(), "retire the version first") {
		t.Errorf("a build over a crashed retire's leftovers gave %v", err)
	}
}

// TestNoBuildBeforeRecoveryFinished makes no volume while a sweep's orphan step may still run
func TestNoBuildBeforeRecoveryFinished(t *testing.T) {
	r := newRig(t, true)
	r.builds.recovering = errors.New("recovery has not finished")
	_, err := Build(context.Background(), r.d, r.version, "2x2")
	if err == nil || !strings.Contains(err.Error(), "recovery has not finished") {
		t.Errorf("a build before recovery finished gave %v", err)
	}
	r.disks.mu.Lock()
	calls := slices.Clone(r.disks.calls)
	r.disks.mu.Unlock()
	if len(calls) != 0 || len(r.builds.built) != 0 {
		t.Errorf("a build before recovery finished made %v and builders %v", calls,
			r.builds.built)
	}
	r.builds.recovering = nil
	if _, err := Build(context.Background(), r.d, r.version, "2x2"); err != nil {
		t.Errorf("a build once recovery finished: %v", err)
	}
}
