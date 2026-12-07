//go:build linux

package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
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

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/testvm"
	"github.com/bugnet-sh/bugnet-router/host/internal/waiter"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// TestMain also runs this binary as the waiter, the copier, the pre-read and the helper
func TestMain(m *testing.M) {
	testvm.Dispatch()
	code := m.Run()
	if err := testvm.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "testvm close: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// liveTemplates serves testvm's templates at testvm.Version
type liveTemplates struct {
	mu    sync.Mutex
	built map[string]testvm.Built
}

func (l *liveTemplates) Ready(version, size string) bool {
	_, _, ok := l.Get(version, size)
	return ok
}

func (l *liveTemplates) NonZeroMiB(version, size string) int64 {
	t, _, ok := l.Get(version, size)
	if !ok {
		return 0
	}
	return (t.NonZeroBytes + 1<<20 - 1) >> 20
}

func (l *liveTemplates) Get(version, size string) (memory.Template, uint32, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.built[size]
	if version != testvm.Version || !ok {
		return memory.Template{}, 0, false
	}
	return b.Template, b.ThinID, true
}

// liveFacts reads a healthy host, the server's own facts are Task 22's
type liveFacts struct{}

func (liveFacts) RebootRequired() (bool, error)    { return false, nil }
func (liveFacts) ClockSynced() (bool, error)       { return true, nil }
func (liveFacts) SMARTWarnings() ([]string, error) { return nil, nil }
func (liveFacts) CertExpiries() (map[string]time.Time, error) {
	return nil, nil
}
func (liveFacts) FCRelease() (window.Release, error) {
	return window.Release{Latest: "v1.18.0", SeenAt: time.Now()}, nil
}
func (liveFacts) FCShipped() (string, error)  { return "v1.18.0", nil }
func (liveFacts) SecurityFC() (string, error) { return "", nil }
func (liveFacts) HostTable() error            { return nil }
func (liveFacts) DiskIOError() (string, bool) { return "", false }
func (liveFacts) BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b)), err
}

// hostReader is admit.ReadHost
type hostReader struct{}

func (hostReader) Read() (admit.Reading, error) { return admit.ReadHost() }

// liveCore is a core over the server's real parts and testvm's templates of sizes
func liveCore(t *testing.T, share bool, sizes ...string) (*Core, hostcfg.Config) {
	t.Helper()
	cfg := testvm.Config(t)
	cfg.Admission.ShareTemplate = share
	tpls := &liveTemplates{built: map[string]testvm.Built{}}
	for _, name := range sizes {
		s, ok := cfg.SizeNamed(name)
		if !ok {
			t.Fatalf("no size %s", name)
		}
		tpls.built[name] = testvm.Get(t, s)
	}
	dir := t.TempDir()
	store, err := records.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := netslot.NewPolicy(cfg.Network)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c := NewCore(CoreDeps{
		Cfg: cfg, Records: store, Gate: admit.NewGate(cfg.Admission),
		Disks: testvm.Pool(t).Pool, Memory: SystemMemory{}, Cgroups: SystemCgroups{},
		Templates: tpls, Host: hostReader{}, Jails: SystemJails{},
		Waiters: SystemWaiters{Exe: exe}, VMMs: SystemVMMs{}, Slots: SystemSlots{},
		Agents:   NewAgents(cfg, testvm.Exe(t), testvm.HelpersCgroup(t)),
		Detector: abuse.New(cfg.Detector), Facts: liveFacts{}, Policy: policy,
		Heartbeat: records.NewHeartbeat(filepath.Join(dir, "heartbeat")),
		LogsDir:   filepath.Join(dir, "logs"), HelpersCgroup: testvm.HelpersCgroup(t),
		Version: "live", FCVersion: testvm.FCVersion(t),
	})
	t.Cleanup(c.Close)
	// a core on fresh state dirs has nothing to recover
	c.EndRecovery()
	// the first reading, as Run's first sweep takes it
	c.refresh(time.Now())
	return c, cfg
}

// prodCaller is the production identity, which the core's create needs nothing more of
func prodCaller(cfg hostcfg.Config) Caller {
	c := Caller{Identity: cfg.Identities[0]}
	c.Source, _ = netip.ParseAddr(c.Identity.From)
	return c
}

// liveCreate makes one VM of size through the core and ends it after the test
func liveCreate(t *testing.T, c *Core, cfg hostcfg.Config, size string) records.Record {
	t.Helper()
	return liveCreateFor(t, c, cfg, size, 10*time.Minute)
}

// liveCreateFor is liveCreate of a VM that lives life
func liveCreateFor(t *testing.T, c *Core, cfg hostcfg.Config, size string,
	life time.Duration) records.Record {
	t.Helper()
	q := req("live-"+strconv.FormatInt(time.Now().UnixNano(), 36), size, life)
	q.ImageVersion = testvm.Version
	start := time.Now()
	rec, err := c.Create(context.Background(), prodCaller(cfg), q)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("create of %s answered in %v", size, time.Since(start).Round(time.Millisecond))
	t.Cleanup(func() {
		_ = c.Destroy(context.Background(), prodCaller(cfg), rec.ID, records.EndDestroyed)
	})
	if rec.State != records.StateRunning {
		t.Fatalf("the create left %s", rec.State)
	}
	return rec
}

// run runs a command in a VM through its agent and answers its stdout
func run(ctx context.Context, c *Core, rec records.Record, argv ...string) (string, error) {
	var out strings.Builder
	end, err := c.d.Agents.Call(ctx, rec, agentwire.Request{Call: agentwire.CallExec,
		Argv: argv}, nil, func(e envelope.Envelope) error {
		out.Write(e.Body)
		return nil
	})
	if err != nil {
		return out.String(), err
	}
	if end.Code != envelope.CodeOK || !end.HasExit || end.Exit != 0 {
		return out.String(), fmt.Errorf("%v ended with code %d exit %d", argv, end.Code, end.Exit)
	}
	return out.String(), nil
}

// leftOf checks every part of a destroyed VM is gone, netns, scope, volume, jail and waiter
func leftOf(t *testing.T, c *Core, rec records.Record) {
	t.Helper()
	s := netslot.New(rec.Slot, c.cfg.Admission.MaxVMs)
	if _, err := os.Stat("/run/netns/" + s.NS); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("netns %s stays: %v", s.NS, err)
	}
	if _, err := os.Stat(filepath.Join(cgroup.Root, rec.Cgroup)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the scope %s stays: %v", rec.Cgroup, err)
	}
	for _, v := range testvm.Pool(t).Volumes() {
		if v.ID == rec.ThinID {
			t.Errorf("volume %d stays", rec.ThinID)
		}
	}
	base := filepath.Dir(filepath.Dir(filepath.Dir(rec.Jail)))
	if _, err := os.Stat(base); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the jail %s stays: %v", base, err)
	}
	if err := unixKill0(rec.PID); err == nil {
		t.Errorf("Firecracker %d still runs", rec.PID)
	}
}

func unixKill0(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Signal(syscall.Signal(0))
}

func TestCreateRestoreBothWays(t *testing.T) {
	for _, share := range []bool{true, false} {
		t.Run(fmt.Sprintf("share_template=%v", share), func(t *testing.T) {
			c, cfg := liveCore(t, share, "2x2")
			rec := liveCreate(t, c, cfg, "2x2")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := c.agentCall(ctx, c.live(rec.ID), agentwire.Request{
				Call: agentwire.CallPing}, pingWait); err != nil {
				t.Fatalf("ping: %v", err)
			}
			out, err := run(ctx, c, rec, "cat", "/proc/sys/kernel/random/boot_id",
				"/etc/machine-id")
			if err != nil || strings.Count(out, "\n") != 2 {
				t.Errorf("the identity reads %q, %v", out, err)
			}
			// the VMM runs at oom_score_adj 500, so the kernel takes a VM before the core
			if b, err := os.ReadFile("/proc/" + strconv.Itoa(rec.PID) +
				"/oom_score_adj"); err != nil || strings.TrimSpace(string(b)) != "500" {
				t.Errorf("Firecracker's oom_score_adj reads %q, %v, want 500", b, err)
			}
			// the VMM's kvm-pit sits in the VM's vmm leaf (R27)
			leaf := "0::/" + rec.Cgroup + "/" + waiter.VMMLeaf
			tids, err := cgroup.KVMThreads()
			if err != nil {
				t.Fatal(err)
			}
			moved := 0
			for _, tid := range tids {
				b, _ := os.ReadFile("/proc/" + strconv.Itoa(tid) + "/cgroup")
				comm, _ := os.ReadFile("/proc/" + strconv.Itoa(tid) + "/comm")
				if strings.TrimSpace(string(b)) == leaf &&
					strings.HasPrefix(string(comm), "kvm-pit/") {
					moved++
				}
			}
			if moved != 1 {
				t.Errorf("%d kvm-pit threads in %s, want the VM's one", moved, leaf)
			}
			if err := c.Destroy(context.Background(), prodCaller(cfg), rec.ID,
				records.EndDestroyed); err != nil {
				t.Fatal(err)
			}
			leftOf(t, c, rec)
		})
	}
}

// waitEnd waits up to d for the VM's end to finish, its tombstone written before the teardown
func waitEnd(t *testing.T, c *Core, id string, d time.Duration) records.Record {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		rec, ok, err := c.d.Records.Get(id)
		if err == nil && ok && rec.State == records.StateGone && c.live(id) == nil {
			return rec
		}
		if time.Now().After(deadline) {
			t.Fatalf("VM %s did not end in %v: %+v", id, d, rec)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestPowerOffEndsTheVMM(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	for name, argv := range map[string][]string{
		"poweroff -f": {"poweroff", "-f"},
		"halt -f":     {"halt", "-f"},
		"sysrq o":     {"sh", "-c", "echo o > /proc/sysrq-trigger"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := liveCreate(t, c, cfg, "canary")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			start := time.Now()
			_, _ = run(ctx, c, rec, argv...)
			var st waiter.Status
			for {
				var ok bool
				var err error
				st, ok, err = waiter.Read(c.d.Records.ExitPath(rec.ID))
				if err == nil && ok {
					break
				}
				if time.Since(start) > 2*time.Second {
					t.Fatalf("%s left the VMM running 2s on (R8)", name)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if st.Signaled || st.Code != 0 {
				t.Errorf("%s ended the VMM with %+v, want exit 0", name, st)
			}
			t.Logf("%s ended the VMM in %v", name, st.At.Sub(start).Round(time.Millisecond))
			if got := waitEnd(t, c, rec.ID, 10*time.Second); got.EndReason != records.EndGuestExit {
				t.Errorf("%s ends the record %s, want guest_exit", name, got.EndReason)
			}
			leftOf(t, c, rec)
		})
	}
}

// measure reads bytes from c for d and answers the Mbit/s after the first warm
func measure(c net.Conn, warm, d time.Duration) float64 {
	buf := make([]byte, 64<<10)
	start := time.Now()
	_ = c.SetDeadline(start.Add(d))
	var counted int64
	var from time.Time
	for {
		n, err := c.Read(buf)
		now := time.Now()
		if now.Sub(start) >= warm {
			if from.IsZero() {
				from = now
			} else {
				counted += int64(n)
			}
		}
		if err != nil || now.Sub(start) >= d {
			break
		}
	}
	return float64(counted) * 8 / time.Since(from).Seconds() / 1e6
}

// rxBytes reads the bytes the guest's eth0 received, as the kernel counts them
func rxBytes(ctx context.Context, c *Core, rec records.Record) (int64, time.Time, error) {
	out, err := run(ctx, c, rec, "cat", "/sys/class/net/eth0/statistics/rx_bytes")
	at := time.Now()
	if err != nil {
		return 0, at, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	return n, at, err
}

// received sends into the guest over c for warm and d, and answers the Mbit/s its eth0 took
func received(ctx context.Context, c *Core, rec records.Record, conn net.Conn, warm,
	d time.Duration) (float64, error) {
	stop := make(chan struct{})
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		buf := make([]byte, 64<<10)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			if _, err := conn.Write(buf); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
				return
			}
		}
	}()
	defer func() { close(stop); <-sent }()
	time.Sleep(warm)
	from, fromAt, err := rxBytes(ctx, c, rec)
	if err != nil {
		return 0, err
	}
	time.Sleep(d)
	to, toAt, err := rxBytes(ctx, c, rec)
	if err != nil {
		return 0, err
	}
	return float64(to-from) * 8 / toAt.Sub(fromAt).Seconds() / 1e6, nil
}

func TestNetLimitsHoldAHundredMbit(t *testing.T) {
	c, cfg := liveCore(t, true, "2x2")
	rec := liveCreate(t, c, cfg, "2x2")
	g := netslot.New(rec.Slot, cfg.Admission.MaxVMs).G
	gate := netip.AddrPortFrom(g, netslot.GatePort).String()
	for name, dir := range map[string]struct {
		guest string
		send  bool
	}{
		"into the guest":   {"nc -l -p 29417 > /dev/null 2>&1 &", true},
		"out of the guest": {"nc -l -p 29417 < /dev/zero > /dev/null 2>&1 &", false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := run(ctx, c, rec, "sh", "-c", dir.guest); err != nil {
				t.Fatal(err)
			}
			var conn net.Conn
			var err error
			for range 50 {
				if conn, err = net.DialTimeout("tcp4", gate, time.Second); err == nil {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if err != nil {
				t.Fatalf("the gate path to %s: %v", gate, err)
			}
			defer func() { _ = conn.Close() }()
			// each way is measured where the bytes arrive, the guest's eth0 or the host's socket
			mbit := 0.0
			if dir.send {
				mctx, mcancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer mcancel()
				if mbit, err = received(mctx, c, rec, conn, 2*time.Second,
					6*time.Second); err != nil {
					t.Fatal(err)
				}
			} else {
				mbit = measure(conn, 2*time.Second, 8*time.Second)
			}
			t.Logf("%s: %.1f Mbit/s on a 100 Mbit/s limit", name, mbit)
			// the bucket refills 100 Mbit a second, so no window holds much more
			if mbit < 85 || mbit > 110 {
				t.Errorf("%s reached %.1f Mbit/s, want 85 to 110 on the limit (R10)", name, mbit)
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(conn, 0))
		})
	}
}

func TestPooledCreateLive(t *testing.T) {
	c, cfg := liveCore(t, true, "2x2")
	t.Cleanup(c.emptyPool)
	c.FillPool()
	pool := waitPool(t, c)
	var slots []*slot
	for _, ss := range pool {
		slots = append(slots, ss...)
	}
	if len(pool["2x2"]) != 1 || len(slots) != len(cfg.Sizes) {
		t.Fatalf("the pool holds %d slots, %d of 2x2", len(slots), len(pool["2x2"]))
	}
	pooled := pool["2x2"][0]
	rec := liveCreate(t, c, cfg, "2x2")
	if rec.Slot != pooled.n {
		t.Errorf("the create built slot %d, not the pooled %d", rec.Slot, pooled.n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := run(ctx, c, rec, "cat", "/proc/sys/kernel/random/boot_id"); err != nil {
		t.Errorf("the pooled VM runs nothing: %v", err)
	}
	if err := c.Destroy(context.Background(), prodCaller(cfg), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	leftOf(t, c, rec)
	c.emptyPool()
	for _, sl := range slots {
		if sl == pooled {
			continue
		}
		if _, err := os.Stat("/run/netns/" + sl.net.NS); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("netns %s of a pooled slot stays: %v", sl.net.NS, err)
		}
		if _, err := os.Stat(filepath.Join(cgroup.Root, sl.scope.Rel())); !errors.Is(err,
			os.ErrNotExist) {
			t.Errorf("the scope %s of a pooled slot stays: %v", sl.scope.Rel(), err)
		}
		if _, err := os.Stat(sl.spec.ChrootBase); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the jail %s of a pooled slot stays: %v", sl.spec.ChrootBase, err)
		}
		if err := unixKill0(sl.pid); err == nil {
			t.Errorf("the pooled Firecracker %d still runs", sl.pid)
		}
	}
	if n := c.slotsHeld(); n != 0 {
		t.Errorf("%d slot numbers stay held", n)
	}
}

func TestATickHealsARunningVMHeldPaused(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	v := c.live(rec.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Firecracker answers a resume of a running VM, which a record that says paused rests on
	if err := v.slot.vmm.Resume(ctx); err != nil {
		t.Fatalf("a resume of a running VM: %v", err)
	}
	// the core holds it paused while it runs, as after a crash between the record and the pause
	c.mu.Lock()
	v.paused, v.rec.Paused, v.pausedAt = true, true, time.Now()
	c.mu.Unlock()
	start := time.Now()
	c.tick(v)
	if took := time.Since(start); took < cfg.Admission.IdleTickRun {
		t.Errorf("the tick ended in %v, before its run, its resume failed", took)
	}
	t.Logf("the tick of a running VM held paused left it paused %v", c.paused(rec.ID))
	if err := c.Wake(ctx, rec.ID); err != nil {
		t.Fatal(err)
	}
	if c.paused(rec.ID) {
		t.Fatal("the VM is held paused after a wake")
	}
	if _, err := run(ctx, c, rec, "cat", "/proc/uptime"); err != nil {
		t.Errorf("the healed VM runs nothing: %v", err)
	}
}

// liveServer serves HostService over the live core on loopback, its self-client owning the VMs
func liveServer(t *testing.T, c *Core) hostv1connect.HostServiceClient {
	t.Helper()
	return newHarnessWith(t, c, c.d.Records).streamClient(t, "self-client")
}

// execOut runs argv through the server and answers its stdout and exit code
func execOut(ctx context.Context, cl hostv1connect.HostServiceClient, id string,
	argv ...string) ([]byte, int32, error) {
	stream, err := cl.Exec(ctx, connect.NewRequest(&hostv1.ExecRequest{Id: id, Argv: argv}))
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = stream.Close() }()
	var out []byte
	for stream.Receive() {
		switch f := stream.Msg().GetFrame().(type) {
		case *hostv1.ExecResponse_Stdout:
			out = append(out, f.Stdout...)
		case *hostv1.ExecResponse_ExitCode:
			return out, f.ExitCode, nil
		}
	}
	if err := stream.Err(); err != nil {
		return out, 0, err
	}
	return out, 0, errors.New("the exec stream ended with no exit code")
}

// mustExec is execOut that fails the test on an error or a non-zero exit
func mustExec(t *testing.T, cl hostv1connect.HostServiceClient, id string,
	argv ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, code, err := execOut(ctx, cl, id, argv...)
	if err != nil || code != 0 {
		t.Fatalf("%v exited %d: %v\n%s", argv, code, err, out)
	}
	return out
}

// helpers lists the groups of the helpers running under the test's helpers group
func helpers(t *testing.T) []string {
	t.Helper()
	es, err := os.ReadDir(testvm.HelpersCgroup(t))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		if e.IsDir() && strings.HasPrefix(e.Name(), "helper-") {
			out = append(out, filepath.Join(testvm.HelpersCgroup(t), e.Name()))
		}
	}
	return out
}

// socketInodes lists the socket inodes a process holds, as its fd links name them
func socketInodes(t *testing.T, pid string) map[string]bool {
	t.Helper()
	dir := "/proc/" + pid + "/fd"
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, e := range es {
		if link, err := os.Readlink(filepath.Join(dir, e.Name())); err == nil &&
			strings.HasPrefix(link, "socket:") {
			out[link] = true
		}
	}
	return out
}

func TestCoreConnectsAndPassesFD(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	cl := liveServer(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	stream, err := cl.Exec(ctx, connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID,
		Argv: []string{"sh", "-c", "echo up; exec sleep 600"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if !stream.Receive() || string(stream.Msg().GetStdout()) != "up\n" {
		t.Fatalf("the exec sent %v: %v", stream.Msg(), stream.Err())
	}
	groups := helpers(t)
	if len(groups) != 1 {
		t.Fatalf("%d helpers run for one call", len(groups))
	}
	procs, err := os.ReadFile(filepath.Join(groups[0], "cgroup.procs"))
	if err != nil {
		t.Fatal(err)
	}
	pid := strings.TrimSpace(string(procs))
	st, err := os.ReadFile("/proc/" + pid + "/status")
	if err != nil {
		t.Fatal(err)
	}
	uid := strconv.Itoa(cfg.Firecracker.HelperUIDBase + rec.Slot)
	if !strings.Contains(string(st), "\nUid:\t"+uid+"\t"+uid+"\t"+uid+"\t"+uid+"\n") {
		t.Errorf("the helper does not run as slot %d's helper uid %s", rec.Slot, uid)
	}
	// the helper holds the v.sock connection and its socket pair end, the core neither of them
	theirs, ours := socketInodes(t, pid), socketInodes(t, "self")
	if len(theirs) < 2 {
		t.Errorf("the helper holds %d sockets, want the vsock one and its pair end", len(theirs))
	}
	for s := range theirs {
		if ours[s] {
			t.Errorf("the core holds the helper's %s too", s)
		}
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for len(helpers(t)) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the helper outlived its cancelled call")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestEveryCallOnARealVM(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	cl := liveServer(t, c)
	ctx := context.Background()

	t.Run("exec binary stdout exact", func(t *testing.T) {
		out := mustExec(t, cl, rec.ID, "sh", "-c",
			"head -c 3145728 /dev/urandom | tr '\\n' x | tee /root/blob")
		sum := mustExec(t, cl, rec.ID, "sha256sum", "/root/blob")
		got := sha256.Sum256(out)
		if len(out) != 3<<20 || !strings.HasPrefix(string(sum), hex.EncodeToString(got[:])) {
			t.Fatalf("%d bytes came with sha256 %x, the guest's file reads %s", len(out), got,
				sum)
		}
	})
	t.Run("exec exit and refusal", func(t *testing.T) {
		if _, code, err := execOut(ctx, cl, rec.ID, "sh", "-c", "exit 7"); err != nil ||
			code != 7 {
			t.Errorf("exit 7 came back %d: %v", code, err)
		}
		_, _, err := execOut(ctx, cl, rec.ID, "no-such-command")
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a missing command answered %v", err)
		}
	})
	body := make([]byte, 1000)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	t.Run("write, stat, read and list", func(t *testing.T) {
		if _, err := cl.WriteFile(ctx, connect.NewRequest(&hostv1.WriteFileRequest{
			Id: rec.ID, Path: "/root/w/sub/f", Data: body, Mode: 0o640})); err != nil {
			t.Fatal(err)
		}
		st, err := cl.StatFile(ctx, connect.NewRequest(&hostv1.StatFileRequest{Id: rec.ID,
			Path: "/root/w/sub/f"}))
		if err != nil {
			t.Fatal(err)
		}
		if e := st.Msg.GetEntry(); e.GetSize() != 1000 || !e.GetRegular() ||
			e.GetMode()&0o777 != 0o640 || e.GetModified().AsTime().IsZero() {
			t.Errorf("the stat answered %v", e)
		}
		rd, err := cl.ReadFile(ctx, connect.NewRequest(&hostv1.ReadFileRequest{Id: rec.ID,
			Path: "/root/w/sub/f", Offset: 100, Length: 200}))
		if err != nil || !bytes.Equal(rd.Msg.GetData(), body[100:300]) || rd.Msg.GetEof() {
			t.Errorf("a read of 200 at 100 answered %d bytes eof %v: %v",
				len(rd.Msg.GetData()), rd.Msg.GetEof(), err)
		}
		rd, err = cl.ReadFile(ctx, connect.NewRequest(&hostv1.ReadFileRequest{Id: rec.ID,
			Path: "/root/w/sub/f", Offset: 900, Length: 200}))
		if err != nil || !bytes.Equal(rd.Msg.GetData(), body[900:]) || !rd.Msg.GetEof() {
			t.Errorf("a read to the end answered %d bytes eof %v: %v",
				len(rd.Msg.GetData()), rd.Msg.GetEof(), err)
		}
		ls, err := cl.ListFiles(ctx, connect.NewRequest(&hostv1.ListFilesRequest{Id: rec.ID,
			Path: "/root/w", Depth: 2, Limit: 10}))
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for _, e := range ls.Msg.GetEntries() {
			paths = append(paths, e.GetPath())
		}
		if !slices.Equal(paths, []string{"/root/w/sub", "/root/w/sub/f"}) ||
			ls.Msg.GetTruncated() {
			t.Errorf("the list answered %q truncated %v", paths, ls.Msg.GetTruncated())
		}
		_, err = cl.StatFile(ctx, connect.NewRequest(&hostv1.StatFileRequest{Id: rec.ID,
			Path: "/root/none"}))
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
			t.Errorf("a missing path answered %v", err)
		}
	})
	t.Run("open reader from an offset", func(t *testing.T) {
		blob := mustExec(t, cl, rec.ID, "cat", "/root/blob")
		stream, err := cl.OpenReader(ctx, connect.NewRequest(&hostv1.OpenReaderRequest{
			Id: rec.ID, Path: "/root/blob", Offset: 1000}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		if !stream.Receive() || stream.Msg().GetEntry().GetSize() != 3<<20 {
			t.Fatalf("the first message is %v: %v", stream.Msg(), stream.Err())
		}
		var got []byte
		for stream.Receive() {
			got = append(got, stream.Msg().GetData()...)
		}
		if err := stream.Err(); err != nil || !bytes.Equal(got, blob[1000:]) {
			t.Errorf("the reader carried %d bytes of %d: %v", len(got), len(blob)-1000, err)
		}
	})
	t.Run("open writer commits on its sum alone", func(t *testing.T) {
		big := make([]byte, 1<<20)
		if _, err := rand.Read(big); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(big)
		s := writeStream(ctx, t, cl, rec.ID, "/root/up/f", big)
		if err := s.Send(commit(sum[:])); err != nil {
			t.Fatal(err)
		}
		resp, err := s.CloseAndReceive()
		if err != nil || resp.Msg.GetEntry().GetSize() != 1<<20 {
			t.Fatalf("the commit answered %v: %v", resp, err)
		}
		want := hex.EncodeToString(sum[:])
		check := func(what string) {
			t.Helper()
			got := mustExec(t, cl, rec.ID, "sha256sum", "/root/up/f")
			if !strings.HasPrefix(string(got), want) {
				t.Errorf("after %s the file reads %s, want %s", what, got, want)
			}
			if left := mustExec(t, cl, rec.ID, "ls", "-a", "/root/up"); strings.Contains(
				string(left), ".part") {
				t.Errorf("after %s a temporary file stays: %s", what, left)
			}
		}
		check("the commit")
		other := bytes.Repeat([]byte("z"), 1<<20)
		s = writeStream(ctx, t, cl, rec.ID, "/root/up/f", other)
		wrong := sha256.Sum256([]byte("wrong"))
		_ = s.Send(commit(wrong[:]))
		_, err = s.CloseAndReceive()
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a wrong sum answered %v", err)
		}
		check("a wrong sum")
		cctx, cancel := context.WithCancel(ctx)
		s = writeStream(cctx, t, cl, rec.ID, "/root/up/f", other[:512<<10])
		cancel()
		_, _ = s.CloseAndReceive()
		// the agent drops the temporary file once its connection closes
		time.Sleep(500 * time.Millisecond)
		check("a cancelled stream")
	})
	t.Run("a full disk is no_space", func(t *testing.T) {
		mustExec(t, cl, rec.ID, "sh", "-c",
			"mkdir -p /mnt/small && mount -t tmpfs -o size=64k tmpfs /mnt/small")
		big := make([]byte, 1<<20)
		sum := sha256.Sum256(big)
		s := writeStream(ctx, t, cl, rec.ID, "/mnt/small/f", big)
		_ = s.Send(commit(sum[:]))
		_, err := s.CloseAndReceive()
		if c, code := refusal(t, err); c != connect.CodeResourceExhausted ||
			code != hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE {
			t.Errorf("a write past a 64 KiB disk answered %v", err)
		}
	})
	if n := len(helpers(t)); n != 0 {
		t.Errorf("%d helpers outlived their calls", n)
	}
}

func TestExecCancelEndsTheCommand(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	cl := liveServer(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cl.Exec(ctx, connect.NewRequest(&hostv1.ExecRequest{Id: rec.ID,
		Argv: []string{"sh", "-c", "echo started; exec sleep 613"}}))
	if err != nil {
		t.Fatal(err)
	}
	if !stream.Receive() {
		t.Fatal(stream.Err())
	}
	at := time.Now()
	cancel()
	for len(helpers(t)) != 0 {
		if time.Since(at) > time.Second {
			t.Fatal("the helper outlived the cancel by a second")
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("the helper ended %v after the cancel", time.Since(at).Round(time.Millisecond))
	// the agent kills the command's process group once its connection closes
	for {
		out := mustExec(t, cl, rec.ID, "sh", "-c", "for p in /proc/[0-9]*; do "+
			"tr '\\0' ' ' < $p/cmdline 2>/dev/null; echo; done | grep -c '^sleep 613 ' || true")
		if strings.TrimSpace(string(out)) == "0" {
			break
		}
		if time.Since(at) > 5*time.Second {
			t.Fatalf("the command still runs 5s after the cancel: %s", out)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestPausedVMWakesForACallLive(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	cl := liveServer(t, c)
	v := c.live(rec.ID)
	// the idle pause as a sweep starts it, the balloon filled while the guest runs
	c.pause(v, time.Now())
	if !c.paused(rec.ID) {
		t.Fatal("the VM did not pause")
	}
	start := time.Now()
	out := mustExec(t, cl, rec.ID, "cat", "/proc/sys/kernel/random/boot_id")
	t.Logf("an exec on a paused VM answered in %v", time.Since(start).Round(time.Millisecond))
	if len(out) != 37 || c.paused(rec.ID) {
		t.Errorf("the exec answered %q and left paused %v", out, c.paused(rec.ID))
	}
}

func TestPeerMismatchLive(t *testing.T) {
	c, cfg := liveCore(t, true, "canary")
	rec := liveCreate(t, c, cfg, "canary")
	cl := liveServer(t, c)
	v := c.live(rec.ID)
	// the core's record names another process, as a VMM that lost its socket to another would
	c.mu.Lock()
	v.rec.PID = os.Getpid()
	c.mu.Unlock()
	_, _, err := execOut(context.Background(), cl, rec.ID, "id")
	if code, rc := refusal(t, err); code != connect.CodeInternal || rc != 0 {
		t.Errorf("an exec over a foreign v.sock answered %v", err)
	}
	if n := len(helpers(t)); n != 0 {
		t.Errorf("%d helpers started for it", n)
	}
	got := waitEnd(t, c, rec.ID, 10*time.Second)
	if got.EndReason != records.EndVMMCrash {
		t.Errorf("the VM ended %s, want vmm_crash", got.EndReason)
	}
	c.Sweep()
	h := c.Host(prodCaller(cfg), testvm.Version)
	if !h.GetCordoned() || !slices.ContainsFunc(h.GetProblems(), func(p string) bool {
		return strings.HasPrefix(p, "escape suspected")
	}) {
		t.Errorf("the host reads cordoned %v with problems %q", h.GetCordoned(), h.GetProblems())
	}
	leftOf(t, c, rec)
}

// sweeping runs the core's sweep and second rounds until the test ends, as Run would
func sweeping(t *testing.T, c *Core) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sweep, second := time.NewTicker(SweepEvery), time.NewTicker(time.Second)
		defer sweep.Stop()
		defer second.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sweep.C:
				c.Sweep()
			case <-second.C:
				c.Second()
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
}

// fiftyStreams holds 50 exec streams on one VM for d, each printing a count every 5 s
func fiftyStreams(t *testing.T, d time.Duration) {
	const streams, every = 50, 5 * time.Second
	c, cfg := liveCore(t, true, "2x2")
	rec := liveCreateFor(t, c, cfg, "2x2", d+10*time.Minute)
	cl := liveServer(t, c)
	sweeping(t, c)
	lines := int(d / every)
	script := fmt.Sprintf("i=0; while [ $i -lt %d ]; do echo $i; i=$((i+1)); sleep %d; done",
		lines, int(every.Seconds()))
	errs := make(chan error, streams)
	start := time.Now()
	for n := range streams {
		go func() {
			stream, err := cl.Exec(context.Background(), connect.NewRequest(
				&hostv1.ExecRequest{Id: rec.ID, Argv: []string{"sh", "-c", script}}))
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = stream.Close() }()
			next, last, buf := 0, time.Now(), ""
			for stream.Receive() {
				switch f := stream.Msg().GetFrame().(type) {
				case *hostv1.ExecResponse_Stdout:
					// a gap past one count and a sweep means the stream stalled
					if gap := time.Since(last); gap > every+SweepEvery {
						errs <- fmt.Errorf("stream %d waited %v for line %d", n, gap, next)
						return
					}
					last = time.Now()
					buf += string(f.Stdout)
					for {
						line, rest, ok := strings.Cut(buf, "\n")
						if !ok {
							break
						}
						if line != strconv.Itoa(next) {
							errs <- fmt.Errorf("stream %d read %q, want %d", n, line, next)
							return
						}
						next, buf = next+1, rest
					}
				case *hostv1.ExecResponse_ExitCode:
					if f.ExitCode != 0 || next != lines {
						errs <- fmt.Errorf("stream %d exited %d after %d lines of %d", n,
							f.ExitCode, next, lines)
						return
					}
					errs <- nil
					return
				}
			}
			errs <- fmt.Errorf("stream %d ended after %d lines: %v", n, next, stream.Err())
		}()
	}
	// once a minute the VM must read running, never paused, with every stream's helper alive
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	done := 0
	for done < streams {
		select {
		case err := <-errs:
			done++
			if err != nil {
				t.Error(err)
			}
		case <-tick.C:
			h := len(helpers(t))
			got, _ := c.Get(prodCaller(cfg), rec.ID)
			t.Logf("%v in: %d helpers, %d calls held, state %s, paused %v",
				time.Since(start).Round(time.Second), h, c.calls(rec.ID), got.State, got.Paused)
			if c.paused(rec.ID) || got.State != records.StateRunning {
				t.Errorf("the VM reads %s paused %v with %d streams open", got.State,
					c.paused(rec.ID), streams-done)
			}
		}
	}
	t.Logf("%d streams of %d lines ended in %v", streams, lines,
		time.Since(start).Round(time.Second))
	deadline := time.Now().Add(5 * time.Second)
	for len(helpers(t)) != 0 || c.calls(rec.ID) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d helpers and %d calls stay after the streams", len(helpers(t)),
				c.calls(rec.ID))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestFiftyStreams(t *testing.T) {
	fiftyStreams(t, time.Minute)
}

func TestFiftyStreamsForAnHour(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LONG") != "1" {
		t.Skip("an hour long, set BUGNET_HOST_LONG=1")
	}
	fiftyStreams(t, time.Hour)
}
