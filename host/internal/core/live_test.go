//go:build linux

package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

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
		Agents:   testvm.Agents{Exe: testvm.Exe(t), Parent: testvm.HelpersCgroup(t)},
		Detector: abuse.New(cfg.Detector), Facts: liveFacts{}, Policy: policy,
		Heartbeat: records.NewHeartbeat(filepath.Join(dir, "heartbeat")),
		LogsDir:   filepath.Join(dir, "logs"), HelpersCgroup: testvm.HelpersCgroup(t),
		Version: "live",
	})
	t.Cleanup(c.Close)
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
	q := req("live-"+strconv.FormatInt(time.Now().UnixNano(), 36), size, 10*time.Minute)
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
