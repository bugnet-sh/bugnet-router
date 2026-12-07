package vmm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// call is one request the fake API saw
type call struct {
	Method, Path, Raw string
	Body              map[string]any
}

// fake stands in for Firecracker's API and answers every request with status and body
type fake struct {
	mu     sync.Mutex
	calls  []call
	status int
	body   string
	header map[string]string
	block  chan struct{}
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	c := call{Method: r.Method, Path: r.URL.Path, Raw: string(raw)}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &c.Body)
	}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	status, body, block := f.status, f.body, f.block
	for k, v := range f.header {
		w.Header().Set(k, v)
	}
	f.mu.Unlock()
	if block != nil {
		<-block
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (f *fake) seen() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

// newFake gives a client whose every connection reaches a fake API answering 204
func newFake(t *testing.T) (*fake, *Client) {
	t.Helper()
	f := &fake{status: http.StatusNoContent}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	addr := srv.Listener.Addr().String()
	return f, newClient(func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
}

// decode reads a JSON literal into the shape the fake records bodies in
func decode(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// expect compares each call's method, path and body with want, in order
func expect(t *testing.T, got []call, want ...call) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d calls, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].Method != want[i].Method || got[i].Path != want[i].Path {
			t.Errorf("call %d is %s %s, want %s %s", i, got[i].Method, got[i].Path,
				want[i].Method, want[i].Path)
		}
		if w := decode(t, want[i].Raw); !reflect.DeepEqual(got[i].Body, w) {
			t.Errorf("call %d %s body\n%s\nwant\n%s", i, got[i].Path, got[i].Raw, want[i].Raw)
		}
	}
}

func TestLoadSnapshotBody(t *testing.T) {
	f, c := newFake(t)
	err := c.LoadSnapshot(context.Background(), LoadSpec{StatePath: "/vmstate", MemPath: "/mem",
		ClockRealtime: true})
	if err != nil {
		t.Fatal(err)
	}
	got := f.seen()
	expect(t, got, call{Method: http.MethodPut, Path: "/snapshot/load",
		Raw: `{"snapshot_path":"/vmstate","mem_backend":{"backend_type":"File",
			"backend_path":"/mem"},"resume_vm":false,"clock_realtime":true}`})
	for _, part := range []string{`"backend_type":"File"`, `"resume_vm":false`,
		`"clock_realtime":true`, `"snapshot_path":"/vmstate"`, `"backend_path":"/mem"`} {
		if !strings.Contains(got[0].Raw, part) {
			t.Errorf("load body %s lacks %s", got[0].Raw, part)
		}
	}
}

func TestNetLimitsBody(t *testing.T) {
	f, c := newFake(t)
	r := RateLimits{BytesPerSec: 12_500_000, PacketsPerSec: 20_000}
	if err := c.SetNetLimits(context.Background(), "eth0", r, r); err != nil {
		t.Fatal(err)
	}
	bucket := `{"bandwidth":{"size":12500000,"refill_time":1000},` +
		`"ops":{"size":20000,"refill_time":1000}}`
	expect(t, f.seen(), call{Method: http.MethodPatch, Path: "/network-interfaces/eth0",
		Raw: `{"iface_id":"eth0","rx_rate_limiter":` + bucket + `,"tx_rate_limiter":` + bucket +
			`}`})
}

func TestNetLimitsEachWay(t *testing.T) {
	f, c := newFake(t)
	rx := RateLimits{BytesPerSec: 1000, PacketsPerSec: 10}
	tx := RateLimits{BytesPerSec: 2000, PacketsPerSec: 20}
	if err := c.SetNetLimits(context.Background(), IfaceID, rx, tx); err != nil {
		t.Fatal(err)
	}
	expect(t, f.seen(), call{Method: http.MethodPatch, Path: "/network-interfaces/eth0",
		Raw: `{"iface_id":"eth0",
			"rx_rate_limiter":{"bandwidth":{"size":1000,"refill_time":1000},
				"ops":{"size":10,"refill_time":1000}},
			"tx_rate_limiter":{"bandwidth":{"size":2000,"refill_time":1000},
				"ops":{"size":20,"refill_time":1000}}}`})
}

func TestRatesFor(t *testing.T) {
	got := RatesFor(hostcfg.Network{VMMbit: 100, VMPPS: 20_000})
	if want := (RateLimits{BytesPerSec: 12_500_000, PacketsPerSec: 20_000}); got != want {
		t.Errorf("RatesFor 100 Mbit and 20,000 pps is %+v, want %+v", got, want)
	}
}

func TestBootArgs(t *testing.T) {
	want := "reboot=k panic=1 pci=off quiet loglevel=1 8250.nr_uarts=0 clocksource=kvm-clock " +
		"ipv6.disable=1 init=/sbin/bugnet-init " +
		"ip=169.254.0.21::169.254.0.22:255.255.255.252::eth0:off"
	if BootArgs != want {
		t.Errorf("BootArgs\n%s\nwant R6's\n%s", BootArgs, want)
	}
	if strings.Contains(BootArgs, "init_on_free") {
		t.Error("the boot args keep init_on_free, which kills the balloon (R6)")
	}
}

func TestBootBody(t *testing.T) {
	f, c := newFake(t)
	err := c.Boot(context.Background(), BootSpec{KernelPath: "/vmlinux", RootPath: "/rootfs",
		VCPUs: 2, MemoryMiB: 2048})
	if err != nil {
		t.Fatal(err)
	}
	expect(t, f.seen(),
		call{Method: http.MethodPut, Path: "/boot-source",
			Raw: `{"kernel_image_path":"/vmlinux","boot_args":"` + BootArgs + `"}`},
		call{Method: http.MethodPut, Path: "/drives/rootfs",
			Raw: `{"drive_id":"rootfs","path_on_host":"/rootfs","is_root_device":true,
				"is_read_only":false}`},
		call{Method: http.MethodPut, Path: "/machine-config",
			Raw: `{"vcpu_count":2,"mem_size_mib":2048}`},
		call{Method: http.MethodPut, Path: "/balloon",
			Raw: `{"amount_mib":0,"deflate_on_oom":true,"free_page_reporting":true}`},
		call{Method: http.MethodPut, Path: "/vsock", Raw: `{"guest_cid":3,"uds_path":"/v.sock"}`},
		call{Method: http.MethodPut, Path: "/network-interfaces/eth0",
			Raw: `{"iface_id":"eth0","host_dev_name":"tap0","guest_mac":"06:00:AC:10:00:02"}`},
		call{Method: http.MethodPut, Path: "/entropy", Raw: `{}`},
		call{Method: http.MethodPut, Path: "/actions", Raw: `{"action_type":"InstanceStart"}`},
	)
}

func TestCallBodies(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		do   func(*Client) error
		want []call
	}{
		"pause": {func(c *Client) error { return c.Pause(ctx) },
			[]call{{Method: http.MethodPatch, Path: "/vm", Raw: `{"state":"Paused"}`}}},
		"resume": {func(c *Client) error { return c.Resume(ctx) },
			[]call{{Method: http.MethodPatch, Path: "/vm", Raw: `{"state":"Resumed"}`}}},
		"balloon": {func(c *Client) error { return c.SetBalloon(ctx, 1536) },
			[]call{{Method: http.MethodPatch, Path: "/balloon", Raw: `{"amount_mib":1536}`}}},
		"deflate": {func(c *Client) error { return c.SetBalloon(ctx, 0) },
			[]call{{Method: http.MethodPatch, Path: "/balloon", Raw: `{"amount_mib":0}`}}},
		"snapshot": {func(c *Client) error { return c.Snapshot(ctx, "/vmstate", "/mem") },
			[]call{{Method: http.MethodPut, Path: "/snapshot/create",
				Raw: `{"snapshot_type":"Full","snapshot_path":"/vmstate",
					"mem_file_path":"/mem"}`}}},
		"logs": {func(c *Client) error { return c.ConfigureLogs(ctx, "/fc.log", "/fc.metrics") },
			[]call{
				{Method: http.MethodPut, Path: "/logger",
					Raw: `{"log_path":"/fc.log","level":"Warning"}`},
				{Method: http.MethodPut, Path: "/metrics",
					Raw: `{"metrics_path":"/fc.metrics"}`},
			}},
	} {
		t.Run(name, func(t *testing.T) {
			f, c := newFake(t)
			if err := tc.do(c); err != nil {
				t.Fatal(err)
			}
			expect(t, f.seen(), tc.want...)
		})
	}
}

func TestRefusesBadInput(t *testing.T) {
	ctx := context.Background()
	good := RateLimits{BytesPerSec: 1, PacketsPerSec: 1}
	for name, do := range map[string]func(*Client) error{
		"relative state": func(c *Client) error {
			return c.LoadSnapshot(ctx, LoadSpec{StatePath: "vmstate", MemPath: "/mem"})
		},
		"dotdot mem": func(c *Client) error {
			return c.LoadSnapshot(ctx, LoadSpec{StatePath: "/vmstate", MemPath: "/a/../../mem"})
		},
		"empty mem": func(c *Client) error {
			return c.LoadSnapshot(ctx, LoadSpec{StatePath: "/vmstate"})
		},
		"root path": func(c *Client) error { return c.Snapshot(ctx, "/", "/mem") },
		"nul":       func(c *Client) error { return c.Snapshot(ctx, "/vm\x00state", "/mem") },
		"iface slash": func(c *Client) error {
			return c.SetNetLimits(ctx, "eth0/../../vm", good, good)
		},
		"iface empty": func(c *Client) error { return c.SetNetLimits(ctx, "", good, good) },
		"zero bytes": func(c *Client) error {
			return c.SetNetLimits(ctx, IfaceID, RateLimits{PacketsPerSec: 1}, good)
		},
		"zero packets": func(c *Client) error {
			return c.SetNetLimits(ctx, IfaceID, good, RateLimits{BytesPerSec: 1})
		},
		"negative rate": func(c *Client) error {
			return c.SetNetLimits(ctx, IfaceID, RateLimits{BytesPerSec: -1, PacketsPerSec: 1},
				good)
		},
		"negative balloon": func(c *Client) error { return c.SetBalloon(ctx, -1) },
		"relative log":     func(c *Client) error { return c.ConfigureLogs(ctx, "fc.log", "/m") },
		"relative metrics": func(c *Client) error { return c.ConfigureLogs(ctx, "/l", "m") },
		"no vcpu": func(c *Client) error {
			return c.Boot(ctx, BootSpec{KernelPath: "/k", RootPath: "/r", MemoryMiB: 512})
		},
		"no memory": func(c *Client) error {
			return c.Boot(ctx, BootSpec{KernelPath: "/k", RootPath: "/r", VCPUs: 1})
		},
		"relative kernel": func(c *Client) error {
			return c.Boot(ctx, BootSpec{KernelPath: "k", RootPath: "/r", VCPUs: 1,
				MemoryMiB: 512})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, c := newFake(t)
			if err := do(c); err == nil {
				t.Error("passed")
			}
			if n := len(f.seen()); n != 0 {
				t.Errorf("%d requests went out", n)
			}
		})
	}
}

func TestAPIError(t *testing.T) {
	f, c := newFake(t)
	f.status = http.StatusBadRequest
	f.body = `{"fault_message":"Device not activated yet.` + strings.Repeat("x", 4000) + `"}`
	err := c.SetBalloon(context.Background(), 64)
	var ae *APIError
	if !errors.As(err, &ae) {
		t.Fatalf("err %v is not an *APIError", err)
	}
	if ae.Status != http.StatusBadRequest || ae.Method != http.MethodPatch ||
		ae.Path != "/balloon" {
		t.Errorf("APIError %+v", ae)
	}
	if !strings.HasPrefix(ae.Body, `{"fault_message":"Device not activated yet.`) ||
		len(ae.Body) > maxErrorBody {
		t.Errorf("error body of %d bytes: %.80q", len(ae.Body), ae.Body)
	}
	if !strings.Contains(err.Error(), "400") {
		t.Errorf("error %q lacks the status", err)
	}
}

func TestAPIErrorQuotesTheBody(t *testing.T) {
	f, c := newFake(t)
	f.status = http.StatusInternalServerError
	f.body = "line one\nforged: log line\x1b[31m"
	err := c.Pause(context.Background())
	if err == nil || strings.ContainsAny(err.Error(), "\n\x1b") {
		t.Errorf("error %q carries raw control bytes from the VMM", err)
	}
}

func TestNoRedirect(t *testing.T) {
	f, c := newFake(t)
	f.status = http.StatusTemporaryRedirect
	f.header = map[string]string{"Location": "http://localhost/vm"}
	if err := c.Resume(context.Background()); err == nil {
		t.Error("a redirect counted as success")
	}
	if n := len(f.seen()); n != 1 {
		t.Errorf("%d requests, the client followed a redirect", n)
	}
}

func TestContextBoundsACall(t *testing.T) {
	f, c := newFake(t)
	f.block = make(chan struct{})
	defer close(f.block)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := c.Pause(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a hung VMM gave %v, want the deadline", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("the call took %v past its deadline", d)
	}
}

func TestEveryCallHasItsOwnDeadline(t *testing.T) {
	f, c := newFake(t)
	f.block = make(chan struct{})
	defer close(f.block)
	old := callWait
	t.Cleanup(func() { callWait = old })
	callWait = map[string]time.Duration{"": 50 * time.Millisecond,
		"/snapshot/load": 300 * time.Millisecond}
	ctx := context.Background()
	start := time.Now()
	if err := c.Resume(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a hung VMM under a context with no deadline gave %v, want the call's own", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("the call took %v, its own bound is 50ms", d)
	}
	start = time.Now()
	err := c.LoadSnapshot(ctx, LoadSpec{StatePath: "/vmstate", MemPath: "/mem"})
	if d := time.Since(start); !errors.Is(err, context.DeadlineExceeded) ||
		d < 250*time.Millisecond {
		t.Errorf("the load ended after %v with %v, want its own longer bound", d, err)
	}
	if got := deadlineOf("/snapshot/load"); got != 300*time.Millisecond {
		t.Errorf("the load's bound %v", got)
	}
}

func TestProductionDeadlines(t *testing.T) {
	for p, want := range map[string]time.Duration{"/vm": 5 * time.Second,
		"/balloon": 5 * time.Second, "/snapshot/load": 30 * time.Second,
		"/snapshot/create": 5 * time.Minute, "/actions": 5 * time.Second} {
		if got := deadlineOf(p); got != want {
			t.Errorf("%s is bounded at %v, want %v (R28)", p, got, want)
		}
	}
}

func TestEachCallDialsAfresh(t *testing.T) {
	f := &fake{status: http.StatusNoContent}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	var dials int
	var mu sync.Mutex
	c := newClient(func(ctx context.Context) (net.Conn, error) {
		mu.Lock()
		dials++
		mu.Unlock()
		var d net.Dialer
		return d.DialContext(ctx, "tcp", srv.Listener.Addr().String())
	})
	for range 3 {
		if err := c.Pause(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if dials != 3 {
		t.Errorf("%d dials for 3 calls, so a call skipped the peer check", dials)
	}
}

func TestDialErrorReachesTheCaller(t *testing.T) {
	sentinel := errors.New("peer is not the VMM")
	c := newClient(func(context.Context) (net.Conn, error) { return nil, sentinel })
	if err := c.Resume(context.Background()); !errors.Is(err, sentinel) {
		t.Errorf("err %v does not wrap the dial error", err)
	}
}
