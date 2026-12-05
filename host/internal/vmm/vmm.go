// Package vmm is the core's client of one jailed Firecracker's API (spec 3.3, 4.3)
// It reaches the API socket only through the jail's handle and checks the peer on every dial
package vmm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/jail"
)

// The guest's side of a slot, the same in every template and every clone (spec 3.7)
const (
	IfaceID   = "eth0"
	TapName   = "tap0"
	GuestMAC  = "06:00:AC:10:00:02"
	GuestAddr = "169.254.0.21"
	HostAddr  = "169.254.0.22"
	GuestCID  = 3
)

// BootArgs is the guest kernel's command line of R6, with no init_on_free so the balloon works
const BootArgs = "reboot=k panic=1 pci=off quiet loglevel=1 8250.nr_uarts=0 " +
	"clocksource=kvm-clock ipv6.disable=1 init=/sbin/bugnet-init " +
	"ip=" + GuestAddr + "::" + HostAddr + ":255.255.255.252::" + IfaceID + ":off"

// rootDriveID names the root drive, which a snapshot keeps and a restore reopens by its path
const rootDriveID = "rootfs"

// refillMs is every token bucket's refill time, R10 keeps it at one second
const refillMs = 1000

// maxErrorBody caps how much of a refusal's body an error keeps
const maxErrorBody = 512

// callWait bounds each call, 5 s, a load 30 s, a snapshot of up to 12 GiB of memory 5 min (R28)
var callWait = map[string]time.Duration{
	"":                 5 * time.Second,
	"/snapshot/load":   30 * time.Second,
	"/snapshot/create": 5 * time.Minute,
}

// deadlineOf is the bound of a call to path
func deadlineOf(path string) time.Duration {
	if d, ok := callWait[path]; ok {
		return d
	}
	return callWait[""]
}

// ifaceRE is the shape of an interface id, which becomes a path segment of the API
var ifaceRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Client calls one Firecracker's API, a fresh connection checked against the VMM's pid each time
type Client struct {
	http *http.Client
}

// LoadSpec is a restore from a File backend, left paused, its paths relative to the jail
type LoadSpec struct {
	StatePath, MemPath string
	ClockRealtime      bool
}

// RateLimits is one direction of a slot's network limits, 12_500_000 and 20_000 per second
type RateLimits struct {
	BytesPerSec, PacketsPerSec int64
}

// BootSpec is a cold boot of a template or a test VM, its paths relative to the jail
type BootSpec struct {
	KernelPath, RootPath string
	VCPUs, MemoryMiB     int
}

// APIError is a call Firecracker refused, Body its first bytes as sent
type APIError struct {
	Method, Path string
	Status       int
	Body         string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("vmm: %s %s answered %d %q", e.Method, e.Path, e.Status, e.Body)
}

// Dial gives the client of the Firecracker whose pid is pid, its API socket at the jail's root
func Dial(jailDir *os.File, pid int) *Client {
	return newClient(func(ctx context.Context) (net.Conn, error) {
		return jail.Connect(ctx, jailDir, jail.APISocket, pid)
	})
}

// newClient builds the client over dial, which the tests point at a stand-in API
func newClient(dial func(ctx context.Context) (net.Conn, error)) *Client {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dial(ctx)
		},
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 16 << 10,
	}
	return &Client{http: &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}

// RatesFor is the per-VM limit of the settings, the same each way
func RatesFor(n hostcfg.Network) RateLimits {
	return RateLimits{BytesPerSec: int64(n.VMMbit) * 1_000_000 / 8, PacketsPerSec: int64(n.VMPPS)}
}

// LoadSnapshot restores the snapshot from its files without resuming it
func (c *Client) LoadSnapshot(ctx context.Context, s LoadSpec) error {
	if err := jailPaths(s.StatePath, s.MemPath); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, "/snapshot/load", map[string]any{
		"snapshot_path":  s.StatePath,
		"mem_backend":    map[string]any{"backend_type": "File", "backend_path": s.MemPath},
		"resume_vm":      false,
		"clock_realtime": s.ClockRealtime,
	})
}

// SetNetLimits sets an interface's limits, rx what the guest receives and tx what it sends
func (c *Client) SetNetLimits(ctx context.Context, iface string, rx, tx RateLimits) error {
	if !ifaceRE.MatchString(iface) {
		return fmt.Errorf("vmm: interface id %q", iface)
	}
	for _, r := range []RateLimits{rx, tx} {
		if r.BytesPerSec <= 0 || r.PacketsPerSec <= 0 {
			return fmt.Errorf("vmm: limit %+v, a bucket of 0 would leave the VM unlimited", r)
		}
	}
	return c.do(ctx, http.MethodPatch, "/network-interfaces/"+iface, map[string]any{
		"iface_id":        iface,
		"rx_rate_limiter": limiter(rx),
		"tx_rate_limiter": limiter(tx),
	})
}

// limiter is a bandwidth and an ops bucket that each refill to a second's worth every second
func limiter(r RateLimits) map[string]any {
	return map[string]any{
		"bandwidth": map[string]any{"size": r.BytesPerSec, "refill_time": refillMs},
		"ops":       map[string]any{"size": r.PacketsPerSec, "refill_time": refillMs},
	}
}

// Resume runs a paused or freshly loaded VM
func (c *Client) Resume(ctx context.Context) error {
	return c.do(ctx, http.MethodPatch, "/vm", map[string]any{"state": "Resumed"})
}

// Pause stops the VM's vCPUs, its memory and devices kept
func (c *Client) Pause(ctx context.Context) error {
	return c.do(ctx, http.MethodPatch, "/vm", map[string]any{"state": "Paused"})
}

// SetBalloon sets the balloon's target size, 0 deflating it
func (c *Client) SetBalloon(ctx context.Context, mib int) error {
	if mib < 0 {
		return fmt.Errorf("vmm: balloon of %d MiB", mib)
	}
	return c.do(ctx, http.MethodPatch, "/balloon", map[string]any{"amount_mib": mib})
}

// Snapshot writes a full snapshot of a paused VM to two files in its jail
func (c *Client) Snapshot(ctx context.Context, statePath, memPath string) error {
	if err := jailPaths(statePath, memPath); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, "/snapshot/create", map[string]any{
		"snapshot_type": "Full",
		"snapshot_path": statePath,
		"mem_file_path": memPath,
	})
}

// ConfigureLogs points the VMM's log at level Warning and its metrics at two pipes in its jail
func (c *Client) ConfigureLogs(ctx context.Context, logFIFO, metricsFIFO string) error {
	if err := jailPaths(logFIFO, metricsFIFO); err != nil {
		return err
	}
	err := c.do(ctx, http.MethodPut, "/logger",
		map[string]any{"log_path": logFIFO, "level": "Warning"})
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, "/metrics", map[string]any{"metrics_path": metricsFIFO})
}

// Request is one PUT of a cold boot, its path and its JSON body
type Request struct {
	Path string
	Body map[string]any
}

// BootRequests are the PUTs of a cold boot as spec 4.3 and R6 say, the last one InstanceStart
func BootRequests(s BootSpec) ([]Request, error) {
	if err := jailPaths(s.KernelPath, s.RootPath); err != nil {
		return nil, err
	}
	if s.VCPUs < 1 || s.MemoryMiB < 1 {
		return nil, fmt.Errorf("vmm: boot of %d vCPU and %d MiB", s.VCPUs, s.MemoryMiB)
	}
	return []Request{
		{"/boot-source", map[string]any{"kernel_image_path": s.KernelPath, "boot_args": BootArgs}},
		{"/drives/" + rootDriveID, map[string]any{"drive_id": rootDriveID,
			"path_on_host": s.RootPath, "is_root_device": true, "is_read_only": false}},
		{"/machine-config", map[string]any{"vcpu_count": s.VCPUs, "mem_size_mib": s.MemoryMiB}},
		{"/balloon", map[string]any{"amount_mib": 0, "deflate_on_oom": true,
			"free_page_reporting": true}},
		{"/vsock", map[string]any{"guest_cid": GuestCID, "uds_path": "/" + jail.VsockSocket}},
		{"/network-interfaces/" + IfaceID, map[string]any{"iface_id": IfaceID,
			"host_dev_name": TapName, "guest_mac": GuestMAC}},
		{"/entropy", map[string]any{}},
		{"/actions", map[string]any{"action_type": "InstanceStart"}},
	}, nil
}

// Boot configures a cold VM with BootRequests and starts it
func (c *Client) Boot(ctx context.Context, s BootSpec) error {
	steps, err := BootRequests(s)
	if err != nil {
		return err
	}
	for _, st := range steps {
		if err := c.do(ctx, http.MethodPut, st.Path, st.Body); err != nil {
			return err
		}
	}
	return nil
}

// jailPaths refuses a path that is not absolute and clean, as the VMM reads each in its chroot
func jailPaths(paths ...string) error {
	for _, p := range paths {
		if !path.IsAbs(p) || path.Clean(p) != p || p == "/" || strings.ContainsRune(p, 0) {
			return fmt.Errorf("vmm: %q is not a clean absolute path in the jail", p)
		}
	}
	return nil
}

// do sends one call and wants a 2xx, a refusal keeps a capped copy of what the VMM said
func (c *Client) do(ctx context.Context, method, p string, body map[string]any) error {
	ctx, cancel := context.WithTimeout(ctx, deadlineOf(p))
	defer cancel()
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+p, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil && !errors.Is(err, cerr) {
			err = fmt.Errorf("%w: %w", cerr, err)
		}
		return fmt.Errorf("vmm: %s %s: %w", method, p, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 == 2 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	return &APIError{Method: method, Path: p, Status: resp.StatusCode, Body: string(msg)}
}
