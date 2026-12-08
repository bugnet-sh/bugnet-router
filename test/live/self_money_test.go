package live

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pelletier/go-toml/v2"

	routerv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/router/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/router/v1/routerv1connect"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/handle"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/wallet"
)

// The production CPU packages the self rows buy, which self prices on its own sizes
const (
	selfSmall     = "small-10m"
	selfMedium    = "medium-10m"
	selfLarge     = "large-10m"
	selfLargeMore = "large-10m-more"
)

// Decision 12.1 b's self prices, which the rows' numbers follow (spec 6.4)
const (
	selfVCPUHourMicros = 900
	selfGiBHourMicros  = 700
	selfMinOrderMicros = 1000
)

// SELF12's numbers under decision 12.1 b (spec 9.2)
const (
	// smallHourMicros is a small 60-minute window, 2 vCPU and 2 GiB for an hour
	smallHourMicros = 3200
	// largeHourMicros is a large 60-minute window, 4 vCPU and 8 GiB for an hour
	largeHourMicros = 9200
	// smallTenMicros is a small-10m, the least order over its 534 micros of time
	smallTenMicros = 1000
	// smallHourRefund is 57 unused minutes of a small 60-minute window
	smallHourRefund = 3040
	// largeHourRefund is 8 unused minutes of a large 60-minute window, rounded down
	largeHourRefund = 1226
)

// refundFloorMicros is the least refund Payments sends, a smaller one kept (spec 6.7)
const refundFloorMicros = 1000

// failedRefundWindow is the day wallets.failed_refunds_per_day counts in
const failedRefundWindow = 24 * time.Hour

// defaultSelfCredential is self.key_credential when the settings name none
const defaultSelfCredential = "self_client_key"

// selfDefaultCap is self.max_concurrent when the settings name none
const selfDefaultCap = 512

const (
	// selfHostRowsEnv says the server runs no production VM and host.toml raises its caps
	selfHostRowsEnv = "BUGNET_SELF_HOST_ROWS"
	// hostSSHEnv holds the ssh arguments that reach the server's admin account
	hostSSHEnv = "BUGNET_HOST_SSH"
	// hostctl is the shipped control tool, which no PATH on the server holds
	hostctl = "/opt/bugnet/host/current/bugnet-hostctl"
)

const (
	// selfFillMax bounds SELF7's fill, past the 512 VMs the daemon counts at most
	selfFillMax = 1000
	// selfFillBatch is how many of SELF7's starts go at once, two a second being self's rate
	selfFillBatch = 2
	// selfReading is three of the adapter's Host readings, five seconds apart
	selfReading = 15 * time.Second
	// selfSettle outlasts a new VM's start charge, held until it first pauses or 73 s pass
	selfSettle = 90*time.Second + selfReading
	// selfFillMinutes is each fill start's window, so no sandbox's deadline ends it mid-fill
	selfFillMinutes = "60"
	// selfReclaimMax bounds SELF22's large sandboxes, 256 GiB of memory
	selfReclaimMax = 32
	// selfTouchWait bounds one sandbox's memory touch and the router noticing a reclaim
	selfTouchWait = 4 * time.Minute
	// selfRebootWait bounds the server's reboot until its daemon answers again
	selfRebootWait = 20 * time.Minute
	// selfOutage is how long SELF12's router hears nothing after its sandboxes died
	selfOutage = 10 * time.Minute
	// selfEventWait bounds the wait for an end's placement.terminated event
	selfEventWait = 5 * time.Minute
)

// touchScript writes all but 128 MiB of the guest's free memory and marks /tmp/bugnet-held
const touchScript = `n=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)
exec python3 -c '
import pathlib, sys, time
held = b"\x01" * ((int(sys.argv[1]) - 131072) * 1024)
pathlib.Path("/tmp/bugnet-held").write_text(str(len(held)))
time.sleep(86400)
' "$n"`

func init() {
	controlRows = append(controlRows,
		row{id: "SELF7", providers: []string{"self"}, settings: selfPrices, run: rowSELF7},
		row{id: "SELF12", providers: []string{"self"}, settings: selfPrices, run: rowSELF12},
		row{id: "SELF22", providers: []string{"self"}, settings: selfPrices, run: rowSELF22},
	)
}

/* self in the stack */

// selfSettings checks [self] names a daemon, adds production's CPU packages and links the key
func (s *stack) selfSettings(t *testing.T, m map[string]any) {
	t.Helper()
	self := table(m, "self")
	if addr, _ := self["addr"].(string); addr == "" {
		t.Fatal("live: config/dev.toml has no [self] addr, so a self stack has no daemon, its " +
			"dev identity's settings belong there")
	}
	// The rows load these settings from test/live too, so the files are named from the checkout
	for _, k := range []string{"ca_file", "cert_file", "cert_dir"} {
		if v, _ := self[k].(string); v != "" && !filepath.IsAbs(v) {
			self[k] = filepath.Join(s.root, v)
		}
	}
	dev, _ := m["packages_file"].(string)
	m["packages_file"] = s.selfPackages(t, dev)
	s.selfChannel(t, m)
	name, _ := self["key_credential"].(string)
	name = cmp.Or(name, defaultSelfCredential)
	dir := filepath.Join(s.dir, "credentials")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(selfCredential(t, name), filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
}

// selfChannel sets images.channel to the one self's templates were built on, which the saga checks
func (s *stack) selfChannel(t *testing.T, m map[string]any) {
	t.Helper()
	version, _ := table(table(m, "images"), "self")["version"].(string)
	raw, err := os.ReadFile(selfRecord(t, s.root, version))
	if err != nil {
		t.Fatal(err)
	}
	var rec buildRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	table(m, "images")["channel"] = rec.Channel
}

// selfCredential is the dev client key's path under $CREDENTIALS_DIRECTORY, as systemd gives it
func selfCredential(t *testing.T, name string) string {
	t.Helper()
	dir := os.Getenv("CREDENTIALS_DIRECTORY")
	if dir == "" {
		t.Fatalf("live: self reads its dev client key under $CREDENTIALS_DIRECTORY, set it to the "+
			"folder holding the key as %q, the name self.key_credential gives", name)
	}
	path, err := filepath.Abs(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("live: $CREDENTIALS_DIRECTORY holds no file %q for self's dev client key", name)
	}
	return path
}

// selfPackages writes the dev catalog with production's CPU packages added and answers its path
func (s *stack) selfPackages(t *testing.T, devFile string) string {
	t.Helper()
	read := func(path string) map[string]any {
		if !filepath.IsAbs(path) {
			path = filepath.Join(s.root, path)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("live: %v", err)
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			t.Fatalf("live: %s: %v", path, err)
		}
		return m
	}
	dev := read(devFile)
	pkgs, _ := dev["packages"].([]any)
	have := map[string]bool{}
	for _, p := range pkgs {
		if m, ok := p.(map[string]any); ok {
			have[fmt.Sprint(m["id"])] = true
		}
	}
	prod := read(filepath.Join("config", "packages.json"))
	extra, _ := prod["packages"].([]any)
	for _, p := range extra {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		res, _ := m["resources"].(map[string]any)
		if !have[fmt.Sprint(m["id"])] && fmt.Sprint(res["gpu_count"]) == "0" {
			pkgs = append(pkgs, m)
		}
	}
	dev["packages"] = pkgs
	out, err := json.MarshalIndent(dev, "", "\t")
	if err != nil {
		t.Fatal(err)
	}
	return s.write(t, "self-packages.json", out)
}

// selfPrices sets [self] to decision 12.1 b's prices, whatever config/dev.toml holds
func selfPrices(provider string, m map[string]any) {
	if provider != "self" {
		return
	}
	self := table(m, "self")
	self["vcpu_hour_price_micros"] = int64(selfVCPUHourMicros)
	self["gib_hour_price_micros"] = int64(selfGiBHourMicros)
	self["min_order_micros"] = int64(selfMinOrderMicros)
}

/* The rows */

// needHostRows fails a row that fills, reboots or exhausts the server unless the run says it may
func needHostRows(t *testing.T) {
	t.Helper()
	if os.Getenv(selfHostRowsEnv) != "1" {
		t.Fatalf("live: %s fills, reboots or exhausts the server, so it runs only with %s=1, "+
			"which says no production VM is live and host.toml raises the dev-client cap and "+
			"the start line (spec 9)", t.Name(), selfHostRowsEnv)
	}
}

// rowSELF7 is SELF7's quote half, idle sandboxes filling self until its quotes read unavailable
func rowSELF7(t *testing.T, s *stack) {
	needHostRows(t)
	c := s.quoter()
	sizes := []string{selfSmall, selfMedium, selfLarge}
	roomSteady(t, c, selfLarge, selfRebootWait)
	for _, pkg := range sizes {
		if ok, why := quoted(t, c, pkg); !ok {
			t.Fatalf("live: %s is unavailable before the fill (%s), so the server is not empty",
				pkg, why)
		}
	}
	var made []string
	t.Cleanup(func() { s.stopAll(t, made) })
	up, refusedInARow := 0, 0
	for !noRoom(t, c, selfSmall) {
		if up >= selfFillMax {
			t.Fatalf("live: self still quotes %s with %d idle sandboxes up", selfSmall, up)
		}
		handles, ready, refusals := s.startIdle(t, selfFillBatch)
		made = append(made, handles...)
		if up += ready; ready > 0 {
			refusedInARow = 0
			continue
		}
		if refusedInARow++; refusedInARow == 3 {
			t.Fatalf("live: with %d sandboxes up, starts are refused while the quote finds room, "+
				"held by the dev-client cap of host.toml or a wallet limit: %q", up, refusals)
		}
	}
	t.Logf("SELF7: self quoted no room once %d idle %s sandboxes were up", up, selfSmall)
	s.logLimits(t)
	if most := s.selfCap(t); up >= most {
		t.Errorf("live: the router's self.max_concurrent of %d closed self, not the start line",
			most)
	}
	for _, pkg := range sizes {
		if ok, _ := quoted(t, c, pkg); ok {
			t.Errorf("live: %s still quotes self as available past its start line", pkg)
		}
	}
	// A start sent anyway finds no server, so no sandbox comes up
	out, stderr, err := s.devTry(t, "create", "--package", selfSmall, "--minutes", selfFillMinutes)
	if h := kv(out)["handle"]; h != "" {
		made = append(made, h)
	}
	if err == nil {
		t.Errorf("live: a start past the start line came up ready: %s", out)
	}
	t.Logf("SELF7: a start past the start line answered %v %s", err, strings.TrimSpace(stderr))
	s.stopAll(t, made)
	made = nil
	waitQuoted(t, c, selfSmall, 2*time.Minute)
}

// rowSELF12 is SELF12's money half, a reboot under three sandboxes of one payer refunded as outages
func rowSELF12(t *testing.T, s *stack) {
	needHostRows(t)
	ip := hostClient(t)
	st, pool := s.db(t)
	roomSteady(t, s.quoter(), selfLarge, selfRebootWait)
	payer := newPayer(t)
	since := time.Now().Add(-failedRefundWindow)
	hs := []string{
		s.paidStart(t, selfSmall, 60, payer),
		s.paidStart(t, selfLarge, 60, payer),
		s.paidStart(t, selfSmall, 0, payer),
	}
	ps := make([]store.Placement, len(hs))
	for i, h := range hs {
		ps[i] = placementOf(t, st, h)
	}
	wantStart(t, st, ps[0], smallHourMicros, 3600)
	wantStart(t, st, ps[1], largeHourMicros, 3600)
	wantStart(t, st, ps[2], smallTenMicros, 600)
	failed, strikes := walletCounts(t, st, payer, since)
	// The router hears of the reboot only once its worker is back, as after a long outage
	start := s.stopWorker(t)
	t.Cleanup(start)
	boot := strings.TrimSpace(mustHost(t, "cat /proc/sys/kernel/random/boot_id"))
	rebootAt := time.Now()
	// a timer reboots, so the call returns before the host goes down
	reboot := "sudo -n systemd-run --on-active=2 /usr/bin/systemctl reboot"
	if out, err := onHost(t, reboot); err != nil {
		t.Logf("SELF12: the reboot command answered %v %s", err, strings.TrimSpace(out))
	}
	allowAgain(t, boot, ip)
	prov := liveAdapter(t, "self")
	if c, ok := prov.(io.Closer); ok {
		defer func() { _ = c.Close() }()
	}
	died := make([]time.Time, len(ps))
	for i, p := range ps {
		died[i] = goneAfterReboot(t, prov, *p.ProviderRef).Since.UTC().Truncate(time.Microsecond)
		t.Logf("SELF12: %s reads gone with host_reboot, ended %s after the reboot command",
			p.PackageID, died[i].Sub(rebootAt).Round(time.Second))
	}
	// Ready 3 minutes before the reboot, the large one 52, each with its paid time
	shifts := []struct{ before, left time.Duration }{
		{3 * time.Minute, 57 * time.Minute}, {52 * time.Minute, 8 * time.Minute},
		{3 * time.Minute, 7 * time.Minute},
	}
	for i, p := range ps {
		tag, err := pool.Exec(t.Context(), `update placements set ready_at = $2, deadline = $3
			where id = $1 and state = 'ready'`, p.ID, died[i].Add(-shifts[i].before),
			died[i].Add(shifts[i].left))
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("live: moving %s's paid time: %v, %d rows, want one ready placement",
				p.PackageID, err, tag.RowsAffected())
		}
	}
	// The large window's deadline passes while the router hears nothing, 10 minutes in all
	time.Sleep(time.Until(slices.MaxFunc(died, time.Time.Compare).Add(selfOutage)))
	start()
	evs := make([]saga.Event, len(ps))
	for i, p := range ps {
		evs[i] = terminatedEvent(t, pool, p.ID, selfEventWait)
		wantOutage(t, st, evs[i], p.ID, died[i], "host_reboot", false)
	}
	wantRefunds(t, evs[0], []saga.Refund{{OrderID: ps[0].OrderID, RefundMicros: smallHourRefund}},
		57*60)
	wantRefunds(t, evs[1], []saga.Refund{{OrderID: ps[1].OrderID, RefundMicros: largeHourRefund}},
		8*60)
	// The small-10m's share is under Payments' floor, so Payments sends it nothing
	if total := refunded(evs[2]); total >= refundFloorMicros {
		t.Errorf("live: the small-10m lost to the reboot refunds %d micros, want under %d",
			total, refundFloorMicros)
	}
	if f, k := walletCounts(t, st, payer, since); f != failed || k != strikes {
		t.Errorf("live: the payer's capped refunds and strikes went from %d and %d to %d and %d, "+
			"want them unchanged", failed, strikes, f, k)
	}
	// Later rows start on the server again once its templates are back
	waitQuoted(t, s.quoter(), selfSmall, selfRebootWait)
}

// rowSELF22 is SELF22's money half, the sandbox a memory reclaim ends refunded in full
func rowSELF22(t *testing.T, s *stack) {
	needHostRows(t)
	st, pool := s.db(t)
	roomSteady(t, s.quoter(), selfLarge, selfRebootWait)
	since := time.Now().Add(-failedRefundWindow)
	var runs []touched
	ended := uuid.Nil
	for ended == uuid.Nil {
		if len(runs) == selfReclaimMax {
			t.Fatalf("live: %d large sandboxes hold all their memory and none was reclaimed, so "+
				"host.toml's start line is not raised for the row (spec 9)", len(runs))
		}
		payer := newPayer(t)
		h := s.paidStart(t, selfLarge, 0, payer)
		// A second order, so the full refund covers more than the start
		s.dev(t, "extend", "--handle", h, "--package", selfLargeMore)
		runs = append(runs, touched{h: h, payer: payer, id: placementOf(t, st, h).ID,
			done: s.runBackground(t, h, touchScript)})
		ended = s.waitHeld(t, pool, runs)
	}
	t.Logf("SELF22: the server reclaimed a sandbox with %d large ones up", len(runs))
	i := slices.IndexFunc(runs, func(r touched) bool { return r.id == ended })
	if i != len(runs)-1 {
		t.Errorf("live: sandbox %d of %d was reclaimed, want the newest", i+1, len(runs))
	}
	ev := terminatedEvent(t, pool, ended, selfEventWait)
	wantOutage(t, st, ev, ended, time.Time{}, "memory_reclaim", true)
	orders, err := st.OrdersNewestFirst(t.Context(), ended)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 2 {
		t.Errorf("live: the reclaimed placement has %d orders, want its start and its extension",
			len(orders))
	}
	want := []saga.Refund{}
	for _, o := range orders {
		want = append(want, saga.Refund{OrderID: o.ID, RefundMicros: o.AmountMicros + o.FeeMicros})
	}
	if !reflect.DeepEqual(ev.Refunds, want) {
		t.Errorf("live: the reclaim refunds %+v, want every order in full %+v", ev.Refunds, want)
	}
	if f, k := walletCounts(t, st, runs[i].payer, since); f != 0 || k != 0 {
		t.Errorf("live: the reclaimed payer has %d capped refunds and %d strikes, want none",
			f, k)
	}
	for _, r := range runs {
		if r.id == ended {
			continue
		}
		if p, err := st.PlacementByID(t.Context(), r.id); err != nil ||
			p.State != store.PlacementReady {
			t.Errorf("live: an older sandbox reads %q (%v), want it ready", p.State, err)
		}
	}
}

// touched is one of SELF22's sandboxes with its payer and its memory toucher's exec
type touched struct {
	h, payer string
	id       uuid.UUID
	done     <-chan error
}

// waitHeld answers uuid.Nil once the newest sandbox holds its memory, or the first one ended
func (s *stack) waitHeld(t *testing.T, pool *pgxpool.Pool, runs []touched) uuid.UUID {
	t.Helper()
	ids := make([]string, 0, len(runs))
	for _, r := range runs {
		ids = append(ids, r.id.String())
	}
	newest := runs[len(runs)-1]
	var exited error
	deadline := time.Now().Add(selfTouchWait)
	for {
		var id uuid.UUID
		err := pool.QueryRow(t.Context(), `select id from placements
			where id::text = any($1) and state <> $2 order by created_at desc limit 1`, ids,
			store.PlacementReady).Scan(&id)
		if err == nil {
			return id
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("live: reading the sandboxes' states: %v", err)
		}
		select {
		case err := <-newest.done:
			exited = cmp.Or(err, errors.New("it exited 0"))
		default:
		}
		if exited == nil {
			out, _, _ := s.devTry(t, "exec", "--handle", newest.h, "--", "sh", "-c",
				"test -f /tmp/bugnet-held && echo held")
			if strings.TrimSpace(out) == "held" {
				return uuid.Nil
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: the newest sandbox neither held its memory nor ended within %s, its "+
				"toucher ending with %v", selfTouchWait, exited)
		}
		time.Sleep(3 * time.Second)
	}
}

/* Stack helpers */

// db opens the stack's store and its pool
func (s *stack) db(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	cfg, err := config.Load(s.settings, s.lookup)
	if err != nil {
		t.Fatal(err)
	}
	pool := s.pg(t)
	return store.New(pool, store.WithRefSealer(cfg.DataPlaneKeys)), pool
}

// placementOf reads the placement of handle h
func placementOf(t *testing.T, st *store.Store, h string) store.Placement {
	t.Helper()
	sha, err := handle.Hash(h)
	if err != nil {
		t.Fatal(err)
	}
	p, err := st.PlacementByHandle(t.Context(), sha)
	if err != nil || p.ProviderRef == nil {
		t.Fatalf("live: the placement of %s: %v", h, err)
	}
	return p
}

// paidStart starts pkg for minutes, its own when 0, paid by payer, and answers its handle
func (s *stack) paidStart(t *testing.T, pkg string, minutes int, payer string) string {
	t.Helper()
	args := []string{"create", "--package", pkg, "--payer", payer}
	if minutes > 0 {
		args = append(args, "--minutes", strconv.Itoa(minutes))
	}
	h := kv(s.dev(t, args...))["handle"]
	if h == "" {
		t.Fatal("live: bugnet-dev create printed no handle")
	}
	// A placement the row saw end answers its stop with a refusal
	t.Cleanup(func() { _, _, _ = s.devTry(t, "stop", "--handle", h) })
	return h
}

// startIdle starts n small sandboxes for an hour at once, answering handles, ready count, refusals
func (s *stack) startIdle(t *testing.T, n int) ([]string, int, []string) {
	t.Helper()
	var mu sync.Mutex
	var handles, refusals []string
	ready := 0
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			out, stderr, err := s.devTry(t, "create", "--package", selfSmall, "--minutes",
				selfFillMinutes)
			got := kv(out)
			mu.Lock()
			defer mu.Unlock()
			if got["handle"] != "" {
				handles = append(handles, got["handle"])
			}
			if err == nil && got["state"] == "ready" {
				ready++
				return
			}
			refusals = append(refusals, strings.TrimSpace(stderr))
		})
	}
	wg.Wait()
	return handles, ready, refusals
}

// stopAll stops every handle, eight at a time, a placement already ended included
func (s *stack) stopAll(t *testing.T, handles []string) {
	t.Helper()
	slots := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, h := range handles {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			_, _, _ = s.devTry(t, "stop", "--handle", h)
		})
	}
	wg.Wait()
}

// logLimits logs the daemon's count and cap, failing when the cap and not the start line closed
func (s *stack) logLimits(t *testing.T) {
	t.Helper()
	p := liveAdapter(t, "self")
	if c, ok := p.(io.Closer); ok {
		defer func() { _ = c.Close() }()
	}
	r, ok := p.(provider.LimitsReader)
	if !ok {
		t.Fatal("live: self reads no limits")
	}
	got, err := r.ReadLimits(t.Context())
	if err != nil {
		t.Fatalf("live: ReadLimits: %v", err)
	}
	t.Logf("SELF7: the daemon counts %d VMs of %d", got.Active, got.MaxConcurrent)
	if got.MaxConcurrent > 0 && got.Active >= got.MaxConcurrent {
		t.Errorf("live: the count cap of %d closed self, not the start line, so host.toml's "+
			"dev-client max_vms is not raised for the row", got.MaxConcurrent)
	}
}

// selfCap is self.max_concurrent of the stack's settings, the router's own count cap
func (s *stack) selfCap(t *testing.T) int {
	t.Helper()
	raw, err := os.ReadFile(s.settings)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]any{}
	if err := toml.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if n, ok := table(m, "self")["max_concurrent"].(int64); ok {
		return int(n)
	}
	return selfDefaultCap
}

// quoted answers whether pkg's quote finds room now, and why not when it does not
func quoted(
	t *testing.T, c routerv1connect.SandboxRouterServiceClient, pkg string,
) (bool, string) {
	t.Helper()
	res, err := c.PricePackage(t.Context(), connect.NewRequest(&routerv1.PricePackageRequest{
		PackageId: pkg,
	}))
	if err != nil {
		t.Fatalf("live: quote %s: %v", pkg, err)
	}
	o := res.Msg.GetOption()
	return o.GetAvailable(), o.GetUnavailableReason()
}

// noRoom reports whether pkg's quote reads unavailable until the newest starts' charges settle
func noRoom(t *testing.T, c routerv1connect.SandboxRouterServiceClient, pkg string) bool {
	t.Helper()
	end := time.Now().Add(selfSettle)
	for {
		if ok, _ := quoted(t, c, pkg); ok {
			return false
		}
		if time.Now().After(end) {
			return true
		}
		time.Sleep(time.Second)
	}
}

// roomSteady waits up to wait for pkg's quote to find room through three Host readings
func roomSteady(
	t *testing.T, c routerv1connect.SandboxRouterServiceClient, pkg string, wait time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(wait)
	var since time.Time
	for {
		ok, why := quoted(t, c, pkg)
		switch {
		case !ok:
			since = time.Time{}
		case since.IsZero():
			since = time.Now()
		case time.Since(since) >= selfReading:
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: %s found no steady room on self within %s (%s)", pkg, wait, why)
		}
		time.Sleep(time.Second)
	}
}

// waitQuoted waits up to wait for pkg's quote to find room on self again
func waitQuoted(
	t *testing.T, c routerv1connect.SandboxRouterServiceClient, pkg string, wait time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		ok, why := quoted(t, c, pkg)
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: %s still quotes no room after %s (%s)", pkg, wait, why)
		}
		time.Sleep(5 * time.Second)
	}
}

/* Money */

// wantStart checks the placement's start order paid amount micros for seconds of time
func wantStart(t *testing.T, st *store.Store, p store.Placement, amount, seconds int64) {
	t.Helper()
	orders, err := st.OrdersNewestFirst(t.Context(), p.ID)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(orders, func(o store.Order) bool { return o.ID == p.OrderID })
	if i < 0 {
		t.Fatalf("live: %s has no start order %s", p.PackageID, p.OrderID)
	}
	if o := orders[i]; o.AmountMicros+o.FeeMicros != amount || o.SecondsBought != seconds {
		t.Fatalf("live: %s's start paid %d micros for %d s, want %d for %d under decision "+
			"12.1 b", p.PackageID, o.AmountMicros+o.FeeMicros, o.SecondsBought, amount, seconds)
	}
}

// terminatedEvent waits up to wait for the placement.terminated event of id in the outbox
func terminatedEvent(
	t *testing.T, pool *pgxpool.Pool, id uuid.UUID, wait time.Duration,
) saga.Event {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		var raw []byte
		err := pool.QueryRow(t.Context(), `select payload from outbox
			where event_type = $1 and payload->>'placement_id' = $2
			order by created_at desc limit 1`, saga.EventTerminated, id.String()).Scan(&raw)
		if err == nil {
			var ev saga.Event
			if err := json.Unmarshal(raw, &ev); err != nil {
				t.Fatalf("live: placement.terminated of %s: %v", id, err)
			}
			return ev
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("live: reading the outbox: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: no placement.terminated for %s within %s", id, wait)
		}
		time.Sleep(2 * time.Second)
	}
}

// wantOutage checks a refundable outage end for reason, dated died unless died is zero
func wantOutage(
	t *testing.T, st *store.Store, ev saga.Event, id uuid.UUID, died time.Time, reason string,
	full bool,
) {
	t.Helper()
	if ev.Reason != saga.ReasonProviderFailed || !ev.Refundable {
		t.Errorf("live: %s ended %q with refundable %t, want a refundable provider_failed", id,
			ev.Reason, ev.Refundable)
	}
	p, err := st.PlacementByID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		KillReason string `json:"kill_reason"`
	}
	err = json.Unmarshal(p.EndEvidence, &evidence)
	if err != nil || evidence.KillReason != reason {
		t.Errorf("live: %s's end evidence %s names no %s", id, p.EndEvidence, reason)
	}
	if !died.IsZero() && (p.DiedAt == nil || !p.DiedAt.Equal(died)) {
		t.Errorf("live: %s died at %v by the router, want the daemon's %v", id, p.DiedAt, died)
	}
	if p.FullRefund != full {
		t.Errorf("live: %s has full_refund %t, want %t", id, p.FullRefund, full)
	}
}

// wantRefunds checks an end's refunds and unused seconds
func wantRefunds(t *testing.T, ev saga.Event, want []saga.Refund, unused int64) {
	t.Helper()
	if !reflect.DeepEqual(ev.Refunds, want) {
		t.Errorf("live: %s refunds %+v, want %+v", ev.PlacementID, ev.Refunds, want)
	}
	if ev.UnusedSeconds == nil || *ev.UnusedSeconds != unused {
		t.Errorf("live: %s left %v unused seconds, want %d", ev.PlacementID, ev.UnusedSeconds,
			unused)
	}
}

// refunded sums an end's refunds
func refunded(ev saga.Event) int64 {
	var n int64
	for _, r := range ev.Refunds {
		n += r.RefundMicros
	}
	return n
}

// walletCounts are the payer's refunds counted against the daily cap and its strikes since then
func walletCounts(t *testing.T, st *store.Store, payer string, since time.Time) (int, int) {
	t.Helper()
	failed, err := st.FailedRefunds(t.Context(), payer, since)
	if err != nil {
		t.Fatal(err)
	}
	w, err := st.Wallet(t.Context(), payer, since)
	if errors.Is(err, store.ErrNotFound) {
		return failed, 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return failed, w.Strikes
}

// newPayer is a random canonical base58 Solana address
func newPayer(t *testing.T) string {
	t.Helper()
	const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	// A leading zero byte would need a leading 1, so the first byte is never zero
	b[0] |= 1
	n, mod, base := new(big.Int).SetBytes(b), new(big.Int), big.NewInt(58)
	var out []byte
	for n.Sign() > 0 {
		n.DivMod(n, base, mod)
		out = append(out, alphabet[mod.Int64()])
	}
	slices.Reverse(out)
	addr, err := wallet.ParseSolana(string(out))
	if err != nil {
		t.Fatalf("live: %s is no Solana address: %v", out, err)
	}
	return addr
}

/* The server over admin SSH */

// hostSSHArgs are the ssh arguments hostSSHEnv holds, a leading ssh word dropped
func hostSSHArgs(v string) []string {
	args := strings.Fields(v)
	if len(args) > 0 && args[0] == "ssh" {
		args = args[1:]
	}
	return args
}

// onHost runs command on the server's admin account and answers its output
func onHost(t *testing.T, command string) (string, error) {
	t.Helper()
	args := hostSSHArgs(os.Getenv(hostSSHEnv))
	if len(args) == 0 {
		t.Fatalf("live: %s is not set, so %s cannot reach the server, set it to ssh's "+
			"arguments for the admin account such as -i KEY USER@HOST", hostSSHEnv, t.Name())
	}
	argv := append([]string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=10"}, args...)
	out, err := exec.Command("ssh", append(argv, command)...).CombinedOutput()
	return string(out), err
}

// mustHost is onHost failing the test on an error
func mustHost(t *testing.T, command string) string {
	t.Helper()
	out, err := onHost(t, command)
	if err != nil {
		t.Fatalf("live: %q on the server: %v %s", command, err, out)
	}
	return out
}

// hostClient is the IPv4 address the server sees this machine at, which dev_sources holds
func hostClient(t *testing.T) string {
	t.Helper()
	fields := strings.Fields(mustHost(t, "echo $SSH_CLIENT"))
	if len(fields) == 0 {
		t.Fatal("live: the server's admin shell printed no SSH_CLIENT")
	}
	a, err := netip.ParseAddr(fields[0])
	if err != nil || !a.Unmap().Is4() {
		t.Fatalf("live: the server sees this machine at %q, want an IPv4 address", fields[0])
	}
	return a.Unmap().String()
}

// allowAgain waits for a boot other than boot and gives ip back its dev_sources entry
func allowAgain(t *testing.T, boot, ip string) {
	t.Helper()
	deadline := time.Now().Add(selfRebootWait)
	for {
		out, err := onHost(t, "cat /proc/sys/kernel/random/boot_id")
		if err == nil && strings.TrimSpace(out) != boot {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: the server did not come back on a new boot within %s", selfRebootWait)
		}
		time.Sleep(10 * time.Second)
	}
	for {
		out, err := onHost(t, "sudo -n "+hostctl+" allow "+ip+" --for 4h")
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: bugnet-hostctl allow after the reboot: %v %s", err, out)
		}
		time.Sleep(10 * time.Second)
	}
}

// goneAfterReboot reads a sandbox until the daemon answers it gone with host_reboot
func goneAfterReboot(t *testing.T, p provider.Provider, ref provider.Ref) provider.Status {
	t.Helper()
	deadline := time.Now().Add(selfRebootWait)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		st, err := p.Inspect(ctx, ref)
		cancel()
		if err == nil && st.State == provider.StateGone {
			if st.KillReason != "host_reboot" || st.Since.IsZero() {
				t.Fatalf("live: %s reads gone with %q at %v, want host_reboot and its time",
					ref.ID, st.KillReason, st.Since)
			}
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("live: %s reads %q (%v) %s after the reboot, want gone", ref.ID, st.State,
				err, selfRebootWait)
		}
		time.Sleep(5 * time.Second)
	}
}

/* Without a provider */

func TestSelfMoneyNumbers(t *testing.T) {
	hour := func(vcpu, gib int64) int64 { return vcpu*selfVCPUHourMicros + gib*selfGiBHourMicros }
	eq(t, hour(2, 2), int64(smallHourMicros))
	eq(t, hour(4, 8), int64(largeHourMicros))
	eq(t, max((hour(2, 2)+5)/6, selfMinOrderMicros), int64(smallTenMicros))
	// The saga prices a refund as paid x unused / bought, rounded down once
	eq(t, int64(smallHourMicros)*57*60/3600, int64(smallHourRefund))
	eq(t, int64(largeHourMicros)*8*60/3600, int64(largeHourRefund))
	eq(t, int64(smallTenMicros)*7*60/600 < refundFloorMicros, true)
}

func TestSelfPackages(t *testing.T) {
	s := &stack{root: repo(t), dir: t.TempDir()}
	c, err := catalog.Load(s.selfPackages(t, filepath.Join("config", "dev-packages.json")))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"dev-small-10m", "dev-xfer-30m", selfSmall, selfMedium, selfLarge,
		selfLargeMore, "gpu-t4-10m"} {
		if _, ok := c.Get(id); !ok {
			t.Errorf("the self catalog lacks %s", id)
		}
	}
	small, _ := c.Get(selfSmall)
	if _, ok := small.Window(60); !ok {
		t.Error("the self catalog sells no 60-minute window of small-10m")
	}
	prod, err := catalog.Load(filepath.Join(repo(t), "config", "packages.json"))
	if err != nil {
		t.Fatal(err)
	}
	// Every production CPU package is sold, with production's own resources
	for _, id := range []string{"xlarge-10m", "xlarge-10m-more", "medium-10m-more"} {
		want, _ := prod.Get(id)
		got, ok := c.Get(id)
		eq(t, ok, true)
		eq(t, got.Resources, want.Resources)
	}
}

func TestSelfPricesTweak(t *testing.T) {
	m := map[string]any{}
	selfPrices("e2b", m)
	eq(t, len(m), 0)
	selfPrices("self", m)
	eq(t, table(m, "self")["vcpu_hour_price_micros"], any(int64(900)))
	eq(t, table(m, "self")["gib_hour_price_micros"], any(int64(700)))
	eq(t, table(m, "self")["min_order_micros"], any(int64(1000)))
	for _, r := range controlRows {
		if strings.HasPrefix(r.id, "SELF") {
			eq(t, r.providers, []string{"self"})
			eq(t, r.settings != nil, true)
		}
	}
}

func TestHostSSHArgs(t *testing.T) {
	want := []string{"-i", "/k", "bugnet@203.0.113.7"}
	eq(t, hostSSHArgs("-i /k bugnet@203.0.113.7"), want)
	eq(t, hostSSHArgs(" ssh -i /k  bugnet@203.0.113.7 "), want)
	eq(t, len(hostSSHArgs("")), 0)
}

func TestNewPayer(t *testing.T) {
	seen := map[string]bool{}
	for range 50 {
		p := newPayer(t)
		eq(t, seen[p], false)
		seen[p] = true
	}
}

func TestLiveTestSelfNeedsCredentials(t *testing.T) {
	script := filepath.Join(repo(t), "scripts", "live-test.sh")
	cmd := exec.Command("bash", script, "--suite", "control", "--provider", "self")
	cmd.Env = withoutEnv("CREDENTIALS_DIRECTORY")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "CREDENTIALS_DIRECTORY") {
		t.Fatalf("live-test.sh self without credentials answered %v %s", err, out)
	}
	out, err = exec.Command("bash", script, "--provider").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "--provider needs a value") {
		t.Fatalf("live-test.sh --provider alone answered %v %s", err, out)
	}
	out, err = exec.Command("bash", script, "nope").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "lium or self") {
		t.Fatalf("live-test.sh nope answered %v %s", err, out)
	}
}

// withoutEnv is the test's environment without the variable name
func withoutEnv(name string) []string {
	return slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return strings.HasPrefix(kv, name+"=")
	})
}
