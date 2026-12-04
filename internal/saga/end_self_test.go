package saga_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/pricing"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/wallets"
)

// deadlineCheck is the saga's check of a placement its deadline ends
type deadlineCheck = func(context.Context, store.Placement) (saga.End, bool, error)

// selfEnv is endEnv with a correlated maximum no test reaches and the deadline check given
func selfEnv(t *testing.T, clk *clock, prov provider.Provider, check deadlineCheck) *env {
	t.Helper()
	if prov == nil {
		prov = newLocal(t, local.Options{Name: "a"})
	}
	return newEnvWith(t, func(d *saga.Deps) {
		d.Wallets = config.Wallets{UsePayer: true, FacilitatorAddresses: []string{facilitator}}
		d.Abuse.CorrelatedMax = 100
		if clk != nil {
			d.Now = clk.Now
		}
		d.DeadlineCheck = check
	}, prov)
}

// selfWindow starts a 60-minute window paid by payer, its order repriced to amount for the hour
func (e *env) selfWindow(t *testing.T, order, payer string, amount int64) store.Placement {
	t.Helper()
	c := windowFor(smallPkg, order, 6*smallPrice, 60)
	c.Payer, c.FeePayer = payer, facilitator
	p, _ := e.startReady(t, c)
	e.priceOrder(t, order, amount)
	eq(t, p.Deadline.Sub(*p.ReadyAt), time.Hour)
	return p
}

// priceOrder sets what an order paid, with no fee
func (e *env) priceOrder(t *testing.T, order string, amount int64) {
	t.Helper()
	_, err := e.pool.Exec(t.Context(),
		`update orders set amount_micros = $2, fee_micros = 0 where order_id = $1`, order, amount)
	if err != nil {
		t.Fatal(err)
	}
}

// outageAt is the end the self rows give a VM its host lost at died
func outageAt(died time.Time) saga.End {
	return saga.End{
		Reason: saga.ReasonProviderFailed, Actor: wallets.ActorRouter, Outage: true, DiedAt: died,
		Evidence: json.RawMessage(`{"source":"sweep","kill_reason":"host_reboot"}`),
	}
}

// downHost fails every destroy while down is set, like a self server that is rebooting
type downHost struct {
	*local.Provider
	down *atomic.Bool
}

func (d downHost) Destroy(ctx context.Context, ref provider.Ref) error {
	if d.down.Load() {
		return &provider.Error{Code: provider.CodeInternal, Err: errors.New("host is down")}
	}
	return d.Provider.Destroy(ctx, ref)
}

// correlatedEvidence reports whether an end's evidence carries the mark the daily count leaves out
func correlatedEvidence(p store.Placement) bool {
	var m map[string]any
	_ = json.Unmarshal(p.EndEvidence, &m)
	return m["correlated"] == true
}

func TestOutageOutsideCap(t *testing.T) {
	e := selfEnv(t, nil, nil, nil)
	ctx := t.Context()
	var ps [4]store.Placement
	for i := range ps {
		ps[i], _ = e.placePaid(t, "order-"+strconv.Itoa(i), payerA)
	}
	failed := saga.End{Reason: saga.ReasonProviderFailed, Actor: wallets.ActorRouter}
	for i := range 2 {
		eq(t, e.end(t, ps[i].ID, failed).Refundable, true)
	}

	// The third in a day is an outage, so it refunds, strikes no one and is not counted
	out := e.end(t, ps[2].ID, outageAt(time.Now().Add(-time.Minute)))
	eq(t, out.Refundable, true)
	eq(t, correlatedEvidence(out), true)
	ev, _ := e.terminated(t, out.ID)
	eq(t, len(ev.Refunds), 1)
	eq(t, e.walletEvents(t, payerA, store.WalletStrike), 0)
	n, err := e.store.FailedRefunds(ctx, payerA, time.Now().Add(-time.Hour))
	eq(t, err, nil)
	eq(t, n, 2)

	// A later ordinary failure still finds the cap used by the first two alone
	late := e.end(t, ps[3].ID, failed)
	eq(t, late.Refundable, false)
	eq(t, e.walletEvents(t, payerA, store.WalletStrike), 1)
	n, err = e.store.FailedRefunds(ctx, payerA, time.Now().Add(-time.Hour))
	eq(t, err, nil)
	eq(t, n, 2)
}

func TestUnusedFromDiedAt(t *testing.T) {
	clk := &clock{}
	e := selfEnv(t, clk, nil, nil)
	p := e.selfWindow(t, "order-1", payerA, 3200)
	// The VM died 3 minutes after ready and the router noticed 6 minutes after that
	died := p.Deadline.Add(-57 * time.Minute)
	clk.Advance(9 * time.Minute)
	got := e.end(t, p.ID, outageAt(died))
	eq(t, got.Refundable, true)
	eq(t, got.DiedAt != nil && got.DiedAt.Equal(died), true)
	ev, _ := e.terminated(t, p.ID)
	// 57 minutes back, not the 51 left when the router noticed
	eq(t, *ev.UnusedSeconds, int64(3420))
	eq(t, ev.Refunds, []saga.Refund{rf("order-1", 3040)})
}

func TestOutageReplacesTerminatingDeadline(t *testing.T) {
	clk := &clock{}
	down := &atomic.Bool{}
	e := selfEnv(t, clk, downHost{newLocal(t, local.Options{Name: "a"}), down}, nil)
	ctx := t.Context()
	p := e.selfWindow(t, "order-1", payerA, 9200)
	// The host reboots 52 minutes in, and the deadline end cannot destroy the VM while it is down
	clk.Advance(time.Hour)
	down.Store(true)
	if err := e.saga.Terminate(ctx, p.ID, *p.Deadline); err == nil {
		t.Fatal("the deadline end destroyed a VM on a host that is down")
	}
	cur := e.reload(t, p.ID)
	eq(t, []string{cur.State, cur.TerminationReason},
		[]string{store.PlacementTerminating, saga.ReasonDeadline})

	// An outage after the deadline, or a failure that is no outage, leaves the deadline end alone
	late := outageAt(p.Deadline.Add(time.Second))
	plain := saga.End{Reason: saga.ReasonProviderFailed, Actor: wallets.ActorRouter}
	for _, en := range []saga.End{late, plain} {
		_, _ = e.saga.End(ctx, p.ID, en)
		eq(t, e.reload(t, p.ID).TerminationReason, saga.ReasonDeadline)
	}

	down.Store(false)
	got := e.end(t, p.ID, outageAt(p.Deadline.Add(-8*time.Minute)))
	eq(t, []any{got.State, got.TerminationReason, got.Refundable},
		[]any{store.PlacementTerminated, saga.ReasonProviderFailed, true})
	ev, _ := e.terminated(t, p.ID)
	eq(t, *ev.UnusedSeconds, int64(480))
	eq(t, ev.Refunds, []saga.Refund{rf("order-1", 1226)})
	eq(t, e.walletEvents(t, payerA, store.WalletStrike), 0)
}

func TestOutageAfterTheDeadline(t *testing.T) {
	clk := &clock{}
	down := &atomic.Bool{}
	e := selfEnv(t, clk, downHost{newLocal(t, local.Options{Name: "a"}), down}, nil)
	ctx := t.Context()
	p := e.selfWindow(t, "order-1", payerA, 9200)
	clk.Advance(time.Hour)
	down.Store(true)
	if err := e.saga.Terminate(ctx, p.ID, *p.Deadline); err == nil {
		t.Fatal("the deadline end destroyed a VM on a host that is down")
	}
	// The host comes back two minutes past the deadline and says the VM died 8 minutes before it
	clk.Advance(2 * time.Minute)
	down.Store(false)
	got := e.end(t, p.ID, outageAt(p.Deadline.Add(-8*time.Minute)))
	eq(t, []any{got.TerminationReason, got.Refundable}, []any{saga.ReasonProviderFailed, true})
	ev, _ := e.terminated(t, p.ID)
	eq(t, *ev.UnusedSeconds, int64(480))
	eq(t, ev.Refunds, []saga.Refund{rf("order-1", 1226)})
}

func TestTerminateInspectsSelfOnce(t *testing.T) {
	clk := &clock{}
	var mu sync.Mutex
	calls := map[uuid.UUID]int{}
	answers := map[uuid.UUID]func(store.Placement) (saga.End, bool, error){}
	check := func(_ context.Context, p store.Placement) (saga.End, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		calls[p.ID]++
		if answer, ok := answers[p.ID]; ok {
			return answer(p)
		}
		return saga.End{}, false, nil
	}
	e := selfEnv(t, clk, nil, check)
	ctx := t.Context()
	dead, _ := e.placePaid(t, "order-1", payerA)
	alive, _ := e.placePaid(t, "order-2", payerB)
	unclear, _ := e.placePaid(t, "order-3", payerC)
	mu.Lock()
	answers[dead.ID] = func(p store.Placement) (saga.End, bool, error) {
		end := outageAt(p.Deadline.Add(-5 * time.Minute))
		end.Evidence = json.RawMessage(`{"source":"deadline","kill_reason":"host_reboot"}`)
		return end, true, nil
	}
	answers[unclear.ID] = func(store.Placement) (saga.End, bool, error) {
		return saga.End{}, false, errors.New("host does not answer")
	}
	mu.Unlock()

	// A placement whose deadline is not due is never inspected
	eq(t, errors.Is(e.saga.Terminate(ctx, dead.ID, clk.Now()), saga.ErrNotDue), true)
	clk.Advance(10 * time.Minute)
	for _, p := range []store.Placement{dead, alive, unclear} {
		eq(t, e.saga.Terminate(ctx, p.ID, *p.Deadline), nil)
	}
	mu.Lock()
	eq(t, []int{calls[dead.ID], calls[alive.ID], calls[unclear.ID]}, []int{1, 1, 1})
	mu.Unlock()

	got := e.reload(t, dead.ID)
	eq(t, []any{got.State, got.TerminationReason, got.Refundable},
		[]any{store.PlacementTerminated, saga.ReasonProviderFailed, true})
	sigs, err := e.store.Signals(ctx, dead.ID)
	eq(t, err, nil)
	eq(t, []string{sigs[0].Class, sigs[0].Source}, []string{"provider_failed", "deadline"})
	ev, _ := e.terminated(t, dead.ID)
	// 5 minutes of 50,000 for 600 s
	eq(t, ev.Refunds, []saga.Refund{rf("order-1", 25000)})
	// No reading of an outage, and a reading that fails, end as the deadline and pay nothing
	for _, p := range []store.Placement{alive, unclear} {
		got := e.reload(t, p.ID)
		eq(t, []any{got.State, got.TerminationReason, got.Refundable},
			[]any{store.PlacementTerminated, saga.ReasonDeadline, false})
	}
	eq(t, e.walletEvents(t, payerA, store.WalletStrike), 0)
}

func TestFullRefund(t *testing.T) {
	clk := &clock{}
	e := selfEnv(t, clk, nil, nil)
	ctx := t.Context()
	failed := saga.End{Reason: saga.ReasonProviderFailed, Actor: wallets.ActorRouter}
	// The payer has used both of the day's refunds already
	for i := range 2 {
		p, _ := e.placePaid(t, "used-"+strconv.Itoa(i), payerA)
		eq(t, e.end(t, p.ID, failed).Refundable, true)
	}
	p, h := e.placePaid(t, "order-1", payerA)
	e.extendPaid(t, h, "ext-1", payerA, morePkg, morePrice)
	e.priceOrder(t, "order-1", 1000)
	e.priceOrder(t, "ext-1", 1000)
	// Half of the 1,200 s bought is used when the host ends the VM to free memory
	clk.Advance(10 * time.Minute)
	full := outageAt(clk.Now().Add(-time.Second))
	full.FullRefund = true
	got := e.end(t, p.ID, full)
	eq(t, []bool{got.Refundable, got.FullRefund}, []bool{true, true})
	ev, _ := e.terminated(t, p.ID)
	eq(t, ev.Refunds, []saga.Refund{rf("ext-1", 1000), rf("order-1", 1000)})
	eq(t, e.walletEvents(t, payerA, store.WalletStrike), 0)
	n, err := e.store.FailedRefunds(ctx, payerA, clk.Now().Add(-time.Hour))
	eq(t, err, nil)
	eq(t, n, 2)

	// A full refund found past the deadline pays every order back when the VM died before it
	q, _ := e.placePaid(t, "order-2", payerB)
	clk.Advance(11 * time.Minute)
	full = outageAt(q.Deadline.Add(-time.Minute))
	full.FullRefund = true
	eq(t, e.end(t, q.ID, full).Refundable, true)
	ev, _ = e.terminated(t, q.ID)
	eq(t, ev.Refunds, []saga.Refund{rf("order-2", smallPrice)})

	// A VM reclaimed at or after its deadline had its paid time, as the deadline check reads it
	late, _ := e.placePaid(t, "order-3", payerC)
	undated, _ := e.placePaid(t, "order-4", payerC)
	clk.Advance(11 * time.Minute)
	for _, c := range []struct {
		p    store.Placement
		died time.Time
	}{{late, *late.Deadline}, {undated, time.Time{}}} {
		full = outageAt(c.died)
		full.FullRefund = true
		got := e.end(t, c.p.ID, full)
		eq(t, []any{got.TerminationReason, got.Refundable, got.FullRefund},
			[]any{saga.ReasonProviderFailed, false, false})
		ev, _ = e.terminated(t, c.p.ID)
		eq(t, ev.Refunds, []saga.Refund{})
	}
	eq(t, e.walletEvents(t, payerC, store.WalletStrike), 0)
}

func TestJudgeMarginSkipsSelf(t *testing.T) {
	judged := func(p store.Placement) string {
		var buf syncBuffer
		s := saga.New(saga.Deps{
			Log: slog.New(slog.NewTextHandler(&buf, nil)), Rule: pricing.Rule{MarkupBP: 1000},
		})
		saga.JudgeMargin(s, p)
		return buf.String()
	}
	// A micro a second, so 600 s paid at the 10% markup is 660
	under := "placement cost is over its markup"
	loss := "placement cost is over what it paid"
	got := judged(store.Placement{Provider: "self", CostMicros: 610, PaidMicros: 660})
	eq(t, got, "")
	got = judged(store.Placement{Provider: "boat", CostMicros: 610, PaidMicros: 660})
	eq(t, strings.Contains(got, under), true)
	// Metered past 110% of the paid time is a slow destroy, a loss on any provider
	got = judged(store.Placement{Provider: "self", CostMicros: 670, PaidMicros: 660})
	eq(t, strings.Contains(got, loss), true)
}

func TestRequireDeadlineCheck(t *testing.T) {
	check := func(context.Context, store.Placement) (saga.End, bool, error) {
		return saga.End{}, false, nil
	}
	err := saga.RequireDeadlineCheck(saga.Deps{}, []string{"boat", "self"})
	eq(t, errors.Is(err, saga.ErrNoDeadlineCheck), true)
	eq(t, saga.RequireDeadlineCheck(saga.Deps{DeadlineCheck: check}, []string{"self"}), nil)
	eq(t, saga.RequireDeadlineCheck(saga.Deps{}, []string{"boat", "lium"}), nil)
}
