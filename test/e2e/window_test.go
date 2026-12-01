package e2e

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	routerv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/router/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/bugnet-sh/bugnet-router/internal/ordertoken"
)

// windowPrice is 1,805 s at 36,000 an hour, a cost of 18,050, which 10% takes to 19,855
const windowPrice = 19855

func TestE2EWindowDeadline(t *testing.T) {
	t.Parallel()
	s := startStackWith(t, stackOptions{catalog: liveCatalog, extra: liveSettings})
	a, b := s.client(t, s.a), s.client(t, s.b)
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	expected := uint32(30)
	est, err := a.Estimate(ctx, connect.NewRequest(&routerv1.EstimateRequest{
		Workload: routerv1.Workload_WORKLOAD_SCRIPT, ExpectedMinutes: &expected,
	}))
	if err != nil {
		t.Fatalf("Estimate: %v", err)
	}
	estimate := est.Msg.GetEstimateId()
	var listed *routerv1.PackageOption
	for _, o := range est.Msg.GetOptions() {
		if o.GetPackageId() == livePkg {
			listed = o
		}
	}
	if listed.GetWindowMinutes() != 30 || listed.GetWindowPriceMicros() != windowPrice ||
		listed.GetMaxWindowMinutes() != 120 || listed.GetPriceMicros() != livePrice {
		t.Fatalf("Estimate listed %v, want window 30 at %d, max 120, own start at %d", listed,
			windowPrice, livePrice)
	}
	priced, err := b.PricePackage(ctx, connect.NewRequest(&routerv1.PricePackageRequest{
		PackageId: livePkg, EstimateId: estimate, Minutes: 30,
	}))
	if err != nil {
		t.Fatalf("PricePackage: %v", err)
	}
	if o := priced.Msg.GetOption(); o.GetMinutes() != 30 || o.GetPriceMicros() != windowPrice ||
		!o.GetAvailable() {
		t.Fatalf("PricePackage answered %v, want 30 minutes available at %d", o, windowPrice)
	}

	order := "e2e-" + uuid.NewString()
	minutes := 30
	token, err := ordertoken.Sign(s.priv, ordertoken.Claims{
		OrderID: order, Kind: ordertoken.KindStart, PackageID: livePkg,
		AmountMicros: priced.Msg.GetOption().GetPriceMicros(), Minutes: &minutes,
		ExpiresAt: time.Now().Add(10 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	created, err := a.CreatePlacement(ctx, connect.NewRequest(&routerv1.CreatePlacementRequest{
		OrderToken: token, EstimateId: estimate,
	}))
	if err != nil {
		t.Fatalf("CreatePlacement: %v", err)
	}
	h, p := created.Msg.GetHandle(), created.Msg.GetPlacement()
	for p.GetState() == routerv1.PlacementState_PLACEMENT_STATE_PLACING {
		r, err := a.GetPlacement(ctx, connect.NewRequest(&routerv1.GetPlacementRequest{
			Handle: h, WaitMs: pollWaitMs, KnownState: p.GetState(),
		}))
		if err != nil {
			t.Fatalf("GetPlacement: %v", err)
		}
		p = r.Msg.GetPlacement()
	}
	if p.GetState() != routerv1.PlacementState_PLACEMENT_STATE_READY {
		t.Fatalf("placement is %s (%s), want ready", p.GetState(), p.GetFailureReason())
	}
	deadline := p.GetDeadline().AsTime()
	if got := deadline.Sub(p.GetReadyAt().AsTime()); got != 30*time.Minute {
		t.Errorf("deadline is %s after ready, want 30m", got)
	}
	ev := s.events.await(t, "placement.ready", p.GetPlacementId(), eventWait)
	if ev.Payload.Deadline == nil || !ev.Payload.Deadline.Equal(deadline) {
		t.Errorf("placement.ready carries deadline %v, want %s", ev.Payload.Deadline, deadline)
	}

	conn, err := pgx.Connect(ctx, s.db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var bought int64
	if err := conn.QueryRow(ctx, `select seconds_bought from orders where order_id = $1`, order).
		Scan(&bought); err != nil || bought != 1800 {
		t.Errorf("the order bought %d seconds, %v, want 1800", bought, err)
	}
	// The order claimed the window's quote and left the package's own quote to other orders
	var claimed, own *string
	if err := conn.QueryRow(ctx, `select order_id from price_window_quotes
		where estimate_id = $1 and package_id = $2 and minutes = 30`,
		uuid.MustParse(estimate), livePkg).Scan(&claimed); err != nil || claimed == nil ||
		*claimed != order {
		t.Errorf("the window quote's order is %v, %v, want %s", claimed, err, order)
	}
	if err := conn.QueryRow(ctx, `select order_id from price_quotes
		where estimate_id = $1 and package_id = $2`, uuid.MustParse(estimate), livePkg).
		Scan(&own); err != nil || own != nil {
		t.Errorf("the package's own quote's order is %v, %v, want none", own, err)
	}
}
