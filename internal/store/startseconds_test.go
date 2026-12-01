package store_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/bugnet-sh/bugnet-router/internal/store"
)

func TestPlacementCarriesItsStartSeconds(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	byID := map[uuid.UUID]int64{}
	var window store.Placement
	for i, seconds := range []int64{3600, 600, 0} {
		p, _, err := s.CreatePlacement(ctx, store.NewPlacement{
			HandleSHA256: []byte("start-" + strconv.Itoa(i)), OrderID: "o" + strconv.Itoa(i),
			PackageID: "small-10m", Payer: walletA, AmountMicros: 19855, SecondsBought: seconds,
		})
		if err != nil {
			t.Fatal(err)
		}
		eq(t, p.StartSeconds, seconds)
		got, err := s.PlacementByID(ctx, p.ID)
		eq(t, []any{got.StartSeconds, err}, []any{seconds, nil})
		got, err = s.PlacementByHandle(ctx, p.HandleSHA256)
		eq(t, []any{got.StartSeconds, err}, []any{seconds, nil})
		byID[p.ID] = seconds
		if seconds == 3600 {
			window = p
		}
	}
	ids := make([]uuid.UUID, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	all, err := s.PlacementsByIDs(ctx, ids)
	eq(t, []any{len(all), err}, []any{3, nil})
	for _, p := range all {
		eq(t, p.StartSeconds, byID[p.ID])
	}
	ready(t, s, window)
	got, applied, err := s.ExtendWithOrder(ctx, store.Order{
		ID: "e1", PlacementID: window.ID, Payer: walletA, AmountMicros: 3355,
		SecondsBought: 600,
	}, 10*time.Minute)
	eq(t, []any{applied, err}, []any{true, nil})
	eq(t, []any{got.StartSeconds, got.PaidMicros}, []any{int64(3600), int64(19855 + 3355)})
	read, err := s.PlacementByID(ctx, window.ID)
	eq(t, []any{read.StartSeconds, read.PaidMicros, err},
		[]any{int64(3600), int64(19855 + 3355), nil})
}
