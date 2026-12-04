package saga_test

import (
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// TestRefundsRoundOnce prices each order's unused share as (amount + fee) x take / seconds_bought
// rounded down once, the rows of spec 6.7
func TestRefundsRoundOnce(t *testing.T) {
	order := func(amount, fee, seconds int64) store.Order {
		return store.Order{ID: "o", AmountMicros: amount, FeeMicros: fee, SecondsBought: seconds}
	}
	cases := []struct {
		name   string
		o      store.Order
		unused int64
		want   int64
	}{
		// 534 / 600 rounded to 0 a second before, so half a 10-minute order refunded nothing
		{"half a 534 order", order(534, 0, 600), 300, 267},
		{"a 1000 order a second in", order(1000, 0, 600), 599, 998},
		{"57 minutes of a small hour", order(3200, 0, 3600), 3420, 3040},
		{"8 minutes of a large hour", order(9200, 0, 3600), 480, 1226},
		{"the shortest small refund over the floor", order(3200, 0, 3600), 1125, 1000},
		{"a second short of it", order(3200, 0, 3600), 1124, 999},
		{"the fee shares the rounding", order(2000, 1000, 3600), 1800, 1500},
		{"never more than the order paid", order(1000, 0, 600), 700, 1000},
		{"all of it", order(534, 0, 600), 600, 534},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			eq(t, saga.Refunds([]store.Order{c.o}, c.unused), []saga.Refund{rf("o", c.want)})
		})
	}
}
