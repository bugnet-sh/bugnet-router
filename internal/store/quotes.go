package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Quote is the price an estimate showed for one start package or one window of it
type Quote struct {
	PackageID, Provider, SizeName string
	CostMicros, PriceMicros       int64
	QuotedAt                      time.Time
	// OrderID is the order that claimed the quote, empty for none
	OrderID string
	// HourlyMicros is the hourly figure the quote priced its server at, 0 for none recorded
	HourlyMicros int64
	// Minutes is the window the quote prices, 0 for the package's own minutes
	Minutes int
}

// errQuoteMinutes refuses a quote of negative minutes
var errQuoteMinutes = errors.New("quote minutes below 0")

// PutQuotes stores the quotes of an estimate, stamping every row it writes with now and leaving it
// unclaimed, a window's in price_window_quotes
func (s *Store) PutQuotes(ctx context.Context, estimateID uuid.UUID, qs []Quote) error {
	for _, q := range qs {
		var err error
		switch {
		case q.Minutes == 0:
			_, err = s.q.Exec(ctx, `
			insert into price_quotes (estimate_id, package_id, provider, size_name, cost_micros,
				price_micros, quoted_at, hourly_micros)
			values ($1, $2, $3, $4, $5, $6, now(), $7)
			on conflict (estimate_id, package_id) do update set provider = excluded.provider,
				size_name = excluded.size_name, cost_micros = excluded.cost_micros,
				price_micros = excluded.price_micros, quoted_at = now(), order_id = null,
				hourly_micros = excluded.hourly_micros`,
				estimateID, q.PackageID, q.Provider, q.SizeName, q.CostMicros, q.PriceMicros,
				q.HourlyMicros)
		case q.Minutes > 0:
			_, err = s.q.Exec(ctx, `
			insert into price_window_quotes (estimate_id, package_id, minutes, provider,
				size_name, cost_micros, price_micros, quoted_at, hourly_micros)
			values ($1, $2, $8, $3, $4, $5, $6, now(), $7)
			on conflict (estimate_id, package_id, minutes) do update
				set provider = excluded.provider, size_name = excluded.size_name,
				cost_micros = excluded.cost_micros, price_micros = excluded.price_micros,
				quoted_at = now(), order_id = null, hourly_micros = excluded.hourly_micros`,
				estimateID, q.PackageID, q.Provider, q.SizeName, q.CostMicros, q.PriceMicros,
				q.HourlyMicros, q.Minutes)
		default:
			err = errQuoteMinutes
		}
		if err != nil {
			return fmt.Errorf("put quote %s: %w", q.PackageID, err)
		}
	}
	return nil
}

// quoteColumns are the columns scanQuote reads, in its order
const quoteColumns = `package_id, provider, size_name, cost_micros, price_micros, quoted_at,
	coalesce(order_id, ''), hourly_micros`

// QuoteFor reads the quote of a package of an estimate for minutes, 0 for the package's own, and
// reports false when there is none or it is older than maxAge
func (s *Store) QuoteFor(
	ctx context.Context, estimateID uuid.UUID, packageID string, minutes int,
	maxAge time.Duration,
) (Quote, bool, error) {
	var row pgx.Row
	switch {
	case minutes == 0:
		row = s.q.QueryRow(ctx, `
		select `+quoteColumns+` from price_quotes
		where estimate_id = $1 and package_id = $2 and quoted_at >= now() - $3::interval`,
			estimateID, packageID, maxAge)
	case minutes > 0:
		row = s.q.QueryRow(ctx, `
		select `+quoteColumns+` from price_window_quotes
		where estimate_id = $1 and package_id = $2 and quoted_at >= now() - $3::interval
			and minutes = $4`,
			estimateID, packageID, maxAge, minutes)
	default:
		return Quote{}, false, fmt.Errorf("quote for %s: %w", packageID, errQuoteMinutes)
	}
	q, ok, err := scanQuote(row, minutes)
	if err != nil {
		return Quote{}, false, fmt.Errorf("quote for %s: %w", packageID, err)
	}
	return q, ok, nil
}

// ClaimQuote claims for the order the quote of a package of an estimate for minutes, 0 for the
// package's own, and reads it, false when the quote is older than maxAge, paid is short of its
// price or another order holds it
func (s *Store) ClaimQuote(
	ctx context.Context, estimateID uuid.UUID, packageID string, minutes int, orderID string,
	paid int64, maxAge time.Duration,
) (Quote, bool, error) {
	var row pgx.Row
	switch {
	case minutes == 0:
		row = s.q.QueryRow(ctx, `
		update price_quotes set order_id = $3
		where estimate_id = $1 and package_id = $2 and quoted_at >= now() - $5::interval
			and (order_id is null or order_id = $3) and price_micros <= $4
		returning `+quoteColumns,
			estimateID, packageID, orderID, paid, maxAge)
	case minutes > 0:
		row = s.q.QueryRow(ctx, `
		update price_window_quotes set order_id = $3
		where estimate_id = $1 and package_id = $2 and quoted_at >= now() - $5::interval
			and (order_id is null or order_id = $3) and price_micros <= $4 and minutes = $6
		returning `+quoteColumns,
			estimateID, packageID, orderID, paid, maxAge, minutes)
	default:
		return Quote{}, false, fmt.Errorf("claim quote %s: %w", packageID, errQuoteMinutes)
	}
	q, ok, err := scanQuote(row, minutes)
	if err != nil {
		return Quote{}, false, fmt.Errorf("claim quote %s: %w", packageID, err)
	}
	return q, ok, nil
}

// scanQuote reads one row of quoteColumns as a quote of minutes, false for no row
func scanQuote(row pgx.Row, minutes int) (Quote, bool, error) {
	q := Quote{Minutes: minutes}
	err := row.Scan(&q.PackageID, &q.Provider, &q.SizeName, &q.CostMicros, &q.PriceMicros,
		&q.QuotedAt, &q.OrderID, &q.HourlyMicros)
	if errors.Is(err, pgx.ErrNoRows) {
		return Quote{}, false, nil
	}
	if err != nil {
		return Quote{}, false, err
	}
	q.QuotedAt = q.QuotedAt.UTC()
	return q, true, nil
}
