package store_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
	"github.com/bugnet-sh/bugnet-router/migrations"
)

func quote(pkg string, price int64) store.Quote {
	return store.Quote{
		PackageID: pkg, Provider: "boat", SizeName: "small", CostMicros: price - 10,
		PriceMicros: price,
	}
}

func TestPutQuotesUpsertsAndRefreshes(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100), quote("b", 200)}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		update price_quotes set quoted_at = now() - interval '1 hour' where estimate_id = $1`,
		id); err != nil {
		t.Fatal(err)
	}
	old, ok, err := s.QuoteFor(ctx, id, "a", 0, 24*time.Hour)
	if err != nil || !ok {
		t.Fatalf("QuoteFor = %v, %v", ok, err)
	}
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 150)}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.QuoteFor(ctx, id, "a", 0, 24*time.Hour)
	if err != nil || !ok {
		t.Fatalf("QuoteFor = %v, %v", ok, err)
	}
	if got.PriceMicros != 150 || got.CostMicros != 140 || got.Provider != "boat" ||
		got.SizeName != "small" {
		t.Fatalf("quote = %+v", got)
	}
	if !got.QuotedAt.After(old.QuotedAt) {
		t.Fatalf("quoted_at did not move: %v then %v", old.QuotedAt, got.QuotedAt)
	}
	other, ok, err := s.QuoteFor(ctx, id, "b", 0, 24*time.Hour)
	if err != nil || !ok || other.PriceMicros != 200 {
		t.Fatalf("b = %+v, %v, %v", other, ok, err)
	}
}

func TestQuoteForAge(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100)}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		update price_quotes set quoted_at = now() - interval '2 hours' where estimate_id = $1`,
		id); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.QuoteFor(ctx, id, "a", 0, time.Hour); err != nil || ok {
		t.Fatalf("old quote = %v, %v", ok, err)
	}
	if _, ok, err := s.QuoteFor(ctx, id, "a", 0, 3*time.Hour); err != nil || !ok {
		t.Fatalf("fresh enough quote = %v, %v", ok, err)
	}
	if _, ok, err := s.QuoteFor(ctx, uuid.New(), "a", 0, time.Hour); err != nil || ok {
		t.Fatalf("unknown estimate = %v, %v", ok, err)
	}
}

func TestRetainPriceQuotes(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	oldID, freshID := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{oldID, freshID} {
		if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `
		update price_quotes set quoted_at = now() - interval '25 hours' where estimate_id = $1`,
		oldID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `delete from price_quotes where estimate_id = any($1)`,
			[]uuid.UUID{oldID, freshID})
	})
	// other sessions' rows share the table, so only these two ids are checked
	cutoff := time.Now().Add(-24 * time.Hour)
	if _, err := s.Purge(ctx, store.RetainPriceQuotes, cutoff, 10000); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.QuoteFor(ctx, oldID, "a", 0, 48*time.Hour); ok {
		t.Fatal("old quote survived")
	}
	if _, ok, _ := s.QuoteFor(ctx, freshID, "a", 0, 48*time.Hour); !ok {
		t.Fatal("fresh quote was deleted")
	}
}

func TestClaimQuote(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100)}); err != nil {
		t.Fatal(err)
	}
	// A payment short of the price claims nothing
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-1", 99, time.Hour); err != nil || ok {
		t.Fatalf("short claim = %v, %v", ok, err)
	}
	got, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-1", 100, time.Hour)
	if err != nil || !ok || got.OrderID != "order-1" || got.PriceMicros != 100 ||
		got.Provider != "boat" || got.SizeName != "small" {
		t.Fatalf("claim = %+v, %v, %v", got, ok, err)
	}
	// A retry of the same order keeps its claim, and another order gets none
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-1", 100, time.Hour); err != nil || !ok {
		t.Fatalf("retried claim = %v, %v", ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-2", 500, time.Hour); err != nil || ok {
		t.Fatalf("second order's claim = %v, %v", ok, err)
	}
	read, ok, err := s.QuoteFor(ctx, id, "a", 0, time.Hour)
	if err != nil || !ok || read.OrderID != "order-1" {
		t.Fatalf("QuoteFor after the claim = %+v, %v, %v", read, ok, err)
	}
	for _, c := range []struct {
		estimate uuid.UUID
		pkg      string
	}{{uuid.New(), "a"}, {id, "b"}} {
		_, ok, err := s.ClaimQuote(ctx, c.estimate, c.pkg, 0, "order-3", 100, time.Hour)
		if err != nil || ok {
			t.Fatalf("claim of no quote = %v, %v", ok, err)
		}
	}
	// A quote past the hold is claimed by no order
	other := uuid.New()
	if err := s.PutQuotes(ctx, other, []store.Quote{quote("a", 100)}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		update price_quotes set quoted_at = now() - interval '2 hours' where estimate_id = $1`,
		other); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.ClaimQuote(ctx, other, "a", 0, "order-4", 100, time.Hour); err != nil || ok {
		t.Fatalf("claim of an old quote = %v, %v", ok, err)
	}
}

func TestClaimQuoteOneOrderWins(t *testing.T) {
	s, _ := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100)}); err != nil {
		t.Fatal(err)
	}
	const orders = 8
	won := make(chan string, orders)
	errs := make(chan error, orders)
	for i := range orders {
		go func() {
			order := fmt.Sprintf("order-%d", i)
			_, ok, err := s.ClaimQuote(ctx, id, "a", 0, order, 100, time.Hour)
			if ok {
				won <- order
			}
			errs <- err
		}()
	}
	for range orders {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	close(won)
	var winners []string
	for w := range won {
		winners = append(winners, w)
	}
	if len(winners) != 1 {
		t.Fatalf("winners %v, want exactly one", winners)
	}
}

func TestPutQuotesClearsTheClaim(t *testing.T) {
	s, _ := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100)}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-1", 100, time.Hour); err != nil || !ok {
		t.Fatalf("claim = %v, %v", ok, err)
	}
	// The estimate is served again, so its quote is a new one that the next paid order claims
	if err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 120)}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.QuoteFor(ctx, id, "a", 0, time.Hour)
	if err != nil || !ok || got.OrderID != "" || got.PriceMicros != 120 {
		t.Fatalf("QuoteFor after a new serve = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 0, "order-2", 120, time.Hour); err != nil || !ok {
		t.Fatalf("claim after a new serve = %v, %v", ok, err)
	}
}

func windowQuote(pkg string, minutes int, price int64) store.Quote {
	q := quote(pkg, price)
	q.Minutes = minutes
	return q
}

func TestWindowQuotesAreIndependent(t *testing.T) {
	s, _ := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	err := s.PutQuotes(ctx, id, []store.Quote{
		quote("small-10m", 3355), windowQuote("small-10m", 60, 19855),
	})
	if err != nil {
		t.Fatal(err)
	}
	own, ok, err := s.QuoteFor(ctx, id, "small-10m", 0, time.Hour)
	if err != nil || !ok || own.PriceMicros != 3355 || own.Minutes != 0 {
		t.Fatalf("own quote = %+v, %v, %v", own, ok, err)
	}
	window, ok, err := s.QuoteFor(ctx, id, "small-10m", 60, time.Hour)
	if err != nil || !ok || window.PriceMicros != 19855 || window.Minutes != 60 ||
		window.CostMicros != 19845 || window.Provider != "boat" || window.SizeName != "small" {
		t.Fatalf("window quote = %+v, %v, %v", window, ok, err)
	}
	if _, ok, err := s.QuoteFor(ctx, id, "small-10m", 30, time.Hour); err != nil || ok {
		t.Fatalf("a window nobody quoted = %v, %v", ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "small-10m", 60, "order-c", 3355,
		time.Hour); err != nil || ok {
		t.Fatalf("order C's short window claim = %v, %v", ok, err)
	}
	window, ok, err = s.QuoteFor(ctx, id, "small-10m", 60, time.Hour)
	if err != nil || !ok || window.OrderID != "" {
		t.Fatalf("window quote after a short claim = %+v, %v, %v", window, ok, err)
	}
	got, ok, err := s.ClaimQuote(ctx, id, "small-10m", 60, "order-a", 19855, time.Hour)
	if err != nil || !ok || got.OrderID != "order-a" || got.Minutes != 60 ||
		got.PriceMicros != 19855 {
		t.Fatalf("order A's window claim = %+v, %v, %v", got, ok, err)
	}
	got, ok, err = s.ClaimQuote(ctx, id, "small-10m", 0, "order-b", 3355, time.Hour)
	if err != nil || !ok || got.OrderID != "order-b" || got.PriceMicros != 3355 {
		t.Fatalf("order B's own claim = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "small-10m", 60, "order-b", 19855,
		time.Hour); err != nil || ok {
		t.Fatalf("order B's window claim = %v, %v", ok, err)
	}
	if err := s.PutQuotes(ctx, id, []store.Quote{windowQuote("x", -10, 1)}); err == nil {
		t.Fatal("a quote of negative minutes was stored")
	}
	if _, _, err := s.QuoteFor(ctx, id, "small-10m", -10, time.Hour); err == nil {
		t.Fatal("a read of negative minutes answered")
	}
	if _, _, err := s.ClaimQuote(ctx, id, "small-10m", -10, "order-d", 1,
		time.Hour); err == nil {
		t.Fatal("a claim of negative minutes answered")
	}
}

func TestClaimWindowQuoteOneOrderWins(t *testing.T) {
	s, _ := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{windowQuote("a", 60, 600)}); err != nil {
		t.Fatal(err)
	}
	const orders = 8
	won := make(chan string, orders)
	errs := make(chan error, orders)
	for i := range orders {
		go func() {
			order := fmt.Sprintf("order-%d", i)
			_, ok, err := s.ClaimQuote(ctx, id, "a", 60, order, 600, time.Hour)
			if ok {
				won <- order
			}
			errs <- err
		}()
	}
	for range orders {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	close(won)
	var winners []string
	for w := range won {
		winners = append(winners, w)
	}
	if len(winners) != 1 {
		t.Fatalf("winners %v, want exactly one", winners)
	}
}

func TestPutQuotesClearsTheWindowClaim(t *testing.T) {
	s, _ := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{windowQuote("a", 60, 600)}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 60, "order-1", 600, time.Hour); err != nil ||
		!ok {
		t.Fatalf("claim = %v, %v", ok, err)
	}
	if err := s.PutQuotes(ctx, id, []store.Quote{windowQuote("a", 60, 720)}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.QuoteFor(ctx, id, "a", 60, time.Hour)
	if err != nil || !ok || got.OrderID != "" || got.PriceMicros != 720 {
		t.Fatalf("QuoteFor after a new serve = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 60, "order-2", 720, time.Hour); err != nil ||
		!ok {
		t.Fatalf("claim after a new serve = %v, %v", ok, err)
	}
}

func TestWindowQuoteForAge(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	id := uuid.New()
	if err := s.PutQuotes(ctx, id, []store.Quote{windowQuote("a", 60, 600)}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `update price_window_quotes
		set quoted_at = now() - interval '46 minutes' where estimate_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.QuoteFor(ctx, id, "a", 60, 45*time.Minute); err != nil || ok {
		t.Fatalf("a window quote past the hold = %v, %v", ok, err)
	}
	if _, ok, err := s.ClaimQuote(ctx, id, "a", 60, "order-1", 600,
		45*time.Minute); err != nil || ok {
		t.Fatalf("a claim past the hold = %v, %v", ok, err)
	}
	if _, ok, err := s.QuoteFor(ctx, id, "a", 60, time.Hour); err != nil || !ok {
		t.Fatalf("a window quote within the hold = %v, %v", ok, err)
	}
}

func TestRetainPriceWindowQuotes(t *testing.T) {
	s, pool := newStoreWithPool(t)
	ctx := context.Background()
	oldID, freshID := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{oldID, freshID} {
		err := s.PutQuotes(ctx, id, []store.Quote{quote("a", 100), windowQuote("a", 60, 600)})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `update price_window_quotes
		set quoted_at = now() - interval '25 hours' where estimate_id = $1`, oldID); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	if _, err := s.Purge(ctx, store.RetainPriceWindowQuotes, cutoff, 10000); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.QuoteFor(ctx, oldID, "a", 60, 48*time.Hour); ok {
		t.Fatal("old window quote survived")
	}
	if _, ok, _ := s.QuoteFor(ctx, oldID, "a", 0, 48*time.Hour); !ok {
		t.Fatal("the window table's retention deleted the package's own quote")
	}
	if _, ok, _ := s.QuoteFor(ctx, freshID, "a", 60, 48*time.Hour); !ok {
		t.Fatal("fresh window quote was deleted")
	}
	at := slices.Index(store.RetentionTables, store.RetainPriceWindowQuotes)
	if at < 1 || store.RetentionTables[at-1] != store.RetainPriceQuotes {
		t.Fatalf("retention order %v", store.RetentionTables)
	}
}

func TestPriceWindowQuotesUpDownUp(t *testing.T) {
	ctx := context.Background()
	cfg, err := pgx.ParseConfig(testenv.DatabaseURL(t))
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	gp, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	v := migrationVersion(t, "price_window_quotes")
	eq(t, v, int64(31))
	tables := func() int {
		var n int
		err := db.QueryRowContext(ctx, `select count(*) from information_schema.tables
			where table_schema = current_schema() and table_name = 'price_window_quotes'`).
			Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if _, err := gp.UpTo(ctx, v-1); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := gp.UpTo(ctx, v); err != nil {
			t.Fatal(err)
		}
		eq(t, tables(), 1)
		if _, err := db.ExecContext(ctx, `insert into price_window_quotes (estimate_id,
			package_id, minutes, provider, size_name, cost_micros, price_micros)
			values ($1, 'small-10m', 60, 'boat', 'small', 18050, 19855)`, uuid.New()); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `insert into price_quotes (estimate_id, package_id,
			provider, size_name, cost_micros, price_micros)
			values ($1, 'small-10m', 'boat', 'small', 3050, 3355)`, uuid.New()); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `insert into price_window_quotes (estimate_id,
			package_id, minutes, provider, size_name, cost_micros, price_micros)
			values ($1, 'small-10m', 0, 'boat', 'small', 1, 1)`, uuid.New()); err == nil {
			t.Fatal("a window row of 0 minutes was stored")
		}
		if _, err := gp.DownTo(ctx, v-1); err != nil {
			t.Fatal(err)
		}
		eq(t, tables(), 0)
	}
}
