package api_test

import (
	"encoding/json"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	routerv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/router/v1"
	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/estimator"
	"github.com/bugnet-sh/bugnet-router/internal/estimator/estimatortest"
	"github.com/bugnet-sh/bugnet-router/internal/estimator/fetch"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/local"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

const estimateSHA = "1a2b3c4d5e6f1a2b3c4d5e6f1a2b3c4d5e6f1a2b"

func appRepo(owner, name string) *estimatortest.Repo {
	return &estimatortest.Repo{Owner: owner, Name: name, Default: "main",
		Branches: map[string]string{"main": estimateSHA},
		Commits: map[string]map[string]string{estimateSHA: {
			"Dockerfile":                      "FROM node:20\n",
			".devcontainer/devcontainer.json": `{"hostRequirements": {"memory": "1gb"}}`,
		}}}
}

// newEstimator builds an estimator over the fake GitHub and the API server's own Valkey
func newEstimator(
	t *testing.T, st *store.Store, vk valkey.Client, prefix string, cat *catalog.Catalog,
	opts options,
) (*estimator.Service, *estimatortest.GitHub) {
	t.Helper()
	gh := estimatortest.NewGitHub(t, opts.githubRepos...)
	cfg := config.DefaultEstimator()
	cfg.GithubAPI, cfg.GithubRaw, cfg.GithubGit = gh.URL(), gh.URL(), gh.URL()
	if opts.estimatorTune != nil {
		opts.estimatorTune(&cfg)
	}
	cache := fetch.NewCache(vk, prefix, st, cfg, "api-test", nil)
	guard := fetch.NewGuard(vk, prefix, cfg.GithubReserve, nil)
	svc, err := estimator.New(estimator.Deps{
		Store: st, Valkey: vk, Prefix: prefix, Config: cfg, Catalog: cat,
		GitHub: fetch.NewGitHub(cfg, "tok", cache, guard, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	cache.Admit = svc.AdmitNewSource
	if err := svc.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return svc, gh
}

func acmeApp() []*estimatortest.Repo { return []*estimatortest.Repo{appRepo("acme", "app")} }

func (e *env) quote(t *testing.T, m *routerv1.EstimateRequest) (*routerv1.EstimateResponse, error) {
	t.Helper()
	resp, err := e.client.Estimate(t.Context(), connect.NewRequest(m))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func TestEstimateArguments(t *testing.T) {
	e := newEnv(t, options{estimator: true})
	minutes := func(n uint32) *routerv1.EstimateRequest {
		return &routerv1.EstimateRequest{ExpectedMinutes: &n}
	}
	for _, m := range []*routerv1.EstimateRequest{
		{EntryCommand: strings.Repeat("x", 1001)}, minutes(0), minutes(1441),
		{Needs: make([]routerv1.Need, 9)},
	} {
		_, err := e.quote(t, m)
		mustCode(t, err, connect.CodeInvalidArgument, "")
	}
	for _, s := range []string{"https://u:p@github.com/a/b", "!!"} {
		_, err := e.quote(t, &routerv1.EstimateRequest{Source: s})
		mustCode(t, err, connect.CodeInvalidArgument, "SOURCE_INVALID")
	}
	_, err := e.quote(t, &routerv1.EstimateRequest{
		EntryCommand: "GH=ghp_" + strings.Repeat("a", 36)})
	mustCode(t, err, connect.CodeInvalidArgument, "SECRET_IN_ARGUMENT")
	if strings.Contains(err.Error(), "ghp_") {
		t.Fatalf("the error echoes the secret: %v", err)
	}
	_, err = e.quote(t, &routerv1.EstimateRequest{
		EntryCommand: "pip install hf_transfer && pip install scikit-learn sk-learn-tools"})
	eq(t, err, nil)
}

func TestEstimateBuckets(t *testing.T) {
	e := newEnv(t, options{estimator: true, estimatorTune: func(c *config.Estimator) {
		c.MaxPerSecond = 1
	}})
	for range 20 {
		_, err := e.quote(t, &routerv1.EstimateRequest{})
		eq(t, err, nil)
	}
	_, err := e.quote(t, &routerv1.EstimateRequest{})
	mustCode(t, err, connect.CodeResourceExhausted, "RATE_LIMITED")
	wantRetry(t, err)
}

func TestEstimateAnswersTheFloorAndTheFits(t *testing.T) {
	e := newEnv(t, options{estimator: true, githubRepos: acmeApp()})
	got, err := e.quote(t, &routerv1.EstimateRequest{Source: "github.com/acme/app",
		Workload: routerv1.Workload_WORKLOAD_TESTS, Needs: []routerv1.Need{routerv1.Need_NEED_SSH}})
	eq(t, err, nil)
	eq(t, got.GetSource().GetKind(), routerv1.SourceKind_SOURCE_KIND_GITHUB)
	eq(t, got.GetSource().GetRead(), true)
	eq(t, got.GetSource().GetRevision(), estimateSHA)
	eq(t, got.GetEstimatorVersion() != "", true)
	eq(t, len(got.GetInputsSha256()), 64)
	if _, err := uuid.Parse(got.GetEstimateId()); err != nil {
		t.Fatalf("estimate_id %q: %v", got.GetEstimateId(), err)
	}
	eq(t, got.GetFloor().GetResources().GetMemoryMib() >= 1024, true)
	eq(t, got.GetRecommendedPackageId() != "", true)
	fits := 0
	for _, o := range got.GetOptions() {
		if o.GetFits() {
			fits++
			eq(t, o.GetTotalPriceMicros() >= o.GetPriceMicros(), true)
		}
	}
	eq(t, fits > 0, true)
	again, err := e.quote(t, &routerv1.EstimateRequest{Source: "github.com/acme/app",
		Workload: routerv1.Workload_WORKLOAD_TESTS, Needs: []routerv1.Need{routerv1.Need_NEED_SSH}})
	eq(t, err, nil)
	eq(t, again.GetEstimateId(), got.GetEstimateId())
}

func (e *env) sourceOf(t *testing.T) (kind, canonical, revision, label string, read bool) {
	t.Helper()
	var estimate *uuid.UUID
	err := e.pool.QueryRow(t.Context(), `
		select estimate_id, coalesce(source_kind, ''), coalesce(source_canonical, ''),
			coalesce(source_revision, ''), coalesce(source_label, ''), coalesce(source_read, false)
		from placements`).Scan(&estimate, &kind, &canonical, &revision, &label, &read)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestCreatePlacementCopiesTheSource(t *testing.T) {
	e := newEnv(t, options{estimator: true, githubRepos: acmeApp()})
	q, err := e.quote(t, &routerv1.EstimateRequest{Source: "github.com/acme/app"})
	eq(t, err, nil)
	resp, err := e.client.CreatePlacement(t.Context(), connect.NewRequest(
		&routerv1.CreatePlacementRequest{
			OrderToken: e.startToken(t, smallPkg, smallPrice), EstimateId: q.GetEstimateId()}))
	eq(t, err, nil)
	e.waitReady(t, resp.Msg.GetHandle())
	kind, canonical, revision, label, read := e.sourceOf(t)
	eq(t, []any{kind, canonical, revision, label, read},
		[]any{"github", "github.com/acme/app", estimateSHA, "github.com/acme/app@1a2b3c4", true})
}

func TestURLSourceSetsNoLabel(t *testing.T) {
	e := newEnv(t, options{estimator: true})
	q, err := e.quote(t, &routerv1.EstimateRequest{Source: "https://example.com/x?sig=abc"})
	eq(t, err, nil)
	_, err = e.client.CreatePlacement(t.Context(), connect.NewRequest(
		&routerv1.CreatePlacementRequest{
			OrderToken: e.startToken(t, smallPkg, smallPrice), EstimateId: q.GetEstimateId()}))
	eq(t, err, nil)
	kind, canonical, _, label, read := e.sourceOf(t)
	eq(t, []any{kind, canonical, label, read}, []any{"url", "https://example.com", "", false})
}

func TestStaleOrUnknownEstimateIsIgnored(t *testing.T) {
	e := newEnv(t, options{estimator: true, githubRepos: acmeApp()})
	q, err := e.quote(t, &routerv1.EstimateRequest{Source: "github.com/acme/app"})
	eq(t, err, nil)
	_, err = e.pool.Exec(t.Context(), "update estimates set served_at = now() - interval '2 hours'")
	eq(t, err, nil)
	for _, id := range []string{q.GetEstimateId(), uuid.NewString(), "garbage"} {
		resp, err := e.client.CreatePlacement(t.Context(), connect.NewRequest(
			&routerv1.CreatePlacementRequest{
				OrderToken: e.startToken(t, smallPkg, smallPrice), EstimateId: id}))
		eq(t, err, nil)
		_ = resp
	}
	var n int
	err = e.pool.QueryRow(t.Context(),
		"select count(*) from placements where estimate_id is not null or source_kind is not null").
		Scan(&n)
	eq(t, err, nil)
	eq(t, n, 0)
}

func TestGetEstimateReplaysThroughTheOperatorService(t *testing.T) {
	e := newEnv(t, options{estimator: true, githubRepos: acmeApp()})
	q, err := e.quote(t, &routerv1.EstimateRequest{Source: "github.com/acme/app"})
	eq(t, err, nil)
	op := e.operator(t, operatorToken)
	got, err := op.GetEstimate(t.Context(), connect.NewRequest(
		&routerv1.GetEstimateRequest{EstimateId: q.GetEstimateId()}))
	eq(t, err, nil)
	replay, err := estimator.Replay(got.Msg.GetInputs(), got.Msg.GetCatalog(), got.Msg.GetOutput())
	eq(t, err, nil)
	eq(t, string(replay), string(got.Msg.GetOutput()))
	eq(t, got.Msg.GetInputsSha256(), q.GetInputsSha256())
	eq(t, time.Since(got.Msg.GetCreatedAt().AsTime()) < time.Minute, true)
	_, err = op.GetEstimate(t.Context(), connect.NewRequest(
		&routerv1.GetEstimateRequest{EstimateId: uuid.NewString()}))
	mustCode(t, err, connect.CodeNotFound, "ESTIMATE_UNKNOWN")
	_, err = op.GetEstimate(t.Context(), connect.NewRequest(
		&routerv1.GetEstimateRequest{EstimateId: "x"}))
	mustCode(t, err, connect.CodeInvalidArgument, "")
}

func TestEstimatePricesLive(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	e := newEnv(t, liveOptions(s))
	thirty := uint32(30)
	req := &routerv1.EstimateRequest{Workload: routerv1.Workload_WORKLOAD_SCRIPT,
		ExpectedMinutes: &thirty}
	q, err := e.quote(t, req)
	eq(t, err, nil)
	opts := byPackage(q.GetOptions())
	// 610 s on boat at 18,000 an hour cost 3,050, which 10% takes to 3,355
	eq(t, offer(opts[smallPkg]), []any{int64(3355), true, ""})
	// An extension's 10 minutes cost 3,000 on boat, priced at 3,300, and two cover 30 minutes
	eq(t, opts[smallPkg].GetExtensionPackageId(), morePkg)
	eq(t, opts[smallPkg].GetExtensionsNeeded(), uint32(2))
	eq(t, opts[smallPkg].GetTotalPriceMicros(), int64(3355+2*3300))
	// 1,810 s cost 9,050, priced at 9,955
	eq(t, offer(opts[longPkg]), []any{int64(9955), true, ""})
	eq(t, offer(opts[gpuPkg]), []any{int64(0), false, "feature_unavailable"})
	eq(t, e.price(t, smallPkg, nil).GetPriceMicros(), int64(3355))
	// With boat down 615 s on e2b at 133,200 an hour cost 22,755, priced at 25,031
	s.down("boat")
	q, err = e.quote(t, req)
	eq(t, err, nil)
	small := byPackage(q.GetOptions())[smallPkg]
	eq(t, offer(small), []any{int64(25031), true, ""})
	// An extension's 10 minutes cost 22,200 on e2b, priced at 24,420
	eq(t, small.GetTotalPriceMicros(), int64(25031+2*24420))
	eq(t, e.price(t, smallPkg, nil).GetPriceMicros(), int64(25031))
}

func TestEstimateStoresQuotes(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	opts := liveOptions(s)
	opts.estimatorTune = func(c *config.Estimator) { c.StoredPerMinute = 1 }
	e := newEnv(t, opts)
	q, err := e.quote(t, &routerv1.EstimateRequest{})
	eq(t, err, nil)
	// The GPU package lands nowhere and an extension never starts, so neither has a quote
	eq(t, e.quotes(t, q.GetEstimateId()), map[string]store.Quote{
		smallPkg: {PackageID: smallPkg, Provider: "boat", SizeName: "small", CostMicros: 3050,
			PriceMicros: 3355},
		longPkg: {PackageID: longPkg, Provider: "boat", SizeName: "small", CostMicros: 9050,
			PriceMicros: 9955},
	})
	// Past the stored-rows bucket an answer has no id and stores no quote
	unstored, err := e.quote(t, &routerv1.EstimateRequest{EntryCommand: "make"})
	eq(t, err, nil)
	eq(t, unstored.GetEstimateId(), "")
	var n int
	eq(t, e.pool.QueryRow(t.Context(), "select count(*) from price_quotes").Scan(&n), nil)
	eq(t, n, 2)

	// A fixed package is quoted at its price on the server it would start on
	fixed := newEnv(t, options{estimator: true})
	q, err = fixed.quote(t, &routerv1.EstimateRequest{})
	eq(t, err, nil)
	eq(t, fixed.quotes(t, q.GetEstimateId()), map[string]store.Quote{
		smallPkg: {PackageID: smallPkg, Provider: "local", SizeName: "small", CostMicros: 167,
			PriceMicros: smallPrice},
		longPkg: {PackageID: longPkg, Provider: "local", SizeName: "small", CostMicros: 500,
			PriceMicros: longPrice},
	})
}

func TestEstimateReusedRowRequotes(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"boxd", boatRate}, rate{"e2b", e2bRate})
	e := newEnv(t, liveOptions(s))
	req := &routerv1.EstimateRequest{Workload: routerv1.Workload_WORKLOAD_TESTS}
	first, err := e.quote(t, req)
	eq(t, err, nil)
	eq(t, e.quotes(t, first.GetEstimateId())[smallPkg].Provider, "boat")
	// boxd bills what boat does, so the same prices answer again from the same row
	s.down("boat")
	again, err := e.quote(t, req)
	eq(t, err, nil)
	eq(t, again.GetEstimateId(), first.GetEstimateId())
	eq(t, e.quotes(t, again.GetEstimateId())[smallPkg], store.Quote{PackageID: smallPkg,
		Provider: "boxd", SizeName: "small", CostMicros: 3050, PriceMicros: 3355})
	// With boxd down too the quote is the dearer server's
	s.down("boxd")
	dear, err := e.quote(t, req)
	eq(t, err, nil)
	eq(t, e.quotes(t, dear.GetEstimateId())[smallPkg], store.Quote{PackageID: smallPkg,
		Provider: "e2b", SizeName: "small", CostMicros: 22755, PriceMicros: 25031})
	eq(t, e.lockedPrice(t, smallPkg, dear.GetEstimateId()).GetPriceMicros(), int64(25031))
}

// minutesOf is an expected_minutes argument
func minutesOf(n uint32) *uint32 { return &n }

// windowOf is what an Estimate option says of its window
func windowOf(o *routerv1.PackageOption) []any {
	return []any{o.GetWindowMinutes(), o.GetWindowPriceMicros(), o.GetMaxWindowMinutes()}
}

// trio is what an Estimate option says of the 10-minute start and its extensions
func trio(o *routerv1.PackageOption) []any {
	return []any{o.GetFits(), o.GetExtensionsNeeded(), o.GetExtensionPackageId(),
		o.GetTotalPriceMicros()}
}

// scriptQuote quotes script work of expected minutes, none when nil
func (e *env) scriptQuote(t *testing.T, minutes *uint32) *routerv1.EstimateResponse {
	t.Helper()
	q, err := e.quote(t, &routerv1.EstimateRequest{Workload: routerv1.Workload_WORKLOAD_SCRIPT,
		ExpectedMinutes: minutes})
	if err != nil {
		t.Fatalf("estimate: %v", err)
	}
	return q
}

// windowQuotes reads the stored window quotes of an estimate by package and minutes
func (e *env) windowQuotes(t *testing.T, estimateID string) map[string]store.Quote {
	t.Helper()
	rows, err := e.pool.Query(t.Context(), `select package_id, minutes, provider, size_name,
		cost_micros, price_micros, hourly_micros from price_window_quotes
		where estimate_id = $1`, uuid.MustParse(estimateID))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Quote{}
	for rows.Next() {
		var q store.Quote
		if err := rows.Scan(&q.PackageID, &q.Minutes, &q.Provider, &q.SizeName, &q.CostMicros,
			&q.PriceMicros, &q.HourlyMicros); err != nil {
			t.Fatal(err)
		}
		out[q.PackageID+"/"+strconv.Itoa(q.Minutes)] = q
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestEstimateWindowFields(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	e := newEnv(t, liveOptions(s))
	small := func(minutes *uint32) *routerv1.PackageOption {
		return byPackage(e.scriptQuote(t, minutes).GetOptions())[smallPkg]
	}
	// boat's 3,610 s cost 18,050, priced at 19,855, and the start is still its 10 minutes
	o := small(minutesOf(60))
	eq(t, windowOf(o), []any{uint32(60), int64(19855), uint32(120)})
	eq(t, offer(o), []any{int64(3355), true, ""})
	eq(t, o.GetMinutes(), uint32(10))
	eq(t, trio(o), []any{true, uint32(5), morePkg, int64(3355 + 5*3300)})
	// 41 minutes take 50: 3,010 s cost 15,050, priced at 16,555
	eq(t, windowOf(small(minutesOf(41))), []any{uint32(50), int64(16555), uint32(120)})
	// 200 minutes stop at the longest window, 7,210 s priced at 39,655, and 19 extensions follow
	o = small(minutesOf(200))
	eq(t, windowOf(o), []any{uint32(120), int64(39655), uint32(120)})
	eq(t, trio(o), []any{true, uint32(19), morePkg, int64(3355 + 19*3300)})
	// No expected minutes is the package's own start
	eq(t, windowOf(small(nil)), []any{uint32(10), int64(3355), uint32(120)})
	// A window of the 30-minute package is in its own steps
	long := byPackage(e.scriptQuote(t, minutesOf(41)).GetOptions())[longPkg]
	eq(t, windowOf(long), []any{uint32(60), int64(19855), uint32(120)})

	// On a per-node server the window is priced at the node's hour, which its row keeps
	hour := &atomic.Int64{}
	hour.Store(280_000)
	lium := perNode{Provider: local.New(local.Options{Name: "lium", Root: t.TempDir(),
		Sizes: []provider.Size{l4Node}, Increment: time.Second}), quote: hour}
	reg, err := provider.NewRegistry([]provider.Provider{lium}, provider.Features{})
	if err != nil {
		t.Fatal(err)
	}
	gpu := newEnv(t, options{
		apiCatalog: liveCatalog, apiEngine: placement.New(reg, placement.NewTracker(time.Now), nil),
		apiRule: &tenPercent, quoteHold: 45 * time.Minute, quoteRise: 30_000, estimator: true,
	})
	q := gpu.scriptQuote(t, minutesOf(60))
	// The node's hour for the whole window and its 7-minute start once: 312,667, so 343,934
	eq(t, windowOf(byPackage(q.GetOptions())[gpuPkg]),
		[]any{uint32(60), int64(343_934), uint32(110)})
	held, ok, err := gpu.store.QuoteFor(t.Context(), uuid.MustParse(q.GetEstimateId()), gpuPkg,
		60, time.Hour)
	eq(t, []any{ok, err}, []any{true, nil})
	eq(t, []any{held.Provider, held.PriceMicros, held.HourlyMicros},
		[]any{"lium", int64(343_934), int64(280_000)})
}

func TestEstimateMaxWindowPerServer(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	s.limit("e2b", time.Hour)
	e := newEnv(t, liveOptions(s))
	// Only the 1-hour e2b is free: 55 minutes before the slack hold 50
	s.down("boat")
	q := e.scriptQuote(t, minutesOf(60))
	o := byPackage(q.GetOptions())[smallPkg]
	// e2b's 3,015 s cost 111,555, priced at 122,711
	eq(t, windowOf(o), []any{uint32(50), int64(122_711), uint32(50)})
	eq(t, []any{o.GetFits(), o.GetShortOn()},
		[]any{false, []routerv1.Dimension{routerv1.Dimension_DIMENSION_MINUTES}})
	warned := false
	for _, w := range q.GetWarnings() {
		warned = warned || w.GetCode() == routerv1.WarningCode_WARNING_CODE_PAST_MAX_LIFETIME
	}
	eq(t, warned, true)
	eq(t, len(e.windowQuotes(t, q.GetEstimateId())), 1)

	// No server is free: no longest window, and the window and its price come from the landings
	s.down("e2b")
	q = e.scriptQuote(t, minutesOf(60))
	o = byPackage(q.GetOptions())[smallPkg]
	eq(t, windowOf(o), []any{uint32(60), int64(19855), uint32(0)})
	eq(t, offer(o), []any{int64(3355), false, "no_candidate"})
	// boat's lifetime still counts the extensions
	eq(t, trio(o), []any{true, uint32(5), morePkg, int64(3355 + 5*3300)})
	eq(t, e.windowQuotes(t, q.GetEstimateId()), map[string]store.Quote{})
}

func TestEstimateRunCapsMarkPackagesNoServerTakes(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	e := newEnv(t, liveOptions(s))
	q := e.scriptQuote(t, minutesOf(60))
	var raw []byte
	if err := e.pool.QueryRow(t.Context(), `select inputs from estimates where id = $1`,
		uuid.MustParse(q.GetEstimateId())).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var in struct {
		RunCaps map[string]int `json:"run_caps"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatal(err)
	}
	// No CPU server takes the GPU package, so its cap is 0, not its own 10 minutes
	eq(t, []any{in.RunCaps[gpuPkg], in.RunCaps[smallPkg] >= 120}, []any{0, true})
}

func TestEstimateStoresWindowQuotes(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	e := newEnv(t, liveOptions(s))
	q := e.scriptQuote(t, minutesOf(60))
	id := q.GetEstimateId()
	eq(t, e.quotes(t, id), map[string]store.Quote{
		smallPkg: {PackageID: smallPkg, Provider: "boat", SizeName: "small", CostMicros: 3050,
			PriceMicros: 3355},
		longPkg: {PackageID: longPkg, Provider: "boat", SizeName: "small", CostMicros: 9050,
			PriceMicros: 9955},
	})
	eq(t, e.windowQuotes(t, id), map[string]store.Quote{
		smallPkg + "/60": {PackageID: smallPkg, Minutes: 60, Provider: "boat", SizeName: "small",
			CostMicros: 18050, PriceMicros: 19855, HourlyMicros: boatRate},
		longPkg + "/60": {PackageID: longPkg, Minutes: 60, Provider: "boat", SizeName: "small",
			CostMicros: 18050, PriceMicros: 19855, HourlyMicros: boatRate},
	})
	// A window of the package's own minutes is its own row alone
	for _, minutes := range []*uint32{nil, minutesOf(10)} {
		own := e.scriptQuote(t, minutes)
		eq(t, len(e.quotes(t, own.GetEstimateId())), 2)
		eq(t, e.windowQuotes(t, own.GetEstimateId()), map[string]store.Quote{})
	}
	// A window no server takes now stores nothing
	s.down("boat")
	s.down("e2b")
	busy := e.scriptQuote(t, minutesOf(60))
	eq(t, byPackage(busy.GetOptions())[smallPkg].GetWindowMinutes(), uint32(60))
	eq(t, e.windowQuotes(t, busy.GetEstimateId()), map[string]store.Quote{})
}

func TestEstimateWithoutEstimatorFillsOnlyMaxWindow(t *testing.T) {
	s := newServers(t, rate{"boat", boatRate}, rate{"e2b", e2bRate})
	opts := liveOptions(s)
	opts.estimator = false
	e := newEnv(t, opts)
	q := e.scriptQuote(t, minutesOf(60))
	eq(t, q.GetEstimateId(), "")
	got := byPackage(q.GetOptions())
	eq(t, windowOf(got[smallPkg]), []any{uint32(0), int64(0), uint32(120)})
	eq(t, windowOf(got[longPkg]), []any{uint32(0), int64(0), uint32(120)})
	eq(t, windowOf(got[gpuPkg]), []any{uint32(0), int64(0), uint32(0)})
	eq(t, e.rowCounts(t)[`"public"."price_window_quotes"`], int64(0))
}

func TestEstimateFixedPackageWindow(t *testing.T) {
	e := newEnv(t, options{estimator: true})
	q := e.scriptQuote(t, minutesOf(30))
	got := byPackage(q.GetOptions())
	// Three steps of the fixed 50,000 start
	eq(t, windowOf(got[smallPkg]), []any{uint32(30), int64(150_000), uint32(120)})
	eq(t, windowOf(got[longPkg]), []any{uint32(30), int64(longPrice), uint32(120)})
	eq(t, e.windowQuotes(t, q.GetEstimateId())[smallPkg+"/30"].PriceMicros, int64(150_000))
}
