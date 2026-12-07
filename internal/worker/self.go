package worker

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/riverqueue/river"

	"github.com/bugnet-sh/bugnet-router/internal/jobargs"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/self"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/wallets"
)

const (
	// selfProvider is the provider whose daemon the self jobs read and feed
	selfProvider = "self"
	// selfWindowEvery is how often self_window reads the daemon's newest report
	selfWindowEvery = time.Minute
	// selfCertPushEvery is how often self_cert_push hands the relay its pair
	selfCertPushEvery = 24 * time.Hour
	// windowCordon is the cordon reason the daemon gives at its patch window
	windowCordon = "window"
	// selfWindowTimeout bounds one self_window run, under River's 3-minute rescue
	selfWindowTimeout = 150 * time.Second
	// windowEndsAtOnce bounds the placements one self_window run ends at the same time
	windowEndsAtOnce = 8
	// windowReadySlack lists a placement its saga made ready a moment ahead of the worker's clock
	windowReadySlack = time.Minute
	// sourceSelfWindow names the window job as the source of an end's evidence
	sourceSelfWindow = "self_window"
	// reportFresh is how old a report may be and still be a reading of the daemon now
	reportFresh = 30 * time.Second
	// beatGap is the least time between two beats, under the job's minute so no late run skips one
	beatGap = 50 * time.Second
	// certPushTimeout bounds one self_cert_push run
	certPushTimeout = 30 * time.Second
	// maxPairFile bounds each file of the relay's pair
	maxPairFile = 1 << 20
)

// The files bugnet-certs writes into the relay's directory
const (
	pairChain = "fullchain.pem"
	pairKey   = "key.pem"
)

type selfCertPushWorker struct {
	river.WorkerDefaults[jobargs.SelfCertPush]
	w *Worker
}

func (*selfCertPushWorker) Timeout(*river.Job[jobargs.SelfCertPush]) time.Duration {
	return certPushTimeout
}

func (cw *selfCertPushWorker) Work(ctx context.Context, _ *river.Job[jobargs.SelfCertPush]) error {
	return cw.w.pushSelfCert(ctx)
}

type selfWindowWorker struct {
	river.WorkerDefaults[jobargs.SelfWindow]
	w *Worker
}

func (*selfWindowWorker) Timeout(*river.Job[jobargs.SelfWindow]) time.Duration {
	return selfWindowTimeout
}

func (sw *selfWindowWorker) Work(ctx context.Context, _ *river.Job[jobargs.SelfWindow]) error {
	return sw.w.selfWindow(ctx)
}

// selfJobs are the jobs of a provider named self, by the daemon interfaces it has
func selfJobs(p provider.Provider) []periodicJob {
	if p.Name() != selfProvider {
		return nil
	}
	var out []periodicJob
	if _, ok := provider.As[provider.HostReporter](p); ok {
		out = append(out, periodicJob{selfWindowEvery, jobargs.SelfWindow{}})
	}
	if _, ok := provider.As[provider.GateCertPusher](p); ok {
		out = append(out, periodicJob{selfCertPushEvery, jobargs.SelfCertPush{}})
	}
	return out
}

// pushSelfCert hands the self relay its pair, a bad pair left to tomorrow and a refusal retried
func (w *Worker) pushSelfCert(ctx context.Context) error {
	p, ok := w.registry.Get(selfProvider)
	if !ok {
		return nil
	}
	pusher, ok := provider.As[provider.GateCertPusher](p)
	if !ok {
		return nil
	}
	// An empty directory would read the pair from the working directory
	if w.d.SelfCertDir == "" {
		w.log.Error("self_cert_push has no cert_dir to read the pair from")
		return nil
	}
	chain, key, err := readPair(w.d.SelfCertDir)
	if err != nil {
		w.log.Error("self_cert_push has no pair to send, it tries again tomorrow", "err", err)
		return nil
	}
	if err := pusher.PushGateCertificate(ctx, chain, key); err != nil {
		return fmt.Errorf("push the gate certificate to self: %w", err)
	}
	w.log.Info("self_cert_push sent the relay its certificate", "dir", w.d.SelfCertDir)
	return nil
}

// readPair reads the relay's chain and key from dir, refusing a pair that does not load together
func readPair(dir string) (chain, key []byte, err error) {
	if chain, err = readPairFile(filepath.Join(dir, pairChain)); err != nil {
		return nil, nil, err
	}
	if key, err = readPairFile(filepath.Join(dir, pairKey)); err != nil {
		return nil, nil, err
	}
	// The error names the fault, never the key's bytes
	if _, err := tls.X509KeyPair(chain, key); err != nil {
		return nil, nil, fmt.Errorf("the pair in %s does not load: %w", dir, err)
	}
	return chain, key, nil
}

// readPairFile reads one regular file of at most maxPairFile bytes
func readPairFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxPairFile+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if len(b) > maxPairFile {
		return nil, fmt.Errorf("%s is over %d bytes", path, maxPairFile)
	}
	return b, nil
}

// selfWindow beats after a good self reading and ends live self placements at the patch window
func (w *Worker) selfWindow(ctx context.Context) error {
	p, ok := w.registry.Get(selfProvider)
	if !ok {
		return nil
	}
	reporter, ok := provider.As[provider.HostReporter](p)
	if !ok {
		return nil
	}
	r, reached := reporter.HostReport()
	now := w.now()
	// A report counts only as a reading that reached the daemon a moment ago
	age := now.Sub(r.At)
	if !reached || r.At.IsZero() || age < 0 || age > reportFresh {
		return nil
	}
	if goodReading(r) {
		w.beat(ctx, now)
	}
	if !r.Cordoned || r.CordonReason != windowCordon {
		return nil
	}
	return w.endForWindow(ctx, r)
}

// goodReading reports whether the clocks agree as admission reads them and no cordon but a window
func goodReading(r provider.HostReport) bool {
	// A skew stops every start yet is no daemon problem line, so only this rule pages it
	return self.ClockOf(r.Skew, r.Slack, r.MaxSkew) == self.ClockInStep &&
		(!r.Cordoned || r.CordonReason == windowCordon)
}

// beat sends the heartbeat GET at most once in beatGap, never naming its address in a log
func (w *Worker) beat(ctx context.Context, now time.Time) {
	if w.d.SelfHeartbeatURL == "" {
		return
	}
	w.beatMu.Lock()
	// A clock stepped back counts as time gone by, so a step never silences the beat
	if gap := now.Sub(w.lastBeat); !w.lastBeat.IsZero() && gap >= 0 && gap < beatGap {
		w.beatMu.Unlock()
		return
	}
	w.lastBeat = now
	w.beatMu.Unlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.d.SelfHeartbeatURL, nil)
	if err != nil {
		w.log.Error("the self heartbeat address makes no request", "err", redact(err))
		return
	}
	resp, err := w.http.Do(req)
	if err != nil {
		w.log.Warn("the self heartbeat failed", "err", redact(err))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainedBytes))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		w.log.Warn("the self heartbeat was refused", "status", resp.StatusCode)
	}
}

// endForWindow ends each ready self placement as a refunded operator end, a few at once
func (w *Worker) endForWindow(ctx context.Context, r provider.HostReport) error {
	ready, err := w.store.ReadySandboxes(ctx, selfProvider, w.now().Add(windowReadySlack))
	if err != nil {
		return err
	}
	if len(ready) == 0 {
		return nil
	}
	evidence, err := json.Marshal(map[string]string{
		"provider": selfProvider, "source": sourceSelfWindow, "cordon_reason": r.CordonReason,
	})
	if err != nil {
		return err
	}
	w.log.Warn("self is cordoned for its patch window, ending its live placements",
		"placements", len(ready))
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		failed []error
	)
	slots := make(chan struct{}, windowEndsAtOnce)
	left := 0
	for i, rs := range ready {
		slots <- struct{}{}
		if !roomForEnd(ctx) {
			<-slots
			left = len(ready) - i
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			_, err := w.saga.End(ctx, rs.PlacementID, saga.End{
				Reason: saga.ReasonOperator, Refundable: true, Actor: wallets.ActorRouter,
				Evidence: evidence,
			})
			// One the owner stopped since the listing is no longer live
			gone := errors.Is(err, saga.ErrNotReady) || errors.Is(err, saga.ErrAlreadyEnded)
			if err == nil || gone {
				return
			}
			mu.Lock()
			failed = append(failed, fmt.Errorf("end placement %s: %w", rs.PlacementID, err))
			mu.Unlock()
		})
	}
	wg.Wait()
	if left > 0 {
		w.log.Warn("self_window ran out of time, the next run ends the rest", "left", left)
	}
	return errors.Join(failed...)
}
