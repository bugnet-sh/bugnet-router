package placement

import (
	"math"
	"slices"
	"sync"
	"time"
)

const (
	failureLimit    = 3
	failureWindow   = 60 * time.Second
	unhealthyFor    = 120 * time.Second
	readySampleSize = 50
	// readyWindow ages ready times as the shared rollup's default window does
	readyWindow = 15 * time.Minute
)

// readySample is one ready time and when it was recorded
type readySample struct {
	at time.Time
	d  time.Duration
}

type providerState struct {
	failures       []time.Time
	unhealthyUntil time.Time
	ready          []readySample
}

// Tracker records provider outcomes and implements Health, safe for concurrent use
type Tracker struct {
	mu     sync.Mutex
	now    func() time.Time
	states map[string]*providerState
}

// NewTracker builds a tracker that reads time from now
func NewTracker(now func() time.Time) *Tracker {
	return &Tracker{now: now, states: map[string]*providerState{}}
}

func (t *Tracker) state(name string) *providerState {
	s, ok := t.states[name]
	if !ok {
		s = &providerState{}
		t.states[name] = s
	}
	return s
}

// RecordReady stores a ready duration and clears the consecutive failure count
func (t *Tracker) RecordReady(name string, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(name)
	s.failures = nil
	s.ready = append(s.ready, readySample{at: t.now(), d: d})
	if len(s.ready) > readySampleSize {
		s.ready = s.ready[len(s.ready)-readySampleSize:]
	}
}

// RecordFailure counts a failure and marks the provider unhealthy after a quick run of them
func (t *Tracker) RecordFailure(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.state(name)
	now := t.now()
	s.failures = append(s.failures, now)
	if len(s.failures) > failureLimit {
		s.failures = s.failures[len(s.failures)-failureLimit:]
	}
	if len(s.failures) == failureLimit && now.Sub(s.failures[0]) <= failureWindow {
		s.unhealthyUntil = now.Add(unhealthyFor)
	}
}

// Healthy reports whether the provider may be tried now
func (t *Tracker) Healthy(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.states[name]
	return !ok || !t.now().Before(s.unhealthyUntil)
}

// ReadySamples is how many ready durations of the last window the tracker holds for name
func (t *Tracker) ReadySamples(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.recent(name))
}

// recent are name's ready durations of the last window, the caller holding mu
func (t *Tracker) recent(name string) []time.Duration {
	s, ok := t.states[name]
	if !ok {
		return nil
	}
	var out []time.Duration
	for _, r := range s.ready {
		if t.now().Sub(r.at) < readyWindow {
			out = append(out, r.d)
		}
	}
	return out
}

// ReadyP95 is the nearest-rank 95th percentile of the last window's ready durations, 0 for none
func (t *Tracker) ReadyP95(name string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	sorted := t.recent(name)
	if len(sorted) == 0 {
		return 0
	}
	slices.Sort(sorted)
	rank := int(math.Ceil(0.95 * float64(len(sorted))))
	return sorted[rank-1]
}
