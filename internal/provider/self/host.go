package self

import (
	"context"
	"errors"
	"slices"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

const (
	// staleAfter is how old a reading may be and still admit a start
	staleAfter = 30 * time.Second
	// readTimeout bounds one Host call
	readTimeout = 10 * time.Second
)

// reading is one Host answer and when the router took it
type reading struct {
	at   time.Time
	host *hostv1.HostResponse
	// skew is how far the daemon's clock stood from the router's, either way
	skew time.Duration
	// slack is half the round trip, how far off skew may be
	slack time.Duration
}

// poll reads the daemon every PollEvery and when poked, until ctx ends
func (p *Provider) poll(ctx context.Context) {
	defer close(p.done)
	tick := time.NewTicker(p.s.PollEvery)
	defer tick.Stop()
	for {
		rctx, cancel := context.WithTimeout(ctx, readTimeout)
		_ = p.refresh(rctx)
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-p.kick:
		}
	}
}

// poke asks the poller for a reading now, a pending ask covering this one
func (p *Provider) poke() {
	select {
	case p.kick <- struct{}{}:
	default:
	}
}

// refresh takes one Host reading for the settings' image version and keeps it
func (p *Provider) refresh(ctx context.Context) error {
	_, err := p.read(ctx)
	return err
}

// read calls Host and keeps the answer as the newest reading
func (p *Provider) read(ctx context.Context) (*hostv1.HostResponse, error) {
	sent := p.now()
	host, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.HostResponse], error,
	) {
		return p.api.Host(ctx, connect.NewRequest(&hostv1.HostRequest{
			ImageVersion: p.s.ImageVersion,
		}))
	})
	got := p.now()
	if err == nil && host.GetNow() == nil {
		err = internal(errors.New("the daemon's reading has no clock"))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.reached = false
		return nil, err
	}
	// The daemon read its clock between the request and the answer, so skew counts from the middle
	at := sent.Add(got.Sub(sent) / 2)
	p.last = &reading{
		at: at, host: host, skew: host.GetNow().AsTime().Sub(at).Abs(), slack: got.Sub(at),
	}
	p.reached = true
	return host, nil
}

// newest is the newest reading that reached the daemon, nil before the first
func (p *Provider) newest() *reading {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last
}

// Clock is how a reading's clocks stand against the most skew sandboxes start under
type Clock int

const (
	// ClockInStep is a skew that stays within the bound with half the round trip added
	ClockInStep Clock = iota
	// ClockUnsure is a skew within the bound that half the round trip carries past it
	ClockUnsure
	// ClockSkewed is a skew past the bound on its own
	ClockSkewed
)

// ClockOf reads skew, off by up to slack, against most, the one rule admission and the beat share
func ClockOf(skew, slack, most time.Duration) Clock {
	switch {
	case skew > most:
		return ClockSkewed
	case skew+max(slack, 0) > most:
		return ClockUnsure
	}
	return ClockInStep
}

// Admits reports whether a fresh reading with the clocks in step lets a start of size live for life
func (p *Provider) Admits(size provider.Size, life time.Duration) bool {
	r := p.newest()
	if r == nil {
		return false
	}
	now := p.now()
	// A reading stamped after now outlived a step back of the router's clock, so it is stale too
	if age := now.Sub(r.at); age < 0 || age > staleAfter {
		return false
	}
	if ClockOf(r.skew, r.slack, p.s.MaxSkew) != ClockInStep || r.host.GetCordoned() {
		return false
	}
	i := slices.IndexFunc(r.host.GetSizes(), func(s *hostv1.SizeState) bool {
		return s.GetName() == size.Name
	})
	if i < 0 || !r.host.GetSizes()[i].GetTemplateReady() || !r.host.GetSizes()[i].GetAdmits() {
		return false
	}
	if drain, ok := drainAhead(r, now); ok && now.Add(life).After(drain) {
		return false
	}
	return true
}

// DrainIn is how long until a drain_by ahead, the most life Admits grants, false for none
func (p *Provider) DrainIn() (time.Duration, bool) {
	now := p.now()
	drain, ok := drainAhead(p.newest(), now)
	if !ok {
		return 0, false
	}
	return drain.Sub(now), true
}

// MaxUntil is the daemon's drain_by while it lies ahead, a past one ignored
func (p *Provider) MaxUntil(provider.Ref) (time.Time, bool) {
	return drainAhead(p.newest(), p.now())
}

// drainAhead is r's drain_by while it lies after now, false for none, a past one, or no reading
func drainAhead(r *reading, now time.Time) (time.Time, bool) {
	if r == nil {
		return time.Time{}, false
	}
	drain := timeOf(r.host.GetDrainBy())
	if !drain.After(now) {
		return time.Time{}, false
	}
	return drain, true
}

// ReadLimits reads the server's count cap and its live VMs, every deployment's included
func (p *Provider) ReadLimits(ctx context.Context) (provider.Limits, error) {
	host, err := p.read(ctx)
	if err != nil {
		return provider.Limits{}, err
	}
	return provider.Limits{
		MaxConcurrent: int(host.GetMaxVms()), Active: int(host.GetActive()),
	}, nil
}

// HostReport is the newest reading that reached the daemon, false while the last read failed
func (p *Provider) HostReport() (provider.HostReport, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.last == nil {
		return provider.HostReport{}, false
	}
	h := p.last.host
	return provider.HostReport{
		At: p.last.at, Problems: slices.Clone(h.GetProblems()), Cordoned: h.GetCordoned(),
		CordonReason: h.GetCordonReason(), DrainBy: timeOf(h.GetDrainBy()), Skew: p.last.skew,
		Slack: p.last.slack, MaxSkew: p.s.MaxSkew,
	}, p.reached
}
