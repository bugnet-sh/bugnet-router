package reconcile

import (
	"context"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
	"github.com/bugnet-sh/bugnet-router/internal/wallets"
)

// deadlineInspectTimeout bounds the deadline check's read, so a silent host delays an end briefly
const deadlineInspectTimeout = 10 * time.Second

// sourceDeadline names the deadline check as the source of an end's evidence
const sourceDeadline = "deadline"

// DeadlineCheckFor is the saga's deadline check, reading a self placement once (spec 2.7 item 13)
func DeadlineCheckFor(
	reg *provider.Registry, r Rules,
) func(context.Context, store.Placement) (saga.End, bool, error) {
	r = r.OrDefaults()
	return func(ctx context.Context, p store.Placement) (saga.End, bool, error) {
		// Only the self rows read an outage from the provider's own evidence
		if p.Provider != "self" || p.ProviderRef == nil || p.Deadline == nil || reg == nil {
			return saga.End{}, false, nil
		}
		prov, ok := reg.Get(p.Provider)
		if !ok {
			return saga.End{}, false, nil
		}
		ictx, cancel := context.WithTimeout(ctx, deadlineInspectTimeout)
		st, err := prov.Inspect(ictx, *p.ProviderRef)
		cancel()
		if err != nil {
			return saga.End{}, false, err
		}
		now := time.Now().UTC()
		o := &Observation{Status: st, Source: sourceDeadline}
		e := endOf(p, o, Classify(p.Provider, st, LiveOf(p), now, r), now)
		// A VM that died at or after its deadline had its paid time, so the deadline ends it
		if !e.Outage || e.DiedAt.IsZero() || !e.DiedAt.Before(*p.Deadline) {
			return saga.End{}, false, nil
		}
		return e, true, nil
	}
}

// endOf is the saga end a verdict on o calls for, an outage dated by its reading
func endOf(p store.Placement, o *Observation, v Verdict, now time.Time) saga.End {
	e := saga.End{
		Reason: string(v.Class), Actor: wallets.ActorRouter, Evidence: evidence(p, o, v),
		Outage: v.Outage, FullRefund: v.FullRefund,
	}
	if v.Outage && !o.Status.Since.IsZero() {
		e.DiedAt = endedAt(o.Status, now).UTC()
	}
	return e
}
