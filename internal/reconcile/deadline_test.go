package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// reading is a provider that answers every Inspect with one reading and counts them
type reading struct {
	provider.Provider
	name     string
	st       provider.Status
	err      error
	inspects int
}

func (r *reading) Name() string { return r.name }

func (r *reading) Inspect(context.Context, provider.Ref) (provider.Status, error) {
	r.inspects++
	return r.st, r.err
}

// fields are an end's evidence, decoded
func fields(t *testing.T, e saga.End) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(e.Evidence, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestDeadlineCheckFor(t *testing.T) {
	wall := time.Now().UTC()
	deadline := wall.Add(-10 * time.Second)
	due := func(prov string) store.Placement {
		return store.Placement{
			Provider: prov, State: store.PlacementReady, Deadline: &deadline,
			ProviderRef: &provider.Ref{Provider: prov, ID: "vm-0123"},
		}
	}
	gone := func(reason string, since time.Time) provider.Status {
		return provider.Status{State: provider.StateGone, KillReason: reason, Since: since}
	}
	died := deadline.Add(-8 * time.Minute)
	check := func(t *testing.T, st provider.Status, err error, r Rules) (saga.End, bool, error) {
		t.Helper()
		self := &reading{name: "self", st: st, err: err}
		reg, rerr := provider.NewRegistry([]provider.Provider{self}, provider.Features{})
		if rerr != nil {
			t.Fatal(rerr)
		}
		e, ok, cerr := DeadlineCheckFor(reg, r)(t.Context(), due("self"))
		eq(t, self.inspects, 1)
		return e, ok, cerr
	}
	def := config.DefaultAbuse()

	t.Run("a reboot before the deadline is an outage from its death", func(t *testing.T) {
		e, ok, err := check(t, gone("host_reboot", died), nil, def)
		eq(t, []any{ok, err}, []any{true, error(nil)})
		eq(t, []any{e.Reason, e.Outage, e.FullRefund, e.DiedAt},
			[]any{saga.ReasonProviderFailed, true, false, died})
		f := fields(t, e)
		eq(t, []any{f["kill_reason"], f["source"], f["since"]},
			[]any{"host_reboot", "deadline", died.Format(time.RFC3339)})
	})
	t.Run("memory taken back asks for every order", func(t *testing.T) {
		e, ok, _ := check(t, gone("memory_reclaim", died), nil, def)
		eq(t, []any{ok, e.Outage, e.FullRefund}, []any{true, true, true})
	})
	t.Run("an operator's destroy of a ready VM keeps its alert", func(t *testing.T) {
		e, ok, _ := check(t, gone("destroyed", died), nil, def)
		eq(t, []any{ok, fields(t, e)["alert"]}, []any{true, store.AlertUnaskedKill})
	})
	for _, c := range []struct {
		name string
		st   provider.Status
		r    Rules
	}{
		{"a VM that died after its deadline lived its paid time",
			gone("host_reboot", deadline.Add(time.Minute)), def},
		{"a reading without a time of death", gone("host_reboot", time.Time{}), def},
		{"a running VM", provider.Status{State: provider.StateRunning}, def},
		{"a guest's own exit", gone("guest_exit", died), def},
		{"a crash a guest can cause", gone("vmm_crash", died), def},
		{"a degraded VM", provider.Status{State: provider.StateDegraded}, def},
	} {
		t.Run(c.name, func(t *testing.T) {
			e, ok, err := check(t, c.st, nil, c.r)
			eq(t, []any{ok, err, e.Reason}, []any{false, error(nil), ""})
		})
	}
	t.Run("a crash is an outage once self_crash_outage says so", func(t *testing.T) {
		r := def
		r.SelfCrashOutage = true
		_, ok, _ := check(t, gone("vmm_crash", died), nil, r)
		eq(t, ok, true)
	})
	t.Run("a failed reading answers its error", func(t *testing.T) {
		down := &provider.Error{Code: provider.CodeInternal, Err: errors.New("host down")}
		_, ok, err := check(t, provider.Status{}, down, def)
		eq(t, []any{ok, errors.Is(err, down)}, []any{false, true})
	})
	t.Run("any other provider is never inspected", func(t *testing.T) {
		lium := &reading{name: "lium", st: gone("host_reboot", died)}
		reg, err := provider.NewRegistry([]provider.Provider{lium}, provider.Features{})
		if err != nil {
			t.Fatal(err)
		}
		_, ok, err := DeadlineCheckFor(reg, def)(t.Context(), due("lium"))
		eq(t, []any{ok, err, lium.inspects}, []any{false, error(nil), 0})
	})
}

// The end Reconcile asks the saga for carries the verdict's outage and the reading's time of death
func TestEndOfCarriesTheOutage(t *testing.T) {
	deadline := now.Add(5 * time.Minute)
	p := store.Placement{
		Provider: "self", State: store.PlacementReady, Deadline: &deadline,
		ProviderRef: &provider.Ref{Provider: "self", ID: "vm-0123"},
	}
	died := now.Add(-2 * time.Minute)
	reading := func(reason string, since time.Time) *Observation {
		return &Observation{Source: "sweep", Status: provider.Status{
			State: provider.StateGone, KillReason: reason, Since: since,
		}}
	}
	o := reading("host_reboot", died)
	v := Classify("self", o.Status, LiveOf(p), now, config.DefaultAbuse())
	e := endOf(p, o, v, now)
	eq(t, []any{e.Reason, e.Outage, e.FullRefund, e.DiedAt},
		[]any{saga.ReasonProviderFailed, true, false, died})
	eq(t, fields(t, e)["source"], "sweep")

	o = reading("host_oom", died)
	v = Classify("self", o.Status, LiveOf(p), now, config.DefaultAbuse())
	e = endOf(p, o, v, now)
	eq(t, []any{e.Outage, e.FullRefund, e.DiedAt}, []any{true, true, died})

	// A server clock running fast cannot date a death after the router read it
	o = reading("host_reboot", now.Add(time.Minute))
	v = Classify("self", o.Status, LiveOf(p), now, config.DefaultAbuse())
	eq(t, endOf(p, o, v, now).DiedAt, now)

	// No time of death, or no outage, dates nothing
	o = reading("", time.Time{})
	v = Classify("self", o.Status, LiveOf(p), now, config.DefaultAbuse())
	eq(t, []any{endOf(p, o, v, now).Outage, endOf(p, o, v, now).DiedAt},
		[]any{true, time.Time{}})
	o = reading("vmm_crash", died)
	v = Classify("self", o.Status, LiveOf(p), now, config.DefaultAbuse())
	eq(t, []any{endOf(p, o, v, now).Outage, endOf(p, o, v, now).DiedAt},
		[]any{false, time.Time{}})
}
