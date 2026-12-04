package reconcile

import (
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// every row of spec 2.8 for self, with both values of each self setting
func TestClassifySelf(t *testing.T) {
	def := config.DefaultAbuse()
	grace := def.DegradedGrace
	spell := func(ago time.Duration) Live {
		l := ready()
		l.DegradedSince = now.Add(-ago)
		return l
	}
	terminating := ready()
	terminating.State = store.PlacementTerminating
	late := Live{State: store.PlacementReady, Deadline: now.Add(-time.Minute)}
	atDeadline := Live{State: store.PlacementReady, Deadline: now}
	with := func(f func(r *Rules)) Rules {
		r := config.DefaultAbuse()
		f(&r)
		return r
	}
	crashOutage := with(func(r *Rules) { r.SelfCrashOutage = true })
	abuseBlocks := with(func(r *Rules) { r.SelfAbuse = "abuse" })
	degradedExits := with(func(r *Rules) { r.SelfDegraded = "sandbox_exited" })
	gone := func(reason string) provider.Status { return status("gone", "", reason) }
	goneSince := func(reason string, since time.Time) provider.Status {
		st := gone(reason)
		st.Since = since
		return st
	}

	none := Verdict{}
	exited := Verdict{Class: ClassSandboxExited}
	failed := Verdict{Class: ClassProviderFailed}
	outage := Verdict{Class: ClassProviderFailed, Outage: true}
	full := Verdict{Class: ClassProviderFailed, Outage: true, FullRefund: true}

	rows := []struct {
		name  string
		st    provider.Status
		live  Live
		rules Rules
		want  Verdict
	}{
		{"running", status("running", "", ""), ready(), def, none},
		{"starting", status("starting", "", ""), ready(), def, none},

		{"degraded, no spell yet", status("degraded", "", ""), ready(), def,
			Verdict{Recheck: grace}},
		{"degraded inside the grace", status("degraded", "", ""), spell(grace / 3), def,
			Verdict{Recheck: grace - grace/3}},
		{"degraded past the grace", status("degraded", "", ""), spell(2 * grace), def, failed},
		{"degraded past the grace as sandbox_exited", status("degraded", "", ""),
			spell(2 * grace), degradedExits, exited},

		{"guest_exit", gone("guest_exit"), ready(), def, exited},
		{"guest_exit before the deadline", goneSince("guest_exit", now.Add(-time.Minute)),
			ready(), def, exited},

		{"lifetime at the deadline", gone("lifetime"), atDeadline, def, exited},
		{"lifetime after the deadline", gone("lifetime"), late, def, exited},
		{"lifetime after the deadline, ended after it", goneSince("lifetime", now),
			late, def, exited},
		{"lifetime before the deadline", gone("lifetime"), ready(), def, outage},
		{"lifetime seen late, ended before the deadline",
			goneSince("lifetime", now.Add(-2*time.Minute)), late, def, outage},
		{"lifetime early by a fast server clock", goneSince("lifetime", now.Add(6*time.Minute)),
			ready(), def, outage},
		{"lifetime with no deadline", gone("lifetime"), Live{State: store.PlacementReady},
			def, exited},

		{"destroyed while ready", gone("destroyed"), ready(), def,
			Verdict{Class: ClassProviderFailed, Outage: true, Alert: store.AlertUnaskedKill}},
		{"destroyed past the deadline while ready", gone("destroyed"), late, def,
			Verdict{Class: ClassProviderFailed, Outage: true, Alert: store.AlertUnaskedKill}},
		{"destroyed after our own stop", gone("destroyed"), terminating, def, exited},

		{"host_reboot", gone("host_reboot"), ready(), def, outage},
		{"host_reboot past the deadline", gone("host_reboot"), late, def, outage},
		{"daemon_lost", gone("daemon_lost"), ready(), def, outage},
		{"create_failed", gone("create_failed"), ready(), def, outage},
		{"disk_failed", gone("disk_failed"), ready(), def, outage},
		{"no reason", gone(""), ready(), def, outage},
		{"no reason while terminating", gone(""), terminating, def, outage},

		{"vmm_crash", gone("vmm_crash"), ready(), def, failed},
		{"oom", gone("oom"), ready(), def, failed},
		{"vmm_crash with self_crash_outage", gone("vmm_crash"), ready(), crashOutage, outage},
		{"oom with self_crash_outage", gone("oom"), ready(), crashOutage, outage},

		{"memory_reclaim", gone("memory_reclaim"), ready(), def, full},
		{"host_oom", gone("host_oom"), ready(), def, full},
		{"memory_reclaim past the deadline", gone("memory_reclaim"), late, def, full},

		{"abuse_scan", gone("abuse_scan"), ready(), def, Verdict{Class: ClassControlLost}},
		{"abuse_flood", gone("abuse_flood"), ready(), def, Verdict{Class: ClassControlLost}},
		{"abuse_mining", gone("abuse_mining"), ready(), def, Verdict{Class: ClassControlLost}},
		{"abuse_spoof", gone("abuse_spoof"), ready(), def, Verdict{Class: ClassControlLost}},
		{"abuse_scan as abuse", gone("abuse_scan"), ready(), abuseBlocks,
			Verdict{Class: ClassAbuse}},
		{"abuse_flood as abuse", gone("abuse_flood"), ready(), abuseBlocks,
			Verdict{Class: ClassAbuse}},
		{"abuse_mining as abuse", gone("abuse_mining"), ready(), abuseBlocks,
			Verdict{Class: ClassAbuse}},
		{"abuse_spoof as abuse", gone("abuse_spoof"), ready(), abuseBlocks,
			Verdict{Class: ClassAbuse}},
		{"abuse_scan while terminating", gone("abuse_scan"), terminating, abuseBlocks,
			Verdict{Class: ClassAbuse}},

		{"a reason this router does not know", gone("cosmic_ray"), ready(), def, failed},
		{"stopped is never sent", status("stopped", "", ""), ready(), def, none},
		{"failed is never sent", status("failed", "", ""), ready(), def, none},
	}
	for _, c := range rows {
		t.Run(c.name, func(t *testing.T) {
			eq(t, Classify("self", c.st, c.live, now, c.rules), c.want)
		})
	}
}

// only self rows set Outage or FullRefund, so every other provider keeps today's refunds
func TestOnlySelfSetsOutage(t *testing.T) {
	r := config.DefaultAbuse()
	r.SelfCrashOutage = true
	for _, prov := range []string{"e2b", "boat", "boxd", "koyeb", "lium", "hf", "local"} {
		for _, reason := range []string{"", "host_reboot", "memory_reclaim", "oom", "lifetime"} {
			v := Classify(prov, status("gone", "", reason), ready(), now, r)
			if v.Outage || v.FullRefund {
				t.Errorf("%s gone %q gave %+v", prov, reason, v)
			}
		}
	}
}
