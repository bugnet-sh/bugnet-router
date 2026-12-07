package saga_test

import (
	"testing"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/saga"
)

// TestSelfProfileHasCA gives a self sandbox the Bugnet CA, a gate and every deny range in the VM
func TestSelfProfileHasCA(t *testing.T) {
	ca := testCA(t)
	b := saga.BootSettings{CAPEM: ca, CAVersion: 2}
	spec := saga.SetupSpecFor(b, "self", provider.Ref{ID: "vm-0123"}, "key", false)
	eq(t, spec.CAPEM, string(ca))
	eq(t, spec.CAVersion, 2)
	eq(t, spec.GateKey, "key")
	eq(t, spec.GateListen, ":29417")
	eq(t, spec.Phase, "")
	// The agent listens on vsock, so no port of the provider's own joins the deny list
	eq(t, spec.DenyPorts, []int{22, 2022, 29417})

	defaults, err := config.LoadFile(writeFile(t, t.TempDir(), "s.toml", "", 0o644))
	if err != nil {
		t.Fatal(err)
	}
	h := defaults.Hardening
	hb := saga.BootSettings{MailPorts: h.MailPorts, DenyRanges: h.DenyRanges, Harden: h.Rules}
	harden, ok := saga.HardenSpecFor(hb, "self")
	if !ok {
		t.Fatal("self runs no harden")
	}
	// rangesOutside stays false, so every range is blocked in the VM, IPv4 included
	eq(t, harden.DenyRanges, h.DenyRanges)
	eq(t, harden.NoGateway, true)
	eq(t, harden.MailPorts, []int{25, 465, 587})
}
