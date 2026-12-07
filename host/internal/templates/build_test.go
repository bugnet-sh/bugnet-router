package templates

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

func TestBuildRefusesWhatItCannotUse(t *testing.T) {
	agent := func(context.Context, agentwire.Request,
		func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{}, nil
	}
	good := Boot{ID: "2026.12.1/2x2", Size: hostcfg.Size{Name: "2x2", VCPU: 2, MemoryMiB: 2048},
		Agent: agent, Jail: os.Stdin, UID: 200511, Kernel: "/opt/bugnet/host/current/vmlinux",
		Dir:   "/var/lib/bugnet-host/templates/2026.12.1/2x2",
		Stage: "/var/lib/bugnet-host/templates"}
	if err := good.check(); err == nil || !strings.Contains(err.Error(), "VMM") {
		t.Fatalf("a build with no VMM: %v", err)
	}
	for name, bad := range map[string]func(b *Boot){
		"root uid":      func(b *Boot) { b.UID = 0 },
		"no vCPU":       func(b *Boot) { b.Size.VCPU = 0 },
		"relative dir":  func(b *Boot) { b.Dir = "templates/2x2" },
		"dotted stage":  func(b *Boot) { b.Stage = "/var/lib/../tmp" },
		"no agent":      func(b *Boot) { b.Agent = nil },
		"kernel on rel": func(b *Boot) { b.Kernel = "vmlinux" },
	} {
		b := good
		bad(&b)
		if err := b.check(); err == nil {
			t.Errorf("%s: a build passed its check", name)
		}
	}
}

func TestRunWantsExitZero(t *testing.T) {
	answer := envelope.End{HasExit: true, Exit: 1}
	agent := func(_ context.Context, req agentwire.Request,
		_ func(envelope.Envelope) error) (envelope.End, error) {
		if req.Call != agentwire.CallExec || len(req.Argv) == 0 {
			t.Errorf("request %+v", req)
		}
		return answer, nil
	}
	if err := run(context.Background(), agent, "head", "-c", "1", "/dev/random"); err == nil {
		t.Error("exit 1 read as success")
	}
	answer = envelope.End{HasExit: true}
	if err := run(context.Background(), agent, "sync"); err != nil {
		t.Errorf("exit 0: %v", err)
	}
	answer = envelope.End{Code: envelope.CodeInternal}
	if err := run(context.Background(), agent, "sync"); err == nil {
		t.Error("an internal end read as success")
	}
}
