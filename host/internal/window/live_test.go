package window

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// TestPinnedFirecrackerVersion reads the pinned firecracker as the core does at start (R39)
func TestPinnedFirecrackerVersion(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	var pins []byte
	var err error
	for _, p := range []string{"../deploy-host/pins.conf", "../../../deploy/host/pins.conf"} {
		if pins, err = os.ReadFile(p); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^FC_VERSION=(\S+)$`).FindSubmatch(pins)
	if m == nil {
		t.Fatal("pins.conf has no FC_VERSION")
	}
	bin := filepath.Join(os.Getenv("BUGNET_HOST_BIN"), "firecracker")
	got, err := BinaryVersion(context.Background(), bin)
	if err != nil {
		t.Fatal(err)
	}
	if want := CleanVersion(string(m[1])); got != want {
		t.Errorf("%s --version reads %q, pins.conf pins %q", bin, got, want)
	}
	// the version a create records leaves nothing pending under a mark of itself
	if Pending(false, string(m[1])+"\n", []string{got}) {
		t.Errorf("a VM on %s reads pending under a mark of %s", got, m[1])
	}
	t.Logf("%s --version reads %s", bin, got)
}
