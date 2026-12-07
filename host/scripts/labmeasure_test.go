package scripts

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// TestLabMeasureRefusesBadLines checks lab-measure.sh parses and refuses a bad line before any work
func TestLabMeasureRefusesBadLines(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is not installed")
	}
	if out, err := exec.Command(bash, "-n", "lab-measure.sh").CombinedOutput(); err != nil {
		t.Fatalf("bash -n: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		args []string
		code int
		says string
	}{
		{nil, 2, "usage: lab-measure.sh"},
		{[]string{"nope"}, 2, "usage: lab-measure.sh"},
		{[]string{"touched", "--bogus"}, 2, "usage: lab-measure.sh"},
		{[]string{"density-s", "--max", "x"}, 1, "--max is a count, not x"},
	} {
		out, err := exec.Command(bash, append([]string{"lab-measure.sh"}, tc.args...)...).
			CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != tc.code {
			t.Errorf("%q exited %v, want %d\n%s", tc.args, err, tc.code, out)
		}
		if !strings.Contains(string(out), tc.says) {
			t.Errorf("%q printed %q, want %q", tc.args, out, tc.says)
		}
	}
}
