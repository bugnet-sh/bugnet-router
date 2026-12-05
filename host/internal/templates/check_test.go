package templates

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func probeOut(rand, machine, boot, key string) []byte {
	return fmt.Appendf(nil, "tmp=1777 0\nrand=%s\nmachine=%s\nboot=%s\nhostname=bugnet\n"+
		"hosts=1\nhostkey=%s\n", rand, machine, boot, key)
}

func TestParseProbeIsStrict(t *testing.T) {
	good := probeOut(strings.Repeat("a", 64), "m1", "b1", "AAAA1")
	p, err := ParseProbe(good)
	if err != nil {
		t.Fatal(err)
	}
	if p.Tmp != "1777 0" || p.HostKey != "AAAA1" || len(p.ImageProblems()) != 0 {
		t.Errorf("probe %+v, problems %v", p, p.ImageProblems())
	}
	for name, bad := range map[string][]byte{
		"a line twice":  append(good, []byte("rand=x\n")...),
		"a line short":  []byte("tmp=1777 0\n"),
		"an extra line": append(good, []byte("extra=1\n")...),
		"no key":        append(good, []byte("plain\n")...),
	} {
		if _, err := ParseProbe(bad); err == nil {
			t.Errorf("%s parsed", name)
		}
	}
}

func TestComparePerField(t *testing.T) {
	r1, r2 := strings.Repeat("a", 64), strings.Repeat("b", 64)
	a, _ := ParseProbe(probeOut(r1, "m1", "b1", "k1"))
	if got := Compare(a, a); len(got) != 4 {
		t.Errorf("one clone against itself gave %v", got)
	}
	b, _ := ParseProbe(probeOut(r2, "m2", "b2", "k2"))
	if got := Compare(a, b); len(got) != 0 {
		t.Errorf("two different clones gave %v", got)
	}
	sameRand, _ := ParseProbe(probeOut(r1, "m2", "b2", "k2"))
	if got := Compare(a, sameRand); !slices.Equal(got,
		[]string{"two clones read the same random bytes"}) {
		t.Errorf("same random bytes gave %v", got)
	}
	noKeyA, _ := ParseProbe(probeOut(r1, "m1", "b1", ""))
	noKeyB, _ := ParseProbe(probeOut(r2, "m2", "b2", ""))
	if got := Compare(noKeyA, noKeyB); !slices.Equal(got, []string{NoHostKey}) {
		t.Errorf("no host keys gave %v", got)
	}
	bad, _ := ParseProbe([]byte("tmp=755 2\nrand=ab\nmachine=m\nboot=b\nhostname=localhost\n" +
		"hosts=0\nhostkey=k\n"))
	if got := bad.ImageProblems(); len(got) != 4 {
		t.Errorf("a bad clone gave %v", got)
	}
}

type fakeClones struct {
	outs  [][]byte
	ended []string
	n     int
	err   error
}

func (f *fakeClones) Clone(_ context.Context, version, size string) (string, error) {
	f.n++
	return fmt.Sprintf("vm-%s-%s-%d", version, size, f.n), nil
}

func (f *fakeClones) Exec(_ context.Context, _ string, argv []string) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	if len(argv) != 3 || argv[2] != ProbeScript {
		return nil, fmt.Errorf("argv %q", argv)
	}
	return f.outs[f.n-1], nil
}

func (f *fakeClones) End(_ context.Context, id string) error {
	f.ended = append(f.ended, id)
	return nil
}

func TestCheckEndsEveryClone(t *testing.T) {
	r1, r2 := strings.Repeat("a", 64), strings.Repeat("b", 64)
	f := &fakeClones{outs: [][]byte{probeOut(r1, "m1", "b1", "k1"), probeOut(r1, "m2", "b2",
		"k2")}}
	got, err := Check(context.Background(), f, "2026.12.1", "2x2")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"two clones read the same random bytes"}) {
		t.Errorf("problems %v", got)
	}
	if len(f.ended) != 2 {
		t.Errorf("ended %v", f.ended)
	}
	f = &fakeClones{outs: [][]byte{probeOut(r1, "m1", "b1", "k1"), probeOut(r2, "m2", "b2",
		"k2")}}
	if got, err := Check(context.Background(), f, "2026.12.1", "2x2"); err != nil ||
		len(got) != 0 {
		t.Errorf("two good clones gave %v %v", got, err)
	}
	f = &fakeClones{err: errors.New("helper died")}
	if _, err := Check(context.Background(), f, "2026.12.1", "2x2"); err == nil ||
		len(f.ended) != 1 {
		t.Errorf("a failed probe gave %v and ended %v", err, f.ended)
	}
}
