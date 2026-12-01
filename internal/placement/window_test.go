package placement

import (
	"errors"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

func TestLongestRun(t *testing.T) {
	const day = 24 * time.Hour
	for _, c := range []struct {
		name                string
		limit               time.Duration
		step, ceiling, want int
	}{
		{"none at ceiling 120", 0, 10, 120, 120},
		{"1 h", time.Hour, 10, 120, 50},
		{"2 h", 2 * time.Hour, 10, 120, 110},
		{"24 h less 10 min", day - 10*time.Minute, 10, 120, 120},
		{"30 days", 30 * day, 10, 120, 120},
		{"1 h step 1", time.Hour, 1, 120, 55},
		{"1 h step 30", time.Hour, 30, 120, 30},
		{"2 h step 75", 2 * time.Hour, 75, 120, 75},
		{"4 minutes", 4 * time.Minute, 10, 120, 0},
		{"ceiling 110 step 30", 0, 30, 110, 90},
		{"ceiling 110 step 30 on 30 days", 30 * day, 30, 110, 90},
		{"no step", time.Hour, 0, 120, 0},
	} {
		if got := LongestRun(c.limit, c.step, c.ceiling); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

func TestLongestRunMatchesFit(t *testing.T) {
	small := pkg(10, 100000)
	for _, c := range []struct {
		name  string
		limit time.Duration
		binds bool
	}{
		{"1 h", time.Hour, true},
		{"2 h", 2 * time.Hour, true},
		{"30 days", 30 * 24 * time.Hour, false},
		{"none", 0, false},
	} {
		p := capsProvider{
			Provider: newLocal(t, "p", 1000, time.Second),
			caps:     provider.Capabilities{MaxLifetime: c.limit},
		}
		e := engine(fakeHealth{}, p)
		run := LongestRun(c.limit, small.Minutes, 1440)
		w, ok := small.Window(run)
		if !ok {
			t.Fatalf("%s: window of %d refused", c.name, run)
		}
		if _, err := e.Candidates(Inputs{Package: w}); err != nil {
			t.Errorf("%s: the longest run %d does not fit: %v", c.name, run, err)
		}
		if !c.binds {
			continue
		}
		more, ok := small.Window(run + small.Minutes)
		if !ok {
			t.Fatalf("%s: window of %d refused", c.name, run+small.Minutes)
		}
		if _, err := e.Candidates(Inputs{Package: more}); !errors.Is(err, ErrNoCandidate) {
			t.Errorf("%s: one step past %d fits: %v", c.name, run, err)
		}
	}
}

func TestMaxWindowTakesTheLongestServer(t *testing.T) {
	month := capsProvider{
		Provider: newLocal(t, "month", 2000, time.Second),
		caps:     provider.Capabilities{MaxLifetime: 30 * 24 * time.Hour},
	}
	hour := capsProvider{
		Provider: newLocal(t, "hour", 1000, time.Second),
		caps:     provider.Capabilities{MaxLifetime: time.Hour},
	}
	e := engine(fakeHealth{}, month, hour)
	cs, err := e.Candidates(Inputs{Package: pkg(10, 100000)})
	if err != nil || len(cs) != 2 {
		t.Fatalf("candidates %v, %v", names(cs), err)
	}
	if got := e.MaxWindow(cs, 10, 120); got != 120 {
		t.Errorf("both servers: %d, want 120", got)
	}
	var short []Candidate
	for _, c := range cs {
		if c.Provider.Name() == "hour" {
			short = append(short, c)
		}
	}
	if got := e.MaxWindow(short, 10, 120); got != 50 {
		t.Errorf("the 1-hour server: %d, want 50", got)
	}
	if got := e.MaxWindow(nil, 10, 120); got != 0 {
		t.Errorf("no server: %d, want 0", got)
	}
}
