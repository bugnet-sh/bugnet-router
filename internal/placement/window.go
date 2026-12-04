package placement

import (
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

// LongestRun is the longest run in steps up to ceiling a limit takes, 0 for none; 0 limit is no cap
func LongestRun(limit time.Duration, step, ceiling int) int {
	if step <= 0 {
		return 0
	}
	top := ceiling / step * step
	if limit == 0 {
		return top
	}
	n := int((limit - LifetimeSlack) / (time.Duration(step) * time.Minute))
	if n < 1 {
		return 0
	}
	return min(top, n*step)
}

// MaxWindow is the longest run in steps of minutes up to ceiling that any of cs takes, 0 for none
func (e *Engine) MaxWindow(cs []Candidate, minutes, ceiling int) int {
	most := 0
	for _, c := range cs {
		most = max(most, LongestRun(e.lifeOf(c.Provider), minutes, ceiling))
	}
	return most
}

// lifeOf is how long a sandbox p starts now may live, its lifetime cut at an Admitter's drain
func (e *Engine) lifeOf(p provider.Provider) time.Duration {
	limit := e.reg.Capabilities(p).MaxLifetime
	a, ok := provider.As[provider.Admitter](p)
	if !ok {
		return limit
	}
	left, ok := a.DrainIn()
	if !ok || limit != 0 && limit <= left {
		return limit
	}
	// LongestRun reads a limit of 0 as none, so a drain at hand keeps a limit above it
	return max(left, time.Nanosecond)
}
