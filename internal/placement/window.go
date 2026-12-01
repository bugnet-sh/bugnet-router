package placement

import "time"

// LongestRun is the longest run in steps up to ceiling that a lifetime limit takes, 0 unlimited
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
		most = max(most, LongestRun(e.reg.Capabilities(c.Provider).MaxLifetime, minutes, ceiling))
	}
	return most
}
