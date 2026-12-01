package catalog

// maxWindow is the longest window in minutes any start may buy, a day
const maxWindow = 24 * 60

// Window is the package with w paid minutes, a whole multiple of its own minutes
//
// A fixed price and the package's own edge and egress bytes scale with the multiple; resources,
// rates, transfer size and egress hosts stay as they are. w equal to the package's minutes is
// the package itself.
func (p Package) Window(w int) (Package, bool) {
	if p.Minutes <= 0 || w < p.Minutes || w%p.Minutes != 0 {
		return Package{}, false
	}
	if w == p.Minutes {
		return p, true
	}
	if w > maxWindow {
		return Package{}, false
	}
	k := w / p.Minutes
	p.BaseMinutes, p.Minutes = p.Minutes, w
	if p.FixedPrice {
		p.PriceMicros *= int64(k)
	}
	p.Edge.Bytes *= int64(k)
	p.Edge.EgressBytes *= int64(k)
	return p, true
}

// Windowed reports whether the package is a window longer than its catalog minutes
func (p Package) Windowed() bool {
	return p.BaseMinutes > 0
}

// QuoteMinutes keys the package's held price: 0 for the catalog's own, Minutes for a window
func (p Package) QuoteMinutes() int {
	if !p.Windowed() {
		return 0
	}
	return p.Minutes
}

// Windows is the longest window in minutes for CPU and for GPU packages
type Windows struct{ CPU, GPU int }

// Cap is the longest window the package sells, never below its own minutes
func (w Windows) Cap(p Package) int {
	if p.Minutes <= 0 {
		return 0
	}
	limit := w.CPU
	if p.Resources.GPUCount > 0 {
		limit = w.GPU
	}
	return max(p.Minutes, limit/p.Minutes*p.Minutes)
}
