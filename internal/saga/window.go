package saga

import (
	"errors"
	"fmt"

	"github.com/bugnet-sh/bugnet-router/internal/catalog"
	"github.com/bugnet-sh/bugnet-router/internal/ordertoken"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// ReasonWindowInvalid is the failure reason of a start whose paid minutes its package never sells
const ReasonWindowInvalid = "window_invalid"

// ReasonExceedsLifetime fails a start window over its class cap or every free server's lifetime
const ReasonExceedsLifetime = "exceeds_lifetime"

// ErrBadWindow means a start's or a price query's minutes are not a window its package sells
var ErrBadWindow = errors.New("saga: minutes are not a window of the package")

// WindowError is a start window the router refused and the longest one a free server takes now
type WindowError struct {
	PackageID string
	// Minutes is the window the order paid for or the price query asked about
	Minutes int
	// MaxWindowMinutes is the longest window of the package a free server takes, 0 for none
	MaxWindowMinutes int
	// Err is ErrBadWindow or ErrExceedsLifetime
	Err error
}

func (e *WindowError) Error() string {
	if errors.Is(e.Err, ErrExceedsLifetime) {
		return fmt.Sprintf("saga: %d minutes of %s is past the longest window, %d",
			e.Minutes, e.PackageID, e.MaxWindowMinutes)
	}
	return fmt.Sprintf("%v: %d minutes of %s", e.Err, e.Minutes, e.PackageID)
}

// Unwrap makes a WindowError match its Err
func (e *WindowError) Unwrap() error { return e.Err }

// window is the copy of pkg for the order's paid minutes, pkg for none it sells, and any refusal
func (s *Saga) window(pkg catalog.Package, c ordertoken.Claims) (catalog.Package, string) {
	w := c.WindowMinutes(pkg.Minutes)
	if w == pkg.Minutes {
		return pkg, ""
	}
	cp, ok := pkg.Window(w)
	if pkg.ExtensionOf != "" || !ok {
		return pkg, ReasonWindowInvalid
	}
	if w > s.d.Windows.Cap(pkg) {
		return cp, ReasonExceedsLifetime
	}
	return cp, ""
}

// windowRefusal is the answer to a start of own refused for why, a window reason
func (s *Saga) windowRefusal(
	own catalog.Package, c ordertoken.Claims, req placement.Requirements, why string,
) *WindowError {
	err := ErrBadWindow
	if why == ReasonExceedsLifetime {
		err = ErrExceedsLifetime
	}
	return &WindowError{
		PackageID: own.ID, Minutes: c.WindowMinutes(own.Minutes),
		MaxWindowMinutes: s.maxWindow(own, req), Err: err,
	}
}

// maxWindow is the longest window of own a free server takes now, 0 for none or an extension
func (s *Saga) maxWindow(own catalog.Package, req placement.Requirements) int {
	if own.ExtensionOf != "" {
		return 0
	}
	cs, err := s.d.Engine.Candidates(s.quoteInputs(own, req))
	if err != nil {
		return 0
	}
	return s.d.Engine.MaxWindow(cs, own.Minutes, s.d.Windows.Cap(own))
}

// startsNow reports whether a free server takes a start of pkg at its price now
func (s *Saga) startsNow(pkg catalog.Package, req placement.Requirements) bool {
	_, err := s.d.Engine.Candidates(s.quoteInputs(pkg, req))
	return err == nil
}

// StartPackage is p's package windowed to its start order's paid minutes, the catalog's for none
func StartPackage(cat *catalog.Catalog, p store.Placement) catalog.Package {
	pkg, _ := cat.Get(p.PackageID)
	if pkg.ExtensionOf != "" || p.StartSeconds <= 0 || p.StartSeconds%60 != 0 {
		return pkg
	}
	if cp, ok := pkg.Window(int(p.StartSeconds / 60)); ok {
		return cp
	}
	return pkg
}
