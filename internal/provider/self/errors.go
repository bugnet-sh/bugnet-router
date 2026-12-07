package self

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptrace"
	"sync/atomic"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

// effect says what a call may leave behind when its answer is lost
type effect int

const (
	// noEffect marks a call that makes nothing billable
	noEffect effect = iota
	// makesVM marks CreateVM, which the daemon answers again for the same key
	makesVM
)

// call runs one unary call and classifies its failure by whether its request left the router
func call[T any](
	ctx context.Context, eff effect, do func(context.Context) (*connect.Response[T], error),
) (*T, error) {
	var sent atomic.Bool
	trace := &httptrace.ClientTrace{WroteHeaders: func() { sent.Store(true) }}
	resp, err := do(httptrace.WithClientTrace(ctx, trace))
	if err != nil {
		return nil, classify(err, eff, sent.Load())
	}
	return resp.Msg, nil
}

// classify maps a daemon refusal by its code alone and any other failure by where it happened
func classify(err error, eff effect, sent bool) error {
	if _, ok := provider.AsError(err); ok {
		return err
	}
	wrapped := fmt.Errorf("self daemon: %w", err)
	if code, ok := refusalOf(err); ok {
		return refusal(code, eff, wrapped)
	}
	switch {
	case connect.IsWireError(err), sent && eff == noEffect:
		return &provider.Error{Code: provider.CodeInternal, Err: wrapped}
	case sent:
		return &provider.Error{Code: provider.CodeOutcomeUnknown, Err: wrapped}
	}
	// A request that never left the router made nothing
	return &provider.Error{
		Code: provider.CodeInternal, CanFailOver: true, Unmade: eff == makesVM, Err: wrapped,
	}
}

// streamError classifies a failure of a stream already open, whose request was sent
func streamError(err error) error { return classify(err, noEffect, true) }

// refusalOf reads the Refusal detail the daemon puts on each refusal
func refusalOf(err error) (hostv1.RefusalCode, bool) {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return 0, false
	}
	for _, d := range ce.Details() {
		v, derr := d.Value()
		if r, ok := v.(*hostv1.Refusal); derr == nil && ok {
			return r.GetCode(), true
		}
	}
	return 0, false
}

// refusal maps a refusal code, every known refusal of a create leaving nothing made
func refusal(code hostv1.RefusalCode, eff effect, err error) *provider.Error {
	e := &provider.Error{Code: provider.CodeInternal, Err: err}
	known := true
	switch code {
	case hostv1.RefusalCode_REFUSAL_CODE_NO_ROOM, hostv1.RefusalCode_REFUSAL_CODE_CORDONED,
		hostv1.RefusalCode_REFUSAL_CODE_TEMPLATE_MISSING:
		e.Code, e.CanFailOver, e.Unmade, e.Admission = provider.CodeCapacity, true, true, true
	case hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND:
		e.Code = provider.CodeNotFound
	case hostv1.RefusalCode_REFUSAL_CODE_INVALID:
		e.Code = provider.CodeInvalid
	case hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE:
		e.Code = provider.CodeNoSpace
	case hostv1.RefusalCode_REFUSAL_CODE_DEPLOYMENT_QUOTA:
		e.Code, e.CanFailOver = provider.CodeQuota, true
	case hostv1.RefusalCode_REFUSAL_CODE_CREATE_FAILED:
		// The core tore the VM down and ended it create_failed, so another provider may take it
		e.CanFailOver, e.Unmade = true, true
	default:
		known = false
	}
	if known && eff == makesVM {
		e.Unmade = true
	}
	return e
}

// isNotFound reports a not_found answer
func isNotFound(err error) bool {
	e, ok := provider.AsError(err)
	return ok && e.Code == provider.CodeNotFound
}

func invalid(err error) error {
	return &provider.Error{Code: provider.CodeInvalid, Err: err}
}

// unmadeInvalid is a create refused before it reached the daemon
func unmadeInvalid(err error) error {
	return &provider.Error{Code: provider.CodeInvalid, Unmade: true, Err: err}
}

func internal(err error) error {
	return &provider.Error{Code: provider.CodeInternal, Err: err}
}
