package api

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/bugnet-sh/bugnet-router/internal/saga"
)

// a bare ErrBadWindow, outside a WindowError, still answers its own code and reason
func TestBareBadWindowIsInvalid(t *testing.T) {
	s := &Server{d: Deps{Log: slog.New(slog.DiscardHandler)}}
	var ce *connect.Error
	if !errors.As(s.status(fmt.Errorf("start: %w", saga.ErrBadWindow)), &ce) {
		t.Fatal("no Connect error")
	}
	if ce.Code() != connect.CodeInvalidArgument {
		t.Fatalf("code %v, want invalid_argument", ce.Code())
	}
	for _, d := range ce.Details() {
		if v, _ := d.Value(); v != nil {
			if info, ok := v.(*errdetails.ErrorInfo); ok && info.GetReason() == "WINDOW_INVALID" {
				return
			}
		}
	}
	t.Fatalf("error %v has no WINDOW_INVALID reason", ce)
}
