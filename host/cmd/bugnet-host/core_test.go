package main

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

func TestServeAPIRefusesUnpinned(t *testing.T) {
	cfg, err := hostcfg.Load(filepath.Join("..", "..", "..", "deploy", "host", "host.toml"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = serveAPI(ctx, cfg, http.NotFoundHandler(), core.ServerTLSFiles(t.TempDir()))
	if err == nil || !strings.Contains(err.Error(), "self-client") {
		t.Errorf("the API serves host.toml's empty pins: %v", err)
	}
}
