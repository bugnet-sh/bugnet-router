package main

import (
	"context"
	"net/http"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// shutdownWait is how long open calls get to end once the core stops
const shutdownWait = 10 * time.Second

// serveAPI serves h on the API address until ctx ends, refusing to start while a pin is empty
func serveAPI(ctx context.Context, cfg hostcfg.Config, h http.Handler, f core.TLSFiles) error {
	srv, err := core.Listen(cfg, h, f)
	if err != nil {
		return err
	}
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), shutdownWait)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return srv.Close()
	}
	return nil
}
