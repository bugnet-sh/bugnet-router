package core

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// ServeLogs listens on path for the log drain, accepting the drainUID alone (S5, R28)
// Each drain that connects gets every live VM's pipes, a new VM's pipes go to the current one
func (c *Core) ServeLogs(ctx context.Context, path string, drainUID int) error {
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("%s exists and is no socket", path)
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return err
	}
	ln.SetUnlinkOnClose(true)
	// the peer check is the gate, so the mode lets the drain's user connect
	if err := os.Chmod(path, 0o666); err != nil {
		_ = ln.Close()
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	for {
		conn, err := ln.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		uid, err := ctl.PeerUID(conn)
		if err != nil || uid != drainUID {
			_ = conn.Close()
			continue
		}
		c.logMu.Lock()
		if c.drain != nil {
			_ = c.drain.Close()
		}
		c.drain = conn
		c.logMu.Unlock()
		c.passAll()
	}
}

// passAll gives the drain the pipes of every VM bound to its slot, as after a reconnect
func (c *Core) passAll() {
	c.mu.Lock()
	type pass struct {
		id string
		sl *slot
	}
	var all []pass
	for id, v := range c.vms {
		if v.slot != nil && v.slot.bound && !v.ending {
			all = append(all, pass{id, v.slot})
		}
	}
	c.mu.Unlock()
	for _, p := range all {
		c.passLogs(p.id, p.sl)
	}
}

// passLogs sends a VM's two pipe read ends to the drain, a failed send dropping the drain
func (c *Core) passLogs(id string, sl *slot) {
	if !records.ValidID(id) || sl.fifos[0] == nil || sl.fifos[1] == nil {
		return
	}
	c.logMu.Lock()
	defer c.logMu.Unlock()
	if c.drain == nil {
		return
	}
	err := errors.Join(logdrain.Pass(c.drain, id, logdrain.PipeLog, sl.fifos[0]),
		logdrain.Pass(c.drain, id, logdrain.PipeMetrics, sl.fifos[1]))
	if err != nil {
		_ = c.drain.Close()
		c.drain = nil
	}
}
