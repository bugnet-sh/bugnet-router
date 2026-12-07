package core

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// ServeLogs serves the drain on path to drainUID alone, passing it every live VM's pipes (R28)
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
		// a drain that stalled is taken back only stallWait on, so a stall costs creates rarely
		c.logMu.Lock()
		wait := time.Until(c.stalledAt.Add(c.stallWait))
		c.logMu.Unlock()
		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				_ = conn.Close()
				return nil
			}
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

// passLogs sends a VM's pipe read ends to the drain, one that stalls past passWait is dropped
func (c *Core) passLogs(id string, sl *slot) {
	if !records.ValidID(id) {
		return
	}
	c.logMu.Lock()
	defer c.logMu.Unlock()
	if c.drain == nil || sl.fifos[0] == nil || sl.fifos[1] == nil {
		return
	}
	err := c.drain.SetWriteDeadline(time.Now().Add(c.passWait))
	if err == nil {
		err = errors.Join(logdrain.Pass(c.drain, id, logdrain.PipeLog, sl.fifos[0]),
			logdrain.Pass(c.drain, id, logdrain.PipeMetrics, sl.fifos[1]))
	}
	if err != nil {
		// a new drain gets every live VM's pipes again when it connects
		if errors.Is(err, os.ErrDeadlineExceeded) {
			c.stalledAt = time.Now()
		}
		_ = c.drain.Close()
		c.drain = nil
	}
}

// closePipes closes a slot's pipe read ends, never during a pass of them
func (c *Core) closePipes(sl *slot) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	for i, f := range sl.fifos {
		if f != nil {
			_ = f.Close()
			sl.fifos[i] = nil
		}
	}
}
