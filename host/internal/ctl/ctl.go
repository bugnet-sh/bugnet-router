// Package ctl is the core's control socket, root-only, which bugnet-hostctl calls
// Each connection carries one JSON request line and one JSON answer, from a root peer alone
package ctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// Socket is the core's control socket
const Socket = "/run/bugnet-host/sock/ctl.sock"

// Caps and waits of one call
const (
	maxRequest  = 64 << 10
	maxResponse = 4 << 20
	ioWait      = 10 * time.Second
)

// callWait bounds a call's wait for its answer, a template build or an image pull included
var callWait = time.Hour

// rootUID is the only uid the socket answers and Call runs as, a test sets its own
var rootUID = 0

// accept takes the socket's next connection, a test failing it as a full fd table would
var accept = func(ln *net.UnixListener) (*net.UnixConn, error) { return ln.AcceptUnix() }

// Request is one bugnet-hostctl command, its words and the arguments after them
type Request struct {
	Cmd  string   `json:"cmd"`
	Args []string `json:"args,omitempty"`
}

// Response is the core's answer, lines to print and an error when not OK
type Response struct {
	OK    bool     `json:"ok"`
	Lines []string `json:"lines,omitempty"`
	Err   string   `json:"err,omitempty"`
}

// failed is a refused or failed request's answer
func failed(format string, args ...any) Response {
	return Response{Err: fmt.Sprintf(format, args...)}
}

// Serve answers requests on a socket of mode 0600 owned by root, until ctx ends
func Serve(ctx context.Context, path string, h func(context.Context, Request) Response) error {
	if os.Geteuid() != rootUID {
		return fmt.Errorf("ctl: the control socket is served by uid %d alone", rootUID)
	}
	return serve(ctx, path, h, rootUID)
}

// serve answers peers of uid peer alone, checking each request before h sees it
func serve(ctx context.Context, path string, h func(context.Context, Request) Response,
	peer int) error {
	ln, err := Listen(path, 0o600, -1)
	if err != nil {
		return fmt.Errorf("ctl: %w", err)
	}
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() { _ = ln.Close() }()
	var delay time.Duration
	for {
		c, err := accept(ln)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			if !temporary(err) {
				return err
			}
			// a full fd table passes, the socket waits 5 ms doubling to 1 s, as http.Server does
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
			}
			continue
		}
		delay = 0
		wg.Go(func() { handle(ctx, c, h, peer) })
	}
}

// temporary is an accept error that passes, a full fd table, no buffers or a peer gone early
func temporary(err error) bool {
	for _, e := range []error{syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED,
		syscall.ENOBUFS, syscall.ENOMEM} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// Listen makes the socket at path in mode and group gid, -1 keeping it, over a stale socket alone
func Listen(path string, mode fs.FileMode, gid int) (*net.UnixListener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	fi, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	case fi.Mode()&fs.ModeSocket == 0:
		return nil, fmt.Errorf("%s exists and is not a socket", path)
	default:
		if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
			_ = c.Close()
			return nil, fmt.Errorf("a core already serves %s", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	ln.SetUnlinkOnClose(true)
	if gid >= 0 {
		if err := os.Chown(path, -1, gid); err != nil {
			_ = ln.Close()
			return nil, err
		}
	}
	if err := os.Chmod(path, mode); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

// handle answers one connection, a peer of another uid or a bad request never reaching h
func handle(ctx context.Context, c *net.UnixConn, h func(context.Context, Request) Response,
	peer int) {
	defer func() { _ = c.Close() }()
	resp := answer(ctx, c, h, peer)
	b, err := json.Marshal(resp)
	if err != nil || len(b) >= maxResponse {
		b, _ = json.Marshal(failed("the answer is over %d bytes", maxResponse))
	}
	_ = c.SetWriteDeadline(time.Now().Add(ioWait))
	_, _ = c.Write(append(b, '\n'))
}

func answer(ctx context.Context, c *net.UnixConn, h func(context.Context, Request) Response,
	peer int) (resp Response) {
	uid, err := peerUID(c)
	if err != nil || uid != peer {
		return failed("the control socket answers root alone")
	}
	_ = c.SetReadDeadline(time.Now().Add(ioWait))
	var r Request
	dec := json.NewDecoder(io.LimitReader(c, maxRequest))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return failed("the request is not one command of at most %d bytes: %v", maxRequest, err)
	}
	if err := r.check(); err != nil {
		return failed("%v", err)
	}
	defer func() {
		if recover() != nil {
			resp = failed("%s failed inside the core", r.Cmd)
		}
	}()
	return h(ctx, r)
}

// check refuses a request no command takes, a local command among them
func (r Request) check() error {
	c, ok := Find(r.Cmd)
	if !ok {
		return fmt.Errorf("no command %q", r.Cmd)
	}
	if c.Local {
		return fmt.Errorf("%s runs in bugnet-hostctl, never in the core", c.Name)
	}
	_, err := c.Parse(r.Args)
	return err
}

// Call sends one request as root and waits for the answer
func Call(path string, r Request) (Response, error) {
	if os.Geteuid() != rootUID {
		return Response{}, errors.New("bugnet-hostctl runs as root alone")
	}
	b, err := json.Marshal(r)
	if err != nil {
		return Response{}, err
	}
	if len(b) > maxRequest {
		return Response{}, fmt.Errorf("the request is over %d bytes", maxRequest)
	}
	c, err := net.DialTimeout("unix", path, ioWait)
	if err != nil {
		return Response{}, fmt.Errorf("the core does not answer on %s: %w", path, err)
	}
	defer func() { _ = c.Close() }()
	_ = c.SetWriteDeadline(time.Now().Add(ioWait))
	if _, err := c.Write(append(b, '\n')); err != nil {
		return Response{}, err
	}
	_ = c.SetReadDeadline(time.Now().Add(callWait))
	var resp Response
	if err := json.NewDecoder(io.LimitReader(c, maxResponse)).Decode(&resp); err != nil {
		return Response{}, fmt.Errorf("the core's answer: %w", err)
	}
	return resp, nil
}

// PeerUID reads the uid of the process at the other end of a Unix socket, as Serve checks it
func PeerUID(c *net.UnixConn) (int, error) {
	return peerUID(c)
}
