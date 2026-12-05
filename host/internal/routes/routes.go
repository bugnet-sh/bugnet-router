package routes

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Socket is the core's route socket, which the relay dials for every request
const Socket = "/run/bugnet-host/sock/routes.sock"

// relayUser names the user and the group of the relay unit, the socket's only peer
const relayUser = "bnrelay"

// The two requests the socket answers
const (
	opLookup = "lookup"
	opWake   = "wake"
)

// Caps and waits of one call
const (
	maxRequest = 256
	maxAnswer  = 4 << 10
	ioWait     = 5 * time.Second
	// maxInFlight bounds the calls the core runs for the relay at once
	maxInFlight = 256
)

// callWait bounds a call's wait for its answer, above the core's wait for a paused VM's wake
var callWait = 10 * time.Second

type request struct {
	Op string `json:"op"`
	ID string `json:"id"`
}

type answer struct {
	Route *Route `json:"route,omitempty"`
	Err   string `json:"err,omitempty"`
}

// Serve answers lookups and wakes alone, on a socket of mode 0660 in group bnrelay, until ctx ends
func Serve(ctx context.Context, path string, src func(id string) (Route, bool),
	wake func(id string) error) error {
	// src is Core.Route, which wakes a paused VM, so a lookup counts as a relay request
	return serveNamed(ctx, path, src, wake, relayUser)
}

// serveNamed serves the user and the group name, which must both exist
func serveNamed(ctx context.Context, path string, src func(id string) (Route, bool),
	wake func(id string) error, name string) error {
	u, err := user.Lookup(name)
	if err != nil {
		return fmt.Errorf("routes: the relay user: %w", err)
	}
	g, err := user.LookupGroup(name)
	if err != nil {
		return fmt.Errorf("routes: the relay group: %w", err)
	}
	uid, err := strconv.Atoi(u.Uid)
	if err != nil {
		return fmt.Errorf("routes: uid %q of %s", u.Uid, name)
	}
	gid, err := strconv.Atoi(g.Gid)
	if err != nil {
		return fmt.Errorf("routes: gid %q of %s", g.Gid, name)
	}
	return serve(ctx, path, src, wake, uid, gid)
}

// serve answers the peer uid alone, on a socket in group gid
func serve(ctx context.Context, path string, src func(id string) (Route, bool),
	wake func(id string) error, uid, gid int) error {
	ln, err := listen(path, gid)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer func() { _ = ln.Close() }()
	slots := make(chan struct{}, maxInFlight)
	backoff := time.Duration(0)
	for {
		c, err := ln.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			// a full fd table or an aborted connect passes, so the relay is never cut off
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return nil
			}
			continue
		}
		backoff = 0
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			_ = c.Close()
			return nil
		}
		wg.Go(func() {
			defer func() { <-slots }()
			handle(c, src, wake, uid)
		})
	}
}

// listen makes the socket at path 0660 in group gid, replacing a stale socket and never a file
func listen(path string, gid int) (*net.UnixListener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	fi, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, err
	case fi.Mode()&fs.ModeSocket == 0:
		return nil, fmt.Errorf("routes: %s exists and is not a socket", path)
	default:
		if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
			_ = c.Close()
			return nil, fmt.Errorf("routes: a core already serves %s", path)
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
	if err := os.Chown(path, -1, gid); err != nil {
		_ = ln.Close()
		return nil, err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

// handle answers one request, from the relay's uid alone, with one line
func handle(c *net.UnixConn, src func(id string) (Route, bool), wake func(id string) error,
	uid int) {
	defer func() { _ = c.Close() }()
	a := respond(c, src, wake, uid)
	b, err := json.Marshal(a)
	if err != nil {
		b = []byte(`{"err":"the answer does not encode"}`)
	}
	_ = c.SetWriteDeadline(time.Now().Add(ioWait))
	_, _ = c.Write(append(b, '\n'))
}

func respond(c *net.UnixConn, src func(id string) (Route, bool), wake func(id string) error,
	uid int) (a answer) {
	if got, err := ctl.PeerUID(c); err != nil || got != uid {
		return answer{Err: "the route socket answers the relay alone"}
	}
	_ = c.SetReadDeadline(time.Now().Add(ioWait))
	q, err := readRequest(c)
	if err != nil {
		return answer{Err: err.Error()}
	}
	defer func() {
		if recover() != nil {
			a = answer{Err: q.Op + " failed inside the core"}
		}
	}()
	if q.Op == opWake {
		if err := wake(q.ID); err != nil {
			return answer{Err: err.Error()}
		}
		return answer{}
	}
	r, ok := src(q.ID)
	if !ok {
		return answer{}
	}
	return answer{Route: &r}
}

// readRequest takes one line of one JSON object, a known op and a VM id, nothing more
func readRequest(r io.Reader) (request, error) {
	line, err := bufio.NewReaderSize(io.LimitReader(r, maxRequest+1), maxRequest+1).
		ReadSlice('\n')
	if err != nil {
		return request{}, fmt.Errorf("the request is not one line of at most %d bytes",
			maxRequest)
	}
	var q request
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&q); err != nil {
		return request{}, errors.New("the request does not parse")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return request{}, errors.New("the request holds more than one object")
	}
	if q.Op != opLookup && q.Op != opWake {
		return request{}, fmt.Errorf("no op %q", q.Op)
	}
	if !records.ValidID(q.ID) {
		return request{}, errors.New("the id is no VM id")
	}
	return q, nil
}

// Client asks the core's route socket at Path, one connection per call
type Client struct {
	Path string
}

// Lookup answers the route to the VM id, false when the core has none
func (c *Client) Lookup(id string) (Route, bool, error) {
	a, err := c.call(request{Op: opLookup, ID: id})
	if err != nil {
		return Route{}, false, err
	}
	if a.Route == nil {
		return Route{}, false, nil
	}
	if a.Route.ID != id {
		return Route{}, false, fmt.Errorf("routes: the core answered %q for %q", a.Route.ID, id)
	}
	return *a.Route, true, nil
}

// Wake asks the core to resume the VM id before the relay dials its gate
func (c *Client) Wake(id string) error {
	a, err := c.call(request{Op: opWake, ID: id})
	if err != nil {
		return err
	}
	if a.Route != nil {
		return errors.New("routes: the core answered a wake with a route")
	}
	return nil
}

func (c *Client) call(q request) (answer, error) {
	b, err := json.Marshal(q)
	if err != nil {
		return answer{}, err
	}
	conn, err := net.DialTimeout("unix", c.Path, ioWait)
	if err != nil {
		return answer{}, fmt.Errorf("routes: the core does not answer: %w", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(callWait))
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return answer{}, fmt.Errorf("routes: %w", err)
	}
	line, err := bufio.NewReaderSize(io.LimitReader(conn, maxAnswer+1), maxAnswer+1).
		ReadSlice('\n')
	if err != nil {
		return answer{}, fmt.Errorf("routes: the core's answer: %w", err)
	}
	var a answer
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return answer{}, fmt.Errorf("routes: the core's answer: %w", err)
	}
	if a.Err != "" {
		return answer{}, fmt.Errorf("routes: %s %s: %s", q.Op, q.ID, a.Err)
	}
	return a, nil
}
