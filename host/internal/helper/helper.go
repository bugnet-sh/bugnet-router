// Package helper is bugnet-host helper, one process per agent call with no rights (spec 3.1, 3.8)
// The core hands it a connected vsock socket and reads back fixed-shape envelopes only
package helper

import (
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-run/agentwire"
)

// Kind is the bugnet-host process kind that runs Main
const Kind = "helper"

// The helper's limits of spec 3.1 and 3.10
const (
	// MemoryMax is the memory.max of each helper's own group
	MemoryMax = 64 << 20
	// PidsMax caps the threads of one helper
	PidsMax = 64
	// OOMScoreAdj puts every VM before a helper when the kernel runs out of memory
	OOMScoreAdj = -900
)

var (
	// grace is how long past the call's deadline the core waits for the helper's last envelope
	grace = 5 * time.Second
	// exitWait bounds how long Close waits for a helper to exit before it kills it
	exitWait = 2 * time.Second
)

// Spawn is what Start runs a helper with
type Spawn struct {
	// UID and GID are the slot's helper user, never root
	UID, GID int
	// Cgroup is the parent group, Start makes the helper's own group in it
	Cgroup string
	// Vsock is the connected v.sock the helper inherits as fd 3, the caller closes its copy
	Vsock *os.File
	// Deadline ends the call as internal once reached
	Deadline time.Time
}

// check refuses a spawn that would run as root, outside a group or with no deadline
func (s Spawn) check(exe string) error {
	switch {
	case !filepath.IsAbs(exe):
		return fmt.Errorf("helper: %q is not an absolute path", exe)
	case s.UID < 1 || s.GID < 1:
		return fmt.Errorf("helper: uid %d and gid %d, a helper never runs as root", s.UID, s.GID)
	case !filepath.IsAbs(s.Cgroup):
		return fmt.Errorf("helper: parent group %q is not an absolute path", s.Cgroup)
	case s.Vsock == nil:
		return errors.New("helper: no vsock socket")
	case !time.Now().Before(s.Deadline):
		return fmt.Errorf("helper: deadline %v is not in the future", s.Deadline)
	}
	return nil
}

// Helper is one running helper, its process and the core's end of their socket pair
type Helper struct {
	pid      int
	core     net.Conn
	deadline time.Time
	cmd      *exec.Cmd
	exited   chan struct{}
	group    string

	closeOnce sync.Once
	closeErr  error
}

// Committer is an open_write input that knows, once read to io.EOF, the SHA-256 to commit on
type Committer interface {
	io.Reader
	// CommitSum is the commit-time SHA-256 the helper checks the bytes against, nil for none
	CommitSum() []byte
}

// FailError is a call the helper failed as internal, Reason one of envelope's Fail values
type FailError struct{ Reason byte }

func (e *FailError) Error() string {
	return fmt.Sprintf("helper: the call failed as internal, reason %d", e.Reason)
}

// CloseError is a helper's group that stayed after its call, alone or joined to the call's error
type CloseError struct {
	// Group is the helper's group, which RemoveGroup takes again once it drained
	Group string
	Err   error
}

func (e *CloseError) Error() string { return "helper: close: " + e.Err.Error() }

func (e *CloseError) Unwrap() error { return e.Err }

// failed is the end of every call that did not end as the agent said
var failed = envelope.End{Code: envelope.CodeInternal}

// CheckRequest refuses a request no helper carries, its call unknown or its JSON over the cap
func CheckRequest(req agentwire.Request) error {
	if !Callable(req.Call) {
		return fmt.Errorf("helper: the envelopes carry no %q call", req.Call)
	}
	_, err := encodeCall(time.Time{}, req)
	return err
}

// Callable says whether the envelopes carry call, a check with no encode
func Callable(call string) bool {
	return callable[call]
}

// Call sends req for the helper to encode as agentwire JSON and gets back envelopes alone
func (h *Helper) Call(ctx context.Context, req agentwire.Request, in io.Reader,
	out func(envelope.Envelope) error) (_ envelope.End, err error) {
	defer func() {
		// the end stands when only the helper's own removal failed, which CloseError names
		if cerr := h.Close(); cerr != nil {
			ce := &CloseError{Group: h.group, Err: cerr}
			if err == nil {
				err = ce
			} else {
				// a failed call keeps its own error and still names the group left
				err = errors.Join(err, ce)
			}
		}
	}()
	// the request's size is checked as encodeCall makes the body, once for the call
	if !Callable(req.Call) {
		return failed, fmt.Errorf("helper: the envelopes carry no %q call", req.Call)
	}
	if err := ctx.Err(); err != nil {
		return failed, err
	}
	stop := context.AfterFunc(ctx, h.abort)
	defer stop()
	if err := h.core.SetDeadline(h.deadline.Add(grace)); err != nil {
		return failed, err
	}
	body, err := encodeCall(h.deadline, req)
	if err != nil {
		return failed, err
	}
	if err := envelope.Write(h.core, envelope.Envelope{Kind: envelope.KindCall,
		Body: body}); err != nil {
		return failed, cause(ctx, nil, err)
	}
	var fed feedErr
	if in != nil {
		// A write's bytes, which may stay in a Read on in after Call returns, for its caller to end
		go h.feed(in, &fed)
	}
	o := &order{req: req, want: -1}
	for {
		e, err := envelope.Read(h.core)
		if err != nil {
			return failed, cause(ctx, &fed, err)
		}
		// Each envelope the call takes there goes to out, and the end returns
		switch e.Kind {
		case envelope.KindEnd:
			end, err := envelope.DecodeEnd(e.Body)
			if err != nil {
				return failed, err
			}
			if err := o.end(end); err != nil {
				return failed, err
			}
			return end, nil
		case envelope.KindFail:
			if r := e.Body[0]; r < envelope.FailFrame || r > envelope.FailSetup {
				return failed, fmt.Errorf("helper: a failure of no known reason %d", r)
			}
			return failed, &FailError{Reason: e.Body[0]}
		default:
			if err := o.take(e); err != nil {
				return failed, err
			}
			if err := out(e); err != nil {
				return failed, err
			}
		}
	}
}

// order checks a call's envelopes in the order the run README gives, counting their bytes
type order struct {
	req     agentwire.Request
	entries int
	bytes   int64
	// want is an open_read's bytes, its entry's size less the offset, -1 before the entry
	want int64
}

// take checks one envelope before the end against the call and what came before it
func (o *order) take(e envelope.Envelope) error {
	call := o.req.Call
	switch {
	case e.Kind == envelope.KindOut && call == agentwire.CallExec:
		return nil
	case e.Kind == envelope.KindData && call == agentwire.CallRead:
		if o.bytes += int64(len(e.Body)); o.bytes > max(o.req.Length, 0) {
			return fmt.Errorf("helper: a read of %d bytes past its length %d", o.bytes,
				o.req.Length)
		}
		return nil
	case e.Kind == envelope.KindData && call == agentwire.CallOpenRead:
		if o.want < 0 {
			return errors.New("helper: an open_read's bytes before its entry")
		}
		if o.bytes += int64(len(e.Body)); o.bytes > o.want {
			return fmt.Errorf("helper: an open_read of %d bytes past its %d", o.bytes, o.want)
		}
		return nil
	case e.Kind == envelope.KindEntry:
		return o.entry(e.Body)
	}
	return fmt.Errorf("helper: a %q envelope in a %s call", e.Kind, call)
}

// entry checks one entry, open_read's first alone, stat's and open_write's only, list's to limit
func (o *order) entry(b []byte) error {
	en, err := envelope.DecodeEntry(b)
	if err != nil {
		return err
	}
	o.entries++
	switch call := o.req.Call; call {
	case agentwire.CallOpenRead:
		if o.entries > 1 || o.bytes > 0 || en.Size < o.req.Offset {
			return fmt.Errorf("helper: open_read entry %d of size %d at offset %d", o.entries,
				en.Size, o.req.Offset)
		}
		o.want = en.Size - o.req.Offset
	case agentwire.CallStat, agentwire.CallOpenWrite:
		if o.entries > 1 {
			return fmt.Errorf("helper: a %s call with %d entries", call, o.entries)
		}
	case agentwire.CallList:
		if o.req.Limit > 0 && o.entries > o.req.Limit {
			return fmt.Errorf("helper: a list of %d entries past its limit %d", o.entries,
				o.req.Limit)
		}
	default:
		return fmt.Errorf("helper: an entry in a %s call", call)
	}
	return nil
}

// end checks the end against the call and the envelopes before it
func (o *order) end(e envelope.End) error {
	call := o.req.Call
	if e.Code != envelope.CodeOK {
		// a code stands alone, and only an open_read may fail once its entry came
		if e.HasExit || e.EOF || e.Truncated || o.entries > 0 && call != agentwire.CallOpenRead {
			return fmt.Errorf("helper: a %s call failed with code %d after %d entries", call,
				e.Code, o.entries)
		}
		return nil
	}
	exec := call == agentwire.CallExec
	switch {
	case e.HasExit != exec || exec && (e.Exit < 0 || e.Exit > maxExit):
		return fmt.Errorf("helper: a %s call ended with exit %v %d", call, e.HasExit, e.Exit)
	case e.Truncated && call != agentwire.CallList:
		return fmt.Errorf("helper: a %s call ended truncated", call)
	case e.EOF && call != agentwire.CallRead && call != agentwire.CallOpenRead:
		return fmt.Errorf("helper: a %s call ended at eof", call)
	case call == agentwire.CallOpenRead && (!e.EOF || o.want < 0 || o.bytes != o.want):
		return fmt.Errorf("helper: an open_read ended at %d bytes of %d", o.bytes, o.want)
	case (call == agentwire.CallStat || call == agentwire.CallOpenWrite) && o.entries != 1:
		return fmt.Errorf("helper: a %s call ended with %d entries", call, o.entries)
	}
	return nil
}

// feedErr keeps the error that stopped feeding the helper
type feedErr struct {
	mu  sync.Mutex
	err error
}

func (f *feedErr) set(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *feedErr) get() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

// feed sends in as data envelopes, then a commit, and half-closes the core's end on a failure
func (h *Helper) feed(in io.Reader, fed *feedErr) {
	buf := make([]byte, envelope.MaxBody)
	for {
		n, err := in.Read(buf)
		if n > 0 {
			if werr := envelope.Write(h.core, envelope.Envelope{Kind: envelope.KindData,
				Body: buf[:n]}); werr != nil {
				return
			}
		}
		if errors.Is(err, io.EOF) {
			var sum []byte
			if c, ok := in.(Committer); ok {
				sum = c.CommitSum()
			}
			if len(sum) != 0 && len(sum) != 32 {
				err = fmt.Errorf("helper: a commit sum of %d bytes", len(sum))
			} else {
				_ = envelope.Write(h.core, envelope.Envelope{Kind: envelope.KindCommit,
					Body: sum})
				return
			}
		}
		if err != nil {
			fed.set(err)
			h.closeWrite()
			return
		}
	}
}

// cause names why the envelopes stopped, the context or the input before the read error
func cause(ctx context.Context, fed *feedErr, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if fed != nil {
		if ferr := fed.get(); ferr != nil {
			return ferr
		}
	}
	return fmt.Errorf("helper: %w", err)
}

// closeWrite tells the helper no more input comes, which aborts a write before its commit
func (h *Helper) closeWrite() {
	if c, ok := h.core.(interface{ CloseWrite() error }); ok && c.CloseWrite() == nil {
		return
	}
	_ = h.core.Close()
}

// abort ends the call at once, killing the helper, whose closed vsock ends the agent's call
func (h *Helper) abort() {
	if h.cmd != nil && h.cmd.Process != nil {
		_ = h.cmd.Process.Kill()
	}
	_ = h.core.Close()
}

// Close ends the helper, killing it if it outlives exitWait, and removes its group
func (h *Helper) Close() error {
	h.closeOnce.Do(func() {
		if h.core != nil {
			_ = h.core.Close()
		}
		if h.cmd == nil {
			return
		}
		select {
		case <-h.exited:
		case <-time.After(exitWait):
			_ = h.cmd.Process.Kill()
			<-h.exited
		}
		h.closeErr = removeGroup(h.group)
	})
	return h.closeErr
}

// RemoveGroup tries once to remove a helper's group a Close left, gone already being no error
func RemoveGroup(dir string) error {
	if err := syscall.Rmdir(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("helper: remove %s: %w", dir, err)
	}
	return nil
}

// removeGroup removes a helper's group once its process is reaped, retrying while it drains
func removeGroup(dir string) error {
	if dir == "" {
		return nil
	}
	var err error
	for range 50 {
		err = syscall.Rmdir(dir)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if !errors.Is(err, syscall.EBUSY) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("helper: remove %s: %w", dir, err)
}

// encodeCall is a call's body, the deadline in Unix nanoseconds and the request as JSON
func encodeCall(deadline time.Time, req agentwire.Request) ([]byte, error) {
	js, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("helper: encode the request: %w", err)
	}
	if len(js) > envelope.MaxRequest {
		return nil, fmt.Errorf("helper: a request of %d bytes", len(js))
	}
	b := make([]byte, 8, 8+len(js))
	binary.BigEndian.PutUint64(b, uint64(deadline.UnixNano()))
	return append(b, js...), nil
}

// decodeCall reads a call's body as strictly as the agent reads a request
func decodeCall(b []byte) (time.Time, agentwire.Request, error) {
	var req agentwire.Request
	if len(b) < 8 {
		return time.Time{}, req, errors.New("helper: a call with no deadline")
	}
	deadline := time.Unix(0, int64(binary.BigEndian.Uint64(b[:8])))
	f := agentwire.Frame{Kind: agentwire.KindReq, Payload: b[8:]}
	if err := agentwire.DecodeJSON(f, agentwire.DefaultLimits(), &req); err != nil {
		return time.Time{}, req, err
	}
	return deadline, req, nil
}
