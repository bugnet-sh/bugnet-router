package helper

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-run/agentwire"
	"golang.org/x/sys/unix"
)

// pair is two connected Unix stream sockets
func pair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	conn := func(fd int) net.Conn {
		f := os.NewFile(uintptr(fd), "pair")
		defer func() { _ = f.Close() }()
		c, err := net.FileConn(f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	return conn(fds[0]), conn(fds[1])
}

// fakeAgent is the guest end of v.sock as Firecracker shows it to the host
type fakeAgent struct {
	t *testing.T
	c net.Conn
}

// accept answers CONNECT 52 with ok, or Firecracker's OK line when ok is empty, and reads the req
func (a *fakeAgent) accept(ok string) (agentwire.Request, error) {
	var req agentwire.Request
	_ = a.c.SetReadDeadline(time.Now().Add(5 * time.Second))
	line := make([]byte, len("CONNECT 52\n"))
	if _, err := io.ReadFull(a.c, line); err != nil {
		return req, err
	}
	if string(line) != "CONNECT 52\n" {
		a.t.Errorf("the helper wrote %q, not CONNECT 52", line)
	}
	if ok == "" {
		ok = "OK 1073741824\n"
	}
	if _, err := io.WriteString(a.c, ok); err != nil {
		return req, err
	}
	if !strings.HasPrefix(ok, "OK ") {
		return req, nil
	}
	f, err := agentwire.NewReader(a.c, agentwire.DefaultLimits()).Next()
	if err != nil {
		return req, err
	}
	if f.Kind != agentwire.KindReq {
		a.t.Errorf("the helper sent a %q frame, not the request", f.Kind)
	}
	err = agentwire.DecodeJSON(f, agentwire.DefaultLimits(), &req)
	_ = a.c.SetReadDeadline(time.Time{})
	return req, err
}

func (a *fakeAgent) frame(k agentwire.Kind, p []byte) error {
	return agentwire.WriteFrame(a.c, agentwire.Frame{Kind: k, Payload: p})
}

func (a *fakeAgent) end(js string) error { return a.frame(agentwire.KindEnd, []byte(js)) }

// raw writes bytes the codec would refuse to write
func (a *fakeAgent) raw(b []byte) error {
	_, err := a.c.Write(b)
	return err
}

// rig runs serve between a fake agent and a fake core
type rig struct {
	agent *fakeAgent
	core  net.Conn
	done  chan struct{}
}

func newRig(t *testing.T, req agentwire.Request, deadline time.Time) *rig {
	t.Helper()
	va, vh := pair(t)
	ca, ch := pair(t)
	r := &rig{agent: &fakeAgent{t: t, c: va}, core: ca, done: make(chan struct{})}
	go func() {
		serve(vh, ch, time.Now)
		close(r.done)
	}()
	body, err := encodeCall(deadline, req)
	if err != nil {
		t.Fatal(err)
	}
	if err := envelope.Write(ca, envelope.Envelope{Kind: envelope.KindCall,
		Body: body}); err != nil {
		t.Fatal(err)
	}
	return r
}

// envelopes reads what the helper sends the core until it closes the core's end
func (r *rig) envelopes(t *testing.T) []envelope.Envelope {
	t.Helper()
	_ = r.core.SetReadDeadline(time.Now().Add(10 * time.Second))
	var out []envelope.Envelope
	for {
		e, err := envelope.Read(r.core)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("after %d envelopes: %v", len(out), err)
		}
		out = append(out, e)
	}
}

// closed checks that serve returned and closed the agent's end
func (r *rig) closed(t *testing.T) {
	t.Helper()
	select {
	case <-r.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the helper did not finish")
	}
	_ = r.agent.c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.Copy(io.Discard, r.agent.c); err != nil && isTimeout(err) {
		t.Fatal("the helper left the agent's end open")
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// failure is the reason of the 'x' that ends envs, failing the test if envs end otherwise
func failure(t *testing.T, envs []envelope.Envelope) byte {
	t.Helper()
	if len(envs) == 0 {
		t.Fatal("the helper sent nothing")
	}
	last := envs[len(envs)-1]
	if last.Kind != envelope.KindFail || len(last.Body) != 1 {
		t.Fatalf("the call ended with %q %x, not an 'x'", last.Kind, last.Body)
	}
	for _, e := range envs[:len(envs)-1] {
		if e.Kind == envelope.KindEnd || e.Kind == envelope.KindFail {
			t.Fatalf("an %q came before the end", e.Kind)
		}
	}
	return last.Body[0]
}

func header(kind byte, n uint32) []byte {
	b := []byte{kind, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[1:], n)
	return b
}

var execReq = agentwire.Request{Call: agentwire.CallExec, Argv: []string{"cat"}}

func TestHelperClosesOnHostileFrames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ok    string
		life  time.Duration
		agent func(a *fakeAgent) error
		want  byte
	}{
		{name: "an oversize frame", want: envelope.FailFrame,
			agent: func(a *fakeAgent) error { return a.raw(header('o', 1<<20+1)) }},
		{name: "an unknown kind", want: envelope.FailFrame,
			agent: func(a *fakeAgent) error { return a.raw(append(header('z', 1), 'z')) }},
		{name: "a cut frame", want: envelope.FailFrame, agent: func(a *fakeAgent) error {
			err := a.raw(append(header('o', 100), make([]byte, 40)...))
			_ = a.c.Close()
			return err
		}},
		{name: "a close before the end", want: envelope.FailFrame,
			agent: func(a *fakeAgent) error { return a.c.Close() }},
		{name: "2,001 frames in a second", want: envelope.FailFlood,
			agent: func(a *fakeAgent) error {
				for range 2001 {
					if err := a.frame(agentwire.KindOut, []byte{'.'}); err != nil {
						return err
					}
				}
				return nil
			}},
		{name: "a JSON end over 64 KiB", want: envelope.FailJSON,
			agent: func(a *fakeAgent) error {
				js := `{"exit":0` + strings.Repeat(" ", 64<<10) + `}`
				return a.end(js)
			}},
		{name: "a bad OK line", ok: "NOPE\n", want: envelope.FailConnect},
		{name: "an OK line with no port", ok: "OK \n", want: envelope.FailConnect},
		{name: "an OK line with letters", ok: "OK 52a\n", want: envelope.FailConnect},
		{name: "an endless OK line", ok: "OK " + strings.Repeat("1", 64), life: time.Second,
			want: envelope.FailConnect},
		{name: "a close instead of OK", ok: "-", want: envelope.FailConnect},
		{name: "a call past its deadline", life: 300 * time.Millisecond,
			want: envelope.FailDeadline, agent: func(a *fakeAgent) error {
				return a.raw(append(header('o', 100), make([]byte, 40)...))
			}},
		{name: "a silent agent past the deadline", life: 300 * time.Millisecond,
			want: envelope.FailDeadline, agent: func(*fakeAgent) error { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			life := tc.life
			if life == 0 {
				life = 10 * time.Second
			}
			start := time.Now()
			r := newRig(t, execReq, start.Add(life))
			go func() {
				ok := tc.ok
				if ok == "-" {
					_, _ = io.ReadFull(r.agent.c, make([]byte, len("CONNECT 52\n")))
					_ = r.agent.c.Close()
					return
				}
				if _, err := r.agent.accept(ok); err != nil || tc.agent == nil {
					return
				}
				_ = tc.agent(r.agent)
			}()
			if got := failure(t, r.envelopes(t)); got != tc.want {
				t.Errorf("failed with reason %d, want %d", got, tc.want)
			}
			r.closed(t)
			if took := time.Since(start); took > life+2*time.Second {
				t.Errorf("took %v for a call of %v", took, life)
			}
		})
	}
}

// helperRig is a Helper whose far end runs serve in this process, with the agent behind it
func helperRig(t *testing.T, life time.Duration) (*Helper, *fakeAgent) {
	t.Helper()
	va, vh := pair(t)
	ca, ch := pair(t)
	go serve(vh, ch, time.Now)
	return &Helper{core: ca, deadline: time.Now().Add(life)}, &fakeAgent{t: t, c: va}
}

// collect gathers the envelopes Call passes out
type collect struct {
	mu   sync.Mutex
	envs []envelope.Envelope
}

func (c *collect) out(e envelope.Envelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.envs = append(c.envs, envelope.Envelope{Kind: e.Kind, Body: bytes.Clone(e.Body)})
	return nil
}

func TestHelperPassesBytesVerbatim(t *testing.T) {
	stdout := make([]byte, 3<<20)
	if _, err := rand.Read(stdout); err != nil {
		t.Fatal(err)
	}
	sizes := []int{1 << 20, 1, 0, 1 << 20, 1, 0, 1<<20 - 2}
	h, agent := helperRig(t, time.Minute)
	go func() {
		if _, err := agent.accept(""); err != nil {
			t.Error(err)
			return
		}
		rest := stdout
		for _, n := range sizes {
			if err := agent.frame(agentwire.KindOut, rest[:n]); err != nil {
				t.Error(err)
				return
			}
			rest = rest[n:]
		}
		_ = agent.end(`{"exit":0}`)
	}()
	var c collect
	end, err := h.Call(context.Background(), execReq, nil, c.out)
	if err != nil || end != (envelope.End{HasExit: true}) {
		t.Fatalf("the call ended %+v: %v", end, err)
	}
	if len(c.envs) != len(sizes) {
		t.Fatalf("%d envelopes for %d frames", len(c.envs), len(sizes))
	}
	var got []byte
	for i, e := range c.envs {
		if e.Kind != envelope.KindOut || len(e.Body) != sizes[i] {
			t.Fatalf("envelope %d is %q of %d bytes, want 'o' of %d", i, e.Kind, len(e.Body),
				sizes[i])
		}
		got = append(got, e.Body...)
	}
	if sha256.Sum256(got) != sha256.Sum256(stdout) {
		t.Fatal("the stdout that arrived differs from what the agent sent")
	}
}

func TestHelperTurnsEndsIntoFixedShapes(t *testing.T) {
	entryA := `{"Path":"/root/a","Size":3,"IsDir":false,"Regular":true,"Mode":420,` +
		`"ModUnixNano":5}`
	entryD := `{"Path":"/root/d","Size":4096,"IsDir":true,"Regular":false,` +
		`"Mode":2147484141,"ModUnixNano":-7}`
	wantA := envelope.Entry{Path: "/root/a", Size: 3, Regular: true, Mode: 420, ModUnixNano: 5}
	wantD := envelope.Entry{Path: "/root/d", Size: 4096, IsDir: true, Mode: 2147484141,
		ModUnixNano: -7}
	for _, tc := range []struct {
		name    string
		req     agentwire.Request
		frames  []agentwire.Frame
		kinds   string
		entries []envelope.Entry
		end     envelope.End
	}{
		{name: "an exit", req: execReq, kinds: "oe",
			frames: []agentwire.Frame{out("hi"), end(`{"exit":7}`)},
			end:    envelope.End{HasExit: true, Exit: 7}},
		{name: "a command that cannot start", req: execReq, kinds: "e",
			frames: []agentwire.Frame{end(`{"code":"invalid"}`)},
			end:    envelope.End{Code: envelope.CodeInvalid}},
		{name: "a code", req: stat("/nope"), kinds: "e",
			frames: []agentwire.Frame{end(`{"code":"not_found"}`)},
			end:    envelope.End{Code: envelope.CodeNotFound}},
		{name: "a full disk", req: stat("/x"), kinds: "e",
			frames: []agentwire.Frame{end(`{"code":"no_space"}`)},
			end:    envelope.End{Code: envelope.CodeNoSpace}},
		{name: "an internal code", req: ping(), kinds: "e",
			frames: []agentwire.Frame{end(`{"code":"internal"}`)},
			end:    envelope.End{Code: envelope.CodeInternal}},
		{name: "eof", req: agentwire.Request{Call: agentwire.CallRead, Path: "a", Length: 10},
			kinds:  "de",
			frames: []agentwire.Frame{data("abc"), end(`{"eof":true}`)},
			end:    envelope.End{EOF: true}},
		{name: "a short read", req: agentwire.Request{Call: agentwire.CallRead, Path: "a",
			Length: 2}, kinds: "de",
			frames: []agentwire.Frame{data("ab"), end(`{}`)}},
		{name: "an entry", req: stat("/root/a"), kinds: "ne",
			frames:  []agentwire.Frame{end(`{"entry":` + entryA + `}`)},
			entries: []envelope.Entry{wantA}},
		{name: "a list of entries", req: list("/root", 0), kinds: "nne",
			frames:  []agentwire.Frame{end(`{"entries":[` + entryA + `,` + entryD + `]}`)},
			entries: []envelope.Entry{wantA, wantD}},
		{name: "a truncated list", req: list("/root", 1), kinds: "ne",
			frames:  []agentwire.Frame{end(`{"entries":[` + entryD + `],"truncated":true}`)},
			entries: []envelope.Entry{wantD}, end: envelope.End{Truncated: true}},
		{name: "an empty list", req: list("/root", 0), kinds: "e",
			frames: []agentwire.Frame{end(`{"entries":[]}`)}},
		{name: "an open read", req: agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/root/a"}, kinds: "nde",
			frames: []agentwire.Frame{end(`{"entry":` + entryA + `}`), data("abc"),
				end(`{"eof":true}`)},
			entries: []envelope.Entry{wantA}, end: envelope.End{EOF: true}},
		{name: "a ping", req: ping(), kinds: "e", frames: []agentwire.Frame{end(`{}`)}},
		{name: "an identity", req: agentwire.Request{Call: agentwire.CallIdentity,
			ClockUnixNano: 1}, kinds: "e", frames: []agentwire.Frame{end(`{}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, tc.req, time.Now().Add(10*time.Second))
			go play(t, r.agent, tc.frames)
			envs := r.envelopes(t)
			r.closed(t)
			var kinds []byte
			var entries []envelope.Entry
			for _, e := range envs {
				kinds = append(kinds, e.Kind)
				if bytes.HasPrefix(e.Body, []byte("{")) && e.Kind != envelope.KindOut &&
					e.Kind != envelope.KindData {
					t.Errorf("an %q envelope carries JSON: %q", e.Kind, e.Body)
				}
				if e.Kind == envelope.KindEntry {
					en, err := envelope.DecodeEntry(e.Body)
					if err != nil {
						t.Fatal(err)
					}
					entries = append(entries, en)
				}
			}
			if string(kinds) != tc.kinds {
				t.Fatalf("kinds %q, want %q", kinds, tc.kinds)
			}
			if len(entries) != len(tc.entries) {
				t.Fatalf("entries %+v, want %+v", entries, tc.entries)
			}
			for i := range entries {
				if entries[i] != tc.entries[i] {
					t.Errorf("entry %d is %+v, want %+v", i, entries[i], tc.entries[i])
				}
			}
			last := envs[len(envs)-1]
			if len(last.Body) != envelope.EndSize {
				t.Fatalf("the end is %d bytes", len(last.Body))
			}
			if got, err := envelope.DecodeEnd(last.Body); err != nil || got != tc.end {
				t.Errorf("the end is %+v, want %+v: %v", got, tc.end, err)
			}
		})
	}
}

func TestHelperRefusesEndsOfTheWrongShape(t *testing.T) {
	entry := `{"Path":"/a","Size":1,"IsDir":false,"Regular":true,"Mode":420,"ModUnixNano":0}`
	for _, tc := range []struct {
		name   string
		req    agentwire.Request
		frames []agentwire.Frame
		want   byte
	}{
		{"an exec end with no exit", execReq, []agentwire.Frame{end(`{}`)}, envelope.FailJSON},
		{"an exit of 256", execReq, []agentwire.Frame{end(`{"exit":256}`)}, envelope.FailJSON},
		{"an exit of -1", execReq, []agentwire.Frame{end(`{"exit":-1}`)}, envelope.FailJSON},
		{"an exit with eof", execReq, []agentwire.Frame{end(`{"exit":0,"eof":true}`)},
			envelope.FailJSON},
		{"an exit beside a code", execReq,
			[]agentwire.Frame{end(`{"code":"invalid","exit":1}`)}, envelope.FailJSON},
		{"an unknown code", stat("/a"), []agentwire.Frame{end(`{"code":"boom"}`)},
			envelope.FailJSON},
		{"a stat with entries", stat("/a"), []agentwire.Frame{end(`{"entries":[]}`)},
			envelope.FailJSON},
		{"a stat with no entry", stat("/a"), []agentwire.Frame{end(`{}`)}, envelope.FailJSON},
		{"a code with an entry", stat("/a"),
			[]agentwire.Frame{end(`{"code":"not_found","entry":` + entry + `}`)},
			envelope.FailJSON},
		{"a path", ping(), []agentwire.Frame{end(`{"path":"/x"}`)}, envelope.FailJSON},
		{"an unknown member", ping(), []agentwire.Frame{end(`{"surprise":1}`)},
			envelope.FailJSON},
		{"an array", ping(), []agentwire.Frame{end(`[]`)}, envelope.FailJSON},
		{"a duplicate member", ping(), []agentwire.Frame{end(`{"eof":false,"eof":false}`)},
			envelope.FailJSON},
		{"a read with truncated", agentwire.Request{Call: agentwire.CallRead, Path: "a"},
			[]agentwire.Frame{end(`{"eof":true,"truncated":true}`)}, envelope.FailJSON},
		{"an entry path with NUL", list("/", 0),
			[]agentwire.Frame{end(`{"entries":[{"Path":"/a\u0000b","Size":0,"IsDir":false,` +
				`"Regular":true,"Mode":0,"ModUnixNano":0}]}`)}, envelope.FailJSON},
		{"an entry path of 4,097 bytes", list("/", 0),
			[]agentwire.Frame{end(`{"entries":[{"Path":"/` + strings.Repeat("a", 4096) +
				`","Size":0,"IsDir":false,"Regular":true,"Mode":0,"ModUnixNano":0}]}`)},
			envelope.FailJSON},
		{"a negative size", stat("/a"),
			[]agentwire.Frame{end(`{"entry":{"Path":"/a","Size":-1,"IsDir":false,` +
				`"Regular":true,"Mode":0,"ModUnixNano":0}}`)}, envelope.FailJSON},
		{"more entries than the limit", list("/", 1),
			[]agentwire.Frame{end(`{"entries":[` + entry + `,` + entry + `]}`)},
			envelope.FailJSON},
		{"file bytes in an exec", execReq, []agentwire.Frame{data("x")}, envelope.FailFrame},
		{"stdout in a read", agentwire.Request{Call: agentwire.CallRead, Path: "a", Length: 9},
			[]agentwire.Frame{out("x")}, envelope.FailFrame},
		{"bytes before a stat's end", stat("/a"), []agentwire.Frame{data("x")},
			envelope.FailFrame},
		{"a request from the agent", ping(), []agentwire.Frame{{Kind: agentwire.KindReq,
			Payload: []byte(`{"call":"ping"}`)}}, envelope.FailFrame},
		{"a read past its length", agentwire.Request{Call: agentwire.CallRead, Path: "a",
			Length: 2}, []agentwire.Frame{data("abc")}, envelope.FailFrame},
		{"an open read past its size", agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/a", Offset: 1}, []agentwire.Frame{end(`{"entry":` + entry + `}`),
			data("x")}, envelope.FailFrame},
		{"an open read short of its size", agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/a"}, []agentwire.Frame{end(`{"entry":` + entry + `}`),
			end(`{"eof":true}`)}, envelope.FailFrame},
		{"an open read from past the size", agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/a", Offset: 2}, []agentwire.Frame{end(`{"entry":` + entry + `}`)},
			envelope.FailJSON},
		{"an open read closing with no eof", agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/a"}, []agentwire.Frame{end(`{"entry":` + entry + `}`), data("x"),
			end(`{}`)}, envelope.FailJSON},
		{"an open read with two entries", agentwire.Request{Call: agentwire.CallOpenRead,
			Path: "/a"}, []agentwire.Frame{end(`{"entry":` + entry + `}`), data("x"),
			end(`{"entry":` + entry + `}`)}, envelope.FailJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, tc.req, time.Now().Add(10*time.Second))
			go play(t, r.agent, tc.frames)
			if got := failure(t, r.envelopes(t)); got != tc.want {
				t.Errorf("failed with reason %d, want %d", got, tc.want)
			}
			r.closed(t)
		})
	}
}

func TestOpenReadEndsAsTheAgentSays(t *testing.T) {
	entry := `{"Path":"/a","Size":5,"IsDir":false,"Regular":true,"Mode":420,"ModUnixNano":0}`
	open := agentwire.Request{Call: agentwire.CallOpenRead, Path: "/a", Offset: 1}
	for _, tc := range []struct {
		name   string
		frames []agentwire.Frame
		kinds  string
		end    envelope.End
	}{
		{"every byte", []agentwire.Frame{end(`{"entry":` + entry + `}`), data("bc"),
			data("de"), end(`{"eof":true}`)}, "ndde", envelope.End{EOF: true}},
		{"a file that shrank", []agentwire.Frame{end(`{"entry":` + entry + `}`), data("bc"),
			end(`{"code":"internal"}`)}, "nde", envelope.End{Code: envelope.CodeInternal}},
		{"a missing file", []agentwire.Frame{end(`{"code":"not_found"}`)}, "e",
			envelope.End{Code: envelope.CodeNotFound}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, open, time.Now().Add(10*time.Second))
			go play(t, r.agent, tc.frames)
			envs := r.envelopes(t)
			r.closed(t)
			var kinds []byte
			for _, e := range envs {
				kinds = append(kinds, e.Kind)
			}
			if string(kinds) != tc.kinds {
				t.Fatalf("kinds %q, want %q", kinds, tc.kinds)
			}
			if got, err := envelope.DecodeEnd(envs[len(envs)-1].Body); err != nil ||
				got != tc.end {
				t.Errorf("the end is %+v, want %+v: %v", got, tc.end, err)
			}
		})
	}
}

// commitReader is an open_write's input that knows its commit-time sum
type commitReader struct {
	io.Reader
	sum []byte
}

func (c commitReader) CommitSum() []byte { return c.sum }

// takeWrite reads a write's data frames up to size and what follows them, as the agent does
func takeWrite(a *fakeAgent, size int64) ([]byte, agentwire.Frame, error) {
	rd := agentwire.NewReader(a.c, agentwire.Limits{FramesPerSecond: 100_000})
	var got []byte
	for int64(len(got)) < size {
		f, err := rd.Next()
		if err != nil {
			return got, f, err
		}
		if f.Kind != agentwire.KindData {
			return got, f, errors.New("a frame other than data inside the bytes")
		}
		got = append(got, f.Payload...)
	}
	f, err := rd.Next()
	return got, f, err
}

func TestOpenWriteCommitsOnlyOnItsSum(t *testing.T) {
	body := make([]byte, 600<<10)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	right := sha256.Sum256(body)
	wrong := sha256.Sum256([]byte("other"))
	for _, tc := range []struct {
		name   string
		sum    []byte
		commit bool
		end    envelope.End
	}{
		{"the right sum", right[:], true, envelope.End{}},
		{"no sum", nil, true, envelope.End{}},
		{"a wrong sum", wrong[:], false, envelope.End{Code: envelope.CodeInvalid}},
		{"a sum of 5 bytes", []byte("12345"), false, envelope.End{Code: envelope.CodeInternal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, agent := helperRig(t, time.Minute)
			req := agentwire.Request{Call: agentwire.CallOpenWrite, Path: "/root/f",
				Size: int64(len(body)), Mode: 0o600}
			committed := make(chan bool, 1)
			go func() {
				if _, err := agent.accept(""); err != nil {
					t.Error(err)
					committed <- false
					return
				}
				got, f, err := takeWrite(agent, req.Size)
				if err != nil {
					committed <- false
					return
				}
				if !bytes.Equal(got, body) || f.Kind != agentwire.KindEnd ||
					string(f.Payload) != "{}" {
					t.Errorf("the agent got %d bytes and then %q %q", len(got), f.Kind,
						f.Payload)
				}
				committed <- true
				_ = agent.end(`{"entry":{"Path":"/root/f","Size":614400,"IsDir":false,` +
					`"Regular":true,"Mode":384,"ModUnixNano":9}}`)
			}()
			var c collect
			in := commitReader{Reader: bytes.NewReader(body), sum: tc.sum}
			end, err := h.Call(context.Background(), req, in, c.out)
			if got := <-committed; got != tc.commit {
				t.Fatalf("the agent saw a commit %v, want %v", got, tc.commit)
			}
			if end != tc.end {
				t.Fatalf("the call ended %+v, want %+v: %v", end, tc.end, err)
			}
			if !tc.commit {
				return
			}
			if err != nil || len(c.envs) != 1 || c.envs[0].Kind != envelope.KindEntry {
				t.Fatalf("envelopes %+v: %v", c.envs, err)
			}
			if e, err := envelope.DecodeEntry(c.envs[0].Body); err != nil || e.Size != 614400 {
				t.Fatalf("entry %+v: %v", e, err)
			}
		})
	}
}

func TestWriteStopsAtAnEarlyEnd(t *testing.T) {
	h, agent := helperRig(t, time.Minute)
	req := agentwire.Request{Call: agentwire.CallWrite, Path: "/root/big", Size: 8 << 20}
	drained := make(chan error, 1)
	go func() {
		if _, err := agent.accept(""); err != nil {
			drained <- err
			return
		}
		rd := agentwire.NewReader(agent.c, agentwire.Limits{FramesPerSecond: 100_000})
		if _, err := rd.Next(); err != nil {
			drained <- err
			return
		}
		if err := agent.end(`{"code":"no_space"}`); err != nil {
			drained <- err
			return
		}
		_ = agent.c.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err := io.Copy(io.Discard, agent.c)
		drained <- err
	}()
	start := time.Now()
	end, err := h.Call(context.Background(), req, bytes.NewReader(make([]byte, 8<<20)),
		(&collect{}).out)
	if err != nil || end != (envelope.End{Code: envelope.CodeNoSpace}) {
		t.Fatalf("the call ended %+v: %v", end, err)
	}
	if err := <-drained; err != nil && isTimeout(err) {
		t.Fatal("the helper kept the agent's end open after its end")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the refused write took %v", took)
	}
}

func TestWriteRefusesABadByteCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   []byte
	}{{"too few", make([]byte, 9)}, {"too many", make([]byte, 11)}} {
		t.Run(tc.name, func(t *testing.T) {
			h, agent := helperRig(t, time.Minute)
			req := agentwire.Request{Call: agentwire.CallOpenWrite, Path: "/f", Size: 10}
			saw := make(chan agentwire.Frame, 1)
			go func() {
				if _, err := agent.accept(""); err != nil {
					return
				}
				_, f, _ := takeWrite(agent, 9)
				saw <- f
			}()
			end, err := h.Call(context.Background(), req, bytes.NewReader(tc.in),
				(&collect{}).out)
			if end != (envelope.End{Code: envelope.CodeInvalid}) {
				t.Fatalf("the call ended %+v: %v", end, err)
			}
			if f := <-saw; f.Kind == agentwire.KindEnd {
				t.Fatal("the agent got a commit")
			}
		})
	}
}

func TestCallCancelClosesTheAgent(t *testing.T) {
	h, agent := helperRig(t, time.Minute)
	accepted := make(chan struct{})
	go func() {
		if _, err := agent.accept(""); err != nil {
			t.Error(err)
		}
		close(accepted)
	}()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-accepted
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	_, err := h.Call(ctx, execReq, nil, (&collect{}).out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled call returned %v", err)
	}
	_ = agent.c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.Copy(io.Discard, agent.c); err != nil && isTimeout(err) {
		t.Fatal("the agent's end stayed open after the cancel")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the cancel took %v", took)
	}
}

func TestCallStopsWhenOutFails(t *testing.T) {
	h, agent := helperRig(t, time.Minute)
	go func() {
		if _, err := agent.accept(""); err != nil {
			return
		}
		for agent.frame(agentwire.KindOut, []byte("x")) == nil {
			time.Sleep(time.Millisecond)
		}
	}()
	stop := errors.New("the client left")
	_, err := h.Call(context.Background(), execReq, nil, func(envelope.Envelope) error {
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Call returned %v, not the out error", err)
	}
}

func TestCallRefusesAHostileHelper(t *testing.T) {
	entry, err := envelope.EncodeEntry(envelope.Entry{Path: "/abc"})
	if err != nil {
		t.Fatal(err)
	}
	nul := bytes.Clone(entry)
	nul[len(nul)-1] = 0
	for _, tc := range []struct {
		name string
		send []byte
		fail byte
	}{
		{name: "a call", send: append(header(envelope.KindCall, 8), make([]byte, 8)...)},
		{name: "a commit", send: header(envelope.KindCommit, 0)},
		{name: "an end of 7 bytes", send: append(header(envelope.KindEnd, 7),
			make([]byte, 7)...)},
		{name: "an end with an unknown code", send: append(header(envelope.KindEnd, 8),
			9, 0, 0, 0, 0, 0, 0, 0)},
		{name: "an entry with NUL", send: append(header(envelope.KindEntry,
			uint32(len(nul))), nul...)},
		{name: "JSON", send: []byte(`{"code":""}`)},
		{name: "an oversize body", send: header(envelope.KindOut, 1<<20+1)},
		{name: "a close", send: nil},
		{name: "a failure", send: []byte{envelope.KindFail, 0, 0, 0, 1, envelope.FailFlood},
			fail: envelope.FailFlood},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca, ch := pair(t)
			go func() {
				_ = ch.SetReadDeadline(time.Now().Add(5 * time.Second))
				if _, err := envelope.Read(ch); err != nil {
					t.Error(err)
				}
				_, _ = ch.Write(tc.send)
				_ = ch.Close()
			}()
			h := &Helper{core: ca, deadline: time.Now().Add(time.Minute)}
			end, err := h.Call(context.Background(), ping(), nil, (&collect{}).out)
			if err == nil || end != (envelope.End{Code: envelope.CodeInternal}) {
				t.Fatalf("the call ended %+v: %v", end, err)
			}
			var fe *FailError
			if tc.fail != 0 && (!errors.As(err, &fe) || fe.Reason != tc.fail) {
				t.Fatalf("a failure of reason %d came back as %v", tc.fail, err)
			}
		})
	}
}

func TestCallGivesUpOnAStuckHelper(t *testing.T) {
	old := grace
	grace = 100 * time.Millisecond
	t.Cleanup(func() { grace = old })
	ca, ch := pair(t)
	go func() { _, _ = envelope.Read(ch) }()
	h := &Helper{core: ca, deadline: time.Now().Add(200 * time.Millisecond)}
	start := time.Now()
	end, err := h.Call(context.Background(), ping(), nil, (&collect{}).out)
	if err == nil || end.Code != envelope.CodeInternal {
		t.Fatalf("the call ended %+v: %v", end, err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a silent helper held the call %v", took)
	}
}

func TestCallsTheWireCannotCarry(t *testing.T) {
	for _, req := range []agentwire.Request{
		{Call: agentwire.CallRealpath, Path: "/a"},
		{Call: "reboot"},
		{Call: ""},
	} {
		t.Run(req.Call, func(t *testing.T) {
			r := newRig(t, req, time.Now().Add(10*time.Second))
			envs := r.envelopes(t)
			r.closed(t)
			if len(envs) != 1 || envs[0].Kind != envelope.KindEnd {
				t.Fatalf("envelopes %+v", envs)
			}
			if got, _ := envelope.DecodeEnd(envs[0].Body); got.Code != envelope.CodeInvalid {
				t.Fatalf("the end is %+v, not invalid", got)
			}
		})
	}
}

func TestCallPastItsDeadlineNeverConnects(t *testing.T) {
	r := newRig(t, ping(), time.Now().Add(-time.Second))
	if got := failure(t, r.envelopes(t)); got != envelope.FailDeadline {
		t.Fatalf("failed with reason %d", got)
	}
	r.closed(t)
}

func TestSpawnCheck(t *testing.T) {
	vsock, err := os.CreateTemp(t.TempDir(), "vsock")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = vsock.Close() })
	good := Spawn{UID: 201000, GID: 201000, Cgroup: "/sys/fs/cgroup/helpers", Vsock: vsock,
		Deadline: time.Now().Add(time.Minute)}
	if err := good.check("/opt/bugnet/host/current/bugnet-host"); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(s *Spawn) string{
		"a relative exe":   func(*Spawn) string { return "bugnet-host" },
		"uid 0":            func(s *Spawn) string { s.UID = 0; return "" },
		"gid 0":            func(s *Spawn) string { s.GID = 0; return "" },
		"a negative uid":   func(s *Spawn) string { s.UID = -1; return "" },
		"no cgroup":        func(s *Spawn) string { s.Cgroup = ""; return "" },
		"a relative group": func(s *Spawn) string { s.Cgroup = "helpers"; return "" },
		"no vsock":         func(s *Spawn) string { s.Vsock = nil; return "" },
		"no deadline":      func(s *Spawn) string { s.Deadline = time.Time{}; return "" },
		"a past deadline": func(s *Spawn) string {
			s.Deadline = time.Now().Add(-time.Second)
			return ""
		},
	} {
		s := good
		exe := mutate(&s)
		if exe == "" {
			exe = "/opt/bugnet/host/current/bugnet-host"
		}
		if err := s.check(exe); err == nil {
			t.Errorf("a spawn with %s passed", name)
		}
	}
}

// play sends frames after the handshake, ignoring a closed connection
func play(t *testing.T, a *fakeAgent, frames []agentwire.Frame) {
	if _, err := a.accept(""); err != nil {
		t.Error(err)
		return
	}
	for _, f := range frames {
		if err := a.frame(f.Kind, f.Payload); err != nil {
			return
		}
	}
}

func out(s string) agentwire.Frame {
	return agentwire.Frame{Kind: agentwire.KindOut, Payload: []byte(s)}
}

func data(s string) agentwire.Frame {
	return agentwire.Frame{Kind: agentwire.KindData, Payload: []byte(s)}
}

func end(s string) agentwire.Frame {
	return agentwire.Frame{Kind: agentwire.KindEnd, Payload: []byte(s)}
}

func stat(p string) agentwire.Request {
	return agentwire.Request{Call: agentwire.CallStat, Path: p}
}

func list(p string, limit int) agentwire.Request {
	return agentwire.Request{Call: agentwire.CallList, Path: p, Depth: 1, Limit: limit}
}

func ping() agentwire.Request { return agentwire.Request{Call: agentwire.CallPing} }
