package helper

import (
	"context"
	"errors"
	"go/build"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-run/agentwire"
)

// env builds the envelopes a scripted helper sends
func env(kind byte, body []byte) envelope.Envelope {
	return envelope.Envelope{Kind: kind, Body: body}
}

func entryEnv(t *testing.T, path string, size int64) envelope.Envelope {
	t.Helper()
	b, err := envelope.EncodeEntry(envelope.Entry{Path: path, Size: size, Regular: true})
	if err != nil {
		t.Fatal(err)
	}
	return env(envelope.KindEntry, b)
}

func endEnv(e envelope.End) envelope.Envelope {
	return env(envelope.KindEnd, envelope.EncodeEnd(e))
}

// scripted runs Call against a helper that reads the call and sends envs, then closes
func scripted(t *testing.T, req agentwire.Request, envs []envelope.Envelope) (envelope.End,
	*collect, bool, error) {
	t.Helper()
	ca, ch := pair(t)
	got := make(chan bool, 1)
	go func() {
		_ = ch.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err := envelope.Read(ch)
		got <- err == nil
		for _, e := range envs {
			if envelope.Write(ch, e) != nil {
				break
			}
		}
		_ = ch.Close()
	}()
	h := &Helper{core: ca, deadline: time.Now().Add(time.Minute)}
	var c collect
	end, err := h.Call(context.Background(), req, nil, c.out)
	_ = ch.Close()
	select {
	case ok := <-got:
		return end, &c, ok, err
	case <-time.After(time.Second):
		return end, &c, false, err
	}
}

func TestCallChecksEnvelopesAgainstTheCall(t *testing.T) {
	exec := agentwire.Request{Call: agentwire.CallExec, Argv: []string{"true"}}
	read := agentwire.Request{Call: agentwire.CallRead, Path: "/a", Length: 4}
	openRead := agentwire.Request{Call: agentwire.CallOpenRead, Path: "/a", Offset: 1}
	write := agentwire.Request{Call: agentwire.CallWrite, Path: "/a"}
	openWrite := agentwire.Request{Call: agentwire.CallOpenWrite, Path: "/a"}
	ok := envelope.End{}
	exit0 := envelope.End{HasExit: true}
	eof := envelope.End{EOF: true}
	coded := func(c byte) envelope.End { return envelope.End{Code: c} }
	o := func(s string) envelope.Envelope { return env(envelope.KindOut, []byte(s)) }
	d := func(s string) envelope.Envelope { return env(envelope.KindData, []byte(s)) }
	for _, tc := range []struct {
		name string
		req  agentwire.Request
		envs []envelope.Envelope
		good bool
		// passed is how many envelopes reach out before a wrong one fails the call
		passed int
	}{
		{"exec stdout then its exit", exec, []envelope.Envelope{o("a"), o(""), endEnv(exit0)},
			true, 0},
		{"exec failing after stdout", exec, []envelope.Envelope{o("a"),
			endEnv(coded(envelope.CodeInternal))}, true, 0},
		{"exec file bytes", exec, []envelope.Envelope{d("a"), endEnv(exit0)}, false, 0},
		{"exec an entry", exec, []envelope.Envelope{entryEnv(t, "/a", 1), endEnv(exit0)}, false, 0},
		{"exec with no exit", exec, []envelope.Envelope{endEnv(ok)}, false, 0},
		{"exec an exit of 256", exec, []envelope.Envelope{endEnv(envelope.End{HasExit: true,
			Exit: 256})}, false, 0},
		{"exec an exit of -1", exec, []envelope.Envelope{endEnv(envelope.End{HasExit: true,
			Exit: -1})}, false, 0},
		{"exec an exit with eof", exec, []envelope.Envelope{endEnv(envelope.End{HasExit: true,
			EOF: true})}, false, 0},
		{"exec a code with an exit", exec, []envelope.Envelope{endEnv(envelope.End{
			Code: envelope.CodeInvalid, HasExit: true, Exit: 1})}, false, 0},
		{"read its length", read, []envelope.Envelope{d("ab"), d("cd"), endEnv(eof)}, true, 0},
		{"read past its length", read, []envelope.Envelope{d("abc"), d("de"), endEnv(eof)},
			false, 1},
		{"read stdout", read, []envelope.Envelope{o("ab"), endEnv(eof)}, false, 0},
		{"read with an exit", read, []envelope.Envelope{endEnv(exit0)}, false, 0},
		{"read truncated", read, []envelope.Envelope{endEnv(envelope.End{Truncated: true})},
			false, 0},
		{"open_read every byte", openRead, []envelope.Envelope{entryEnv(t, "/a", 5), d("bc"),
			d("de"), endEnv(eof)}, true, 0},
		{"open_read bytes before the entry", openRead, []envelope.Envelope{d("bc"),
			entryEnv(t, "/a", 5), endEnv(eof)}, false, 0},
		{"open_read two entries", openRead, []envelope.Envelope{entryEnv(t, "/a", 5),
			entryEnv(t, "/a", 5), endEnv(eof)}, false, 0},
		{"open_read short of its size", openRead, []envelope.Envelope{entryEnv(t, "/a", 5),
			d("bcd"), endEnv(eof)}, false, 0},
		{"open_read past its size", openRead, []envelope.Envelope{entryEnv(t, "/a", 5),
			d("bcdef"), endEnv(eof)}, false, 1},
		{"open_read an entry under its offset", openRead, []envelope.Envelope{
			entryEnv(t, "/a", 0), endEnv(eof)}, false, 0},
		{"open_read an end with no eof", openRead, []envelope.Envelope{entryEnv(t, "/a", 1),
			endEnv(ok)}, false, 0},
		{"open_read a file that shrank", openRead, []envelope.Envelope{entryEnv(t, "/a", 5),
			d("bc"), endEnv(coded(envelope.CodeInternal))}, true, 0},
		{"open_read a missing file", openRead, []envelope.Envelope{
			endEnv(coded(envelope.CodeNotFound))}, true, 0},
		{"stat its entry", stat("/a"), []envelope.Envelope{entryEnv(t, "/a", 1), endEnv(ok)},
			true, 0},
		{"stat no entry", stat("/a"), []envelope.Envelope{endEnv(ok)}, false, 0},
		{"stat two entries", stat("/a"), []envelope.Envelope{entryEnv(t, "/a", 1),
			entryEnv(t, "/b", 1), endEnv(ok)}, false, 0},
		{"stat an entry and a code", stat("/a"), []envelope.Envelope{entryEnv(t, "/a", 1),
			endEnv(coded(envelope.CodeNotFound))}, false, 0},
		{"stat a missing path", stat("/a"), []envelope.Envelope{
			endEnv(coded(envelope.CodeNotFound))}, true, 0},
		{"list up to its limit", list("/", 2), []envelope.Envelope{entryEnv(t, "/a", 1),
			entryEnv(t, "/b", 1), endEnv(envelope.End{Truncated: true})}, true, 0},
		{"list past its limit", list("/", 2), []envelope.Envelope{entryEnv(t, "/a", 1),
			entryEnv(t, "/b", 1), entryEnv(t, "/c", 1), endEnv(ok)}, false, 2},
		{"list stdout", list("/", 2), []envelope.Envelope{o("a"), endEnv(ok)}, false, 0},
		{"list with eof", list("/", 2), []envelope.Envelope{endEnv(eof)}, false, 0},
		{"write its end", write, []envelope.Envelope{endEnv(ok)}, true, 0},
		{"write an entry", write, []envelope.Envelope{entryEnv(t, "/a", 1), endEnv(ok)}, false, 0},
		{"open_write its entry", openWrite, []envelope.Envelope{entryEnv(t, "/a", 1),
			endEnv(ok)}, true, 0},
		{"open_write no entry", openWrite, []envelope.Envelope{endEnv(ok)}, false, 0},
		{"open_write a full disk", openWrite, []envelope.Envelope{
			endEnv(coded(envelope.CodeNoSpace))}, true, 0},
		{"ping its end", ping(), []envelope.Envelope{endEnv(ok)}, true, 0},
		{"ping stdout", ping(), []envelope.Envelope{o("a"), endEnv(ok)}, false, 0},
		{"ping truncated", ping(), []envelope.Envelope{endEnv(envelope.End{Truncated: true})},
			false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end, c, _, err := scripted(t, tc.req, tc.envs)
			if tc.good {
				last, _ := envelope.DecodeEnd(tc.envs[len(tc.envs)-1].Body)
				if err != nil || end != last {
					t.Fatalf("the call ended %+v: %v, want %+v", end, err, last)
				}
				if len(c.envs) != len(tc.envs)-1 {
					t.Errorf("%d envelopes passed out of %d", len(c.envs), len(tc.envs)-1)
				}
				return
			}
			if err == nil || end != (envelope.End{Code: envelope.CodeInternal}) {
				t.Fatalf("the call ended %+v: %v, want internal", end, err)
			}
			// what passes a call's bounds never reaches the core, not even before the end
			if tc.passed > 0 && len(c.envs) != tc.passed {
				t.Errorf("%d envelopes reached out, want the %d inside the bounds",
					len(c.envs), tc.passed)
			}
			var fe *FailError
			if errors.As(err, &fe) {
				t.Errorf("a wrong envelope came back as a helper failure %v", err)
			}
		})
	}
}

func TestCallChecksTheFailureReason(t *testing.T) {
	for _, tc := range []struct {
		reason byte
		known  bool
	}{
		{0, false}, {envelope.FailFrame, true}, {envelope.FailIO, true},
		{envelope.FailSetup, true}, {envelope.FailSetup + 1, false}, {255, false},
	} {
		end, _, _, err := scripted(t, ping(), []envelope.Envelope{env(envelope.KindFail,
			[]byte{tc.reason})})
		if err == nil || end.Code != envelope.CodeInternal {
			t.Fatalf("reason %d ended %+v: %v", tc.reason, end, err)
		}
		var fe *FailError
		if got := errors.As(err, &fe); got != tc.known || got && fe.Reason != tc.reason {
			t.Errorf("reason %d came back as %v, a known reason %v", tc.reason, err, tc.known)
		}
	}
}

func TestCallRefusesWhatTheWireCannotCarry(t *testing.T) {
	for _, req := range []agentwire.Request{
		{Call: agentwire.CallRealpath, Path: "/a"},
		{Call: "reboot"},
		{Call: agentwire.CallExec, Argv: []string{strings.Repeat("a", envelope.MaxRequest)}},
	} {
		if err := CheckRequest(req); err == nil {
			t.Errorf("CheckRequest passed a %s call of %d argv", req.Call, len(req.Argv))
		}
		end, _, wrote, err := scripted(t, req, nil)
		if err == nil || end.Code != envelope.CodeInternal || wrote {
			t.Errorf("a %s call ended %+v: %v, sent to the helper %v", req.Call, end, err, wrote)
		}
	}
	if err := CheckRequest(agentwire.Request{Call: agentwire.CallExec,
		Argv: []string{"true"}}); err != nil {
		t.Errorf("CheckRequest refused an exec: %v", err)
	}
}

func TestCallReturnsTheCloseError(t *testing.T) {
	// a group that cannot be removed, as a folder that is not empty
	group := t.TempDir()
	if err := os.WriteFile(filepath.Join(group, "left"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ca, ch := pair(t)
	go func() {
		if _, err := envelope.Read(ch); err == nil {
			_ = envelope.Write(ch, endEnv(envelope.End{}))
		}
	}()
	exited := make(chan struct{})
	close(exited)
	h := &Helper{core: ca, deadline: time.Now().Add(time.Minute), cmd: &exec.Cmd{},
		exited: exited, group: group}
	end, err := h.Call(context.Background(), ping(), nil, (&collect{}).out)
	var ce *CloseError
	if end != (envelope.End{}) || !errors.As(err, &ce) {
		t.Fatalf("the call ended %+v: %v, want its end and the close error", end, err)
	}
}

// TestAFailedCallNamesTheGroupItLeft joins the group a failed call's helper left to its error
func TestAFailedCallNamesTheGroupItLeft(t *testing.T) {
	group := t.TempDir()
	if err := os.WriteFile(filepath.Join(group, "left"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ca, ch := pair(t)
	// the helper reads the call and dies with no end
	go func() {
		_, _ = envelope.Read(ch)
		_ = ch.Close()
	}()
	exited := make(chan struct{})
	close(exited)
	h := &Helper{core: ca, deadline: time.Now().Add(time.Minute), cmd: &exec.Cmd{},
		exited: exited, group: group}
	end, err := h.Call(context.Background(), ping(), nil, (&collect{}).out)
	var ce *CloseError
	if end.Code != envelope.CodeInternal || !errors.As(err, &ce) || ce.Group != group ||
		err == error(ce) {
		t.Fatalf("the call ended %+v: %v, want internal with the call's error and its group",
			end, err)
	}
}

func TestSeccompNeedsNoCgo(t *testing.T) {
	for _, cgo := range []bool{false, true} {
		ctx := build.Default
		ctx.GOOS, ctx.GOARCH, ctx.CgoEnabled = "linux", "amd64", cgo
		filter, err := ctx.MatchFile(".", "seccomp_linux.go")
		if err != nil {
			t.Fatal(err)
		}
		stub, err := ctx.MatchFile(".", "seccomp_other.go")
		if err != nil {
			t.Fatal(err)
		}
		// a cgo build would make threads by clone3, which the filter kills, so it takes the stub
		if filter == cgo || stub != cgo {
			t.Errorf("cgo %v builds the filter %v and the failing stub %v", cgo, filter, stub)
		}
	}
}
