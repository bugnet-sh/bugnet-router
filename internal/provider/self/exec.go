package self

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

// spillDir holds the scripts of exec requests too long to send whole
const spillDir = "/run/bugnet/exec"

// inlineExecJSON is the largest exec request sent whole, a quarter under the agent wire's JSON cap
var inlineExecJSON = agentwire.DefaultLimits().MaxJSON / 4 * 3

// Exec runs spec.Argv in the VM and streams its stdout, stderr dropped
func (p *Provider) Exec(
	ctx context.Context, ref provider.Ref, spec provider.ExecSpec,
) (provider.ExecStream, error) {
	id, err := vmID(ref)
	if err != nil {
		return nil, err
	}
	if len(spec.Argv) == 0 {
		return nil, invalid(errors.New("exec needs an argv"))
	}
	argv, err := p.inlineArgv(ctx, ref, spec)
	if err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(ctx)
	stream, err := p.api.Exec(sctx, connect.NewRequest(&hostv1.ExecRequest{
		Id: id, Argv: argv, Cwd: spec.Cwd, Env: spec.Env,
	}))
	if err != nil {
		cancel()
		return nil, streamError(err)
	}
	return &execStream{stream: stream, cancel: cancel}, nil
}

// inlineArgv is spec.Argv, or a script in the VM that runs it when the request would pass the cap
func (p *Provider) inlineArgv(
	ctx context.Context, ref provider.Ref, spec provider.ExecSpec,
) ([]string, error) {
	js, err := json.Marshal(agentwire.Request{
		Call: agentwire.CallExec, Argv: spec.Argv, Cwd: spec.Cwd, Env: spec.Env,
	})
	// An empty first word or one the shell reads as an option goes whole, for the daemon to answer
	if err != nil || len(js) <= inlineExecJSON || strings.HasPrefix(spec.Argv[0], "-") ||
		spec.Argv[0] == "" {
		return spec.Argv, nil
	}
	// A word holding NUL goes whole for the agent to refuse, as a script's shell would drop the NUL
	if slices.ContainsFunc(spec.Argv, func(w string) bool { return strings.IndexByte(w, 0) >= 0 }) {
		return spec.Argv, nil
	}
	name := make([]byte, 16)
	_, _ = rand.Read(name)
	path := spillDir + "/" + hex.EncodeToString(name)
	if err := p.WriteFile(ctx, ref, path, spillScript(spec.Argv), 0o600); err != nil {
		return nil, err
	}
	return []string{"/bin/sh", path}, nil
}

// spillScript removes itself, then replaces the shell with argv, each word single quoted whole
func spillScript(argv []string) []byte {
	var b bytes.Buffer
	b.WriteString("rm -f -- \"$0\"\nexec")
	for _, word := range argv {
		b.WriteString(" '")
		b.WriteString(strings.ReplaceAll(word, "'", `'\''`))
		b.WriteString("'")
	}
	b.WriteString("\n")
	return b.Bytes()
}

// execStream reads stdout frames until the exit code, a refusal showing at the first Read
type execStream struct {
	cancel context.CancelFunc
	// mu keeps Close from closing the stream under a Read that waits on it
	mu     sync.Mutex
	stream *connect.ServerStreamForClient[hostv1.ExecResponse]
	buf    []byte
	code   int
	exited bool
	err    error
}

func (s *execStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.buf) == 0 {
		switch {
		case s.exited:
			return 0, io.EOF
		case s.err != nil:
			return 0, s.err
		}
		s.next()
	}
	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

// next takes one frame into the buffer, the exit code or the stream's failure
func (s *execStream) next() {
	if !s.stream.Receive() {
		s.err = s.stream.Err()
		if s.err == nil {
			s.err = internal(errors.New("the exec stream ended with no exit code"))
		} else {
			s.err = streamError(s.err)
		}
		return
	}
	switch f := s.stream.Msg().GetFrame().(type) {
	case *hostv1.ExecResponse_Stdout:
		s.buf = f.Stdout
	case *hostv1.ExecResponse_ExitCode:
		s.code, s.exited = int(f.ExitCode), true
	default:
		s.err = internal(errors.New("the exec stream sent a frame of no known kind"))
	}
}

// Wait returns the exit code, dropping stdout a caller left unread
func (s *execStream) Wait() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.exited && s.err == nil {
		s.buf = nil
		s.next()
	}
	if s.exited {
		return s.code, nil
	}
	return 0, s.err
}

// Close ends the stream, which ends the command's process group in the VM
func (s *execStream) Close() error {
	s.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.stream.Close()
	return nil
}
