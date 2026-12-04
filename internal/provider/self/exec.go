package self

import (
	"context"
	"errors"
	"io"
	"sync"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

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
	sctx, cancel := context.WithCancel(ctx)
	stream, err := p.api.Exec(sctx, connect.NewRequest(&hostv1.ExecRequest{
		Id: id, Argv: spec.Argv, Cwd: spec.Cwd, Env: spec.Env,
	}))
	if err != nil {
		cancel()
		return nil, streamError(err)
	}
	return &execStream{stream: stream, cancel: cancel}, nil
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
