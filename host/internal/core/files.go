package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
)

// maxRead is the most one ReadFile answers, half a message, which a longer length is cut to
const maxRead = MaxMessage / 2

// fileEntry is an entry as the API shows it
func fileEntry(e envelope.Entry) *hostv1.FileEntry {
	return &hostv1.FileEntry{Path: e.Path, Size: uint64(e.Size), IsDir: e.IsDir,
		Regular: e.Regular, Mode: e.Mode,
		Modified: timestamppb.New(time.Unix(0, e.ModUnixNano).UTC())}
}

// entryOf decodes an entry envelope, any other kind failing the call
func entryOf(call string, e envelope.Envelope) (*hostv1.FileEntry, error) {
	if e.Kind != envelope.KindEntry {
		return nil, errKind(call, e.Kind)
	}
	en, err := envelope.DecodeEntry(e.Body)
	if err != nil {
		return nil, err
	}
	return fileEntry(en), nil
}

// offsetOf is an offset the agent's int64 holds, refusing one past it
func offsetOf(off uint64) (int64, error) {
	if off > math.MaxInt64 {
		return 0, invalid("offset %d is past the largest file", off)
	}
	return int64(off), nil
}

// ReadFile reads up to length bytes at offset, at most maxRead in one answer
func (s *Server) ReadFile(ctx context.Context, req *connect.Request[hostv1.ReadFileRequest]) (
	*connect.Response[hostv1.ReadFileResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceReadFileProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	// another caller's id answers not found whatever the input holds
	if _, err := s.mine(c, m.GetId()); err != nil {
		return nil, answer(err)
	}
	off, err := offsetOf(m.GetOffset())
	if err != nil {
		return nil, err
	}
	length := min(int64(m.GetLength()), maxRead)
	areq := agentwire.Request{Call: agentwire.CallRead, Path: m.GetPath(), Offset: off,
		Length: length}
	var data []byte
	end, err := s.run(ctx, m.GetId(), fileWait, areq, nil, func(e envelope.Envelope) error {
		if e.Kind != envelope.KindData {
			return errKind(areq.Call, e.Kind)
		}
		if n := int64(len(data) + len(e.Body)); n > length {
			return fmt.Errorf("a read of %d bytes past its length %d", n, length)
		}
		data = append(data, e.Body...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&hostv1.ReadFileResponse{Data: data, Eof: end.EOF}), nil
}

// WriteFile replaces a file with data by rename, the agent checking the bytes by their SHA-256
func (s *Server) WriteFile(ctx context.Context, req *connect.Request[hostv1.WriteFileRequest]) (
	*connect.Response[hostv1.WriteFileResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceWriteFileProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	sum := sha256.Sum256(m.GetData())
	areq := agentwire.Request{Call: agentwire.CallWrite, Path: m.GetPath(),
		Size: int64(len(m.GetData())), Mode: m.GetMode(), SHA256: hex.EncodeToString(sum[:])}
	_, err = s.call(ctx, c, m.GetId(), fileWait, areq, bytes.NewReader(m.GetData()),
		func(e envelope.Envelope) error { return errKind(areq.Call, e.Kind) })
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&hostv1.WriteFileResponse{}), nil
}

// ListFiles lists a directory down to depth levels, at most limit entries
func (s *Server) ListFiles(ctx context.Context, req *connect.Request[hostv1.ListFilesRequest]) (
	*connect.Response[hostv1.ListFilesResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceListFilesProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	areq := agentwire.Request{Call: agentwire.CallList, Path: m.GetPath(),
		Depth: int(m.GetDepth()), Limit: int(m.GetLimit())}
	out := &hostv1.ListFilesResponse{}
	end, err := s.call(ctx, c, m.GetId(), fileWait, areq, nil, func(e envelope.Envelope) error {
		fe, err := entryOf(areq.Call, e)
		if err != nil {
			return err
		}
		out.Entries = append(out.Entries, fe)
		return nil
	})
	if err != nil {
		return nil, err
	}
	out.Truncated = end.Truncated
	return connect.NewResponse(out), nil
}

// StatFile describes one path without following a final symlink
func (s *Server) StatFile(ctx context.Context, req *connect.Request[hostv1.StatFileRequest]) (
	*connect.Response[hostv1.StatFileResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceStatFileProcedure)
	if err != nil {
		return nil, err
	}
	m := req.Msg
	areq := agentwire.Request{Call: agentwire.CallStat, Path: m.GetPath()}
	var entry *hostv1.FileEntry
	_, err = s.call(ctx, c, m.GetId(), fileWait, areq, nil, func(e envelope.Envelope) error {
		if entry != nil {
			return errKind(areq.Call, e.Kind)
		}
		var err error
		entry, err = entryOf(areq.Call, e)
		return err
	})
	if err != nil {
		return nil, err
	}
	if entry == nil {
		return nil, connect.NewError(connect.CodeInternal, errors.New("the stat named no entry"))
	}
	return connect.NewResponse(&hostv1.StatFileResponse{Entry: entry}), nil
}

// OpenReader streams the file as opened, its entry first, then its bytes from offset to its size
func (s *Server) OpenReader(ctx context.Context, req *connect.Request[hostv1.OpenReaderRequest],
	stream *connect.ServerStream[hostv1.OpenReaderResponse]) error {
	c, err := s.enter(ctx, hostv1connect.HostServiceOpenReaderProcedure)
	if err != nil {
		return err
	}
	m := req.Msg
	// another caller's id answers not found whatever the input holds
	if _, err := s.mine(c, m.GetId()); err != nil {
		return answer(err)
	}
	off, err := offsetOf(m.GetOffset())
	if err != nil {
		return err
	}
	areq := agentwire.Request{Call: agentwire.CallOpenRead, Path: m.GetPath(), Offset: off}
	sent := false
	_, err = s.run(ctx, m.GetId(), streamWait, areq, nil, func(e envelope.Envelope) error {
		if !sent {
			fe, err := entryOf(areq.Call, e)
			if err != nil {
				return err
			}
			sent = true
			return stream.Send(&hostv1.OpenReaderResponse{Frame: &hostv1.OpenReaderResponse_Entry{
				Entry: fe}})
		}
		if e.Kind != envelope.KindData {
			return errKind(areq.Call, e.Kind)
		}
		if len(e.Body) == 0 {
			return nil
		}
		return stream.Send(&hostv1.OpenReaderResponse{Frame: &hostv1.OpenReaderResponse_Data{
			Data: e.Body}})
	})
	return err
}

// OpenWriter streams a new file whose commit alone replaces the path, the helper checking its sum
func (s *Server) OpenWriter(ctx context.Context,
	stream *connect.ClientStream[hostv1.OpenWriterRequest]) (
	*connect.Response[hostv1.OpenWriterResponse], error,
) {
	c, err := s.enter(ctx, hostv1connect.HostServiceOpenWriterProcedure)
	if err != nil {
		return nil, err
	}
	if !stream.Receive() {
		if err := stream.Err(); err != nil {
			return nil, answer(err)
		}
		return nil, invalid("the stream sent no header")
	}
	h := stream.Msg().GetHeader()
	if h == nil {
		return nil, invalid("the stream's first message must be its header")
	}
	// another caller's id answers not found whatever the header holds
	if _, err := s.mine(c, h.GetId()); err != nil {
		return nil, answer(err)
	}
	if h.GetSize() > math.MaxInt64 {
		return nil, invalid("size %d is past the largest file", h.GetSize())
	}
	want := ""
	switch n := len(h.GetSha256()); n {
	case 0:
	case sha256.Size:
		want = hex.EncodeToString(h.GetSha256())
	default:
		return nil, invalid("sha256 holds %d bytes, not %d", n, sha256.Size)
	}
	areq := agentwire.Request{Call: agentwire.CallOpenWrite, Path: h.GetPath(),
		Size: int64(h.GetSize()), Mode: h.GetMode(), SHA256: want}
	in := &chunks{stream: stream}
	var entry *hostv1.FileEntry
	_, err = s.run(ctx, h.GetId(), streamWait, areq, in, func(e envelope.Envelope) error {
		if entry != nil {
			return errKind(areq.Call, e.Kind)
		}
		var err error
		entry, err = entryOf(areq.Call, e)
		return err
	})
	if err != nil {
		return nil, err
	}
	if entry == nil {
		return nil, connect.NewError(connect.CodeInternal,
			errors.New("the commit named no entry"))
	}
	return connect.NewResponse(&hostv1.OpenWriterResponse{Entry: entry}), nil
}

// chunks reads an OpenWriter stream's chunks as one input, which ends at its commit alone
type chunks struct {
	stream *connect.ClientStream[hostv1.OpenWriterRequest]
	buf    []byte
	sum    []byte
	err    error
}

// badStream refuses a writer stream that ends with no commit, which leaves the old file
func badStream(why string) error {
	return Refuse(hostv1.RefusalCode_REFUSAL_CODE_INVALID, "%s", why)
}

// The ways a writer stream ends with no commit
var (
	errNoCommit   = badStream("the stream ended with no commit")
	errBadCommit  = badStream("a commit's sha256 is 32 bytes")
	errTwoHeaders = badStream("a header after the first")
)

// Read hands out the chunks in order, io.EOF only after a commit with a 32-byte sum
func (c *chunks) Read(p []byte) (int, error) {
	for len(c.buf) == 0 {
		if c.err != nil {
			return 0, c.err
		}
		if !c.stream.Receive() {
			c.err = c.stream.Err()
			if c.err == nil {
				c.err = errNoCommit
			}
			continue
		}
		switch f := c.stream.Msg().GetFrame().(type) {
		case *hostv1.OpenWriterRequest_Chunk:
			c.buf = f.Chunk
		case *hostv1.OpenWriterRequest_Commit:
			c.sum, c.err = f.Commit.GetSha256(), io.EOF
			if len(c.sum) != sha256.Size {
				c.sum, c.err = nil, errBadCommit
			}
		default:
			c.err = errTwoHeaders
		}
	}
	n := copy(p, c.buf)
	c.buf = c.buf[n:]
	return n, nil
}

// CommitSum is the commit's SHA-256, which the helper checks the bytes it sent against
func (c *chunks) CommitSum() []byte { return c.sum }
