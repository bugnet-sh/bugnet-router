package self

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"math"
	"sync"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

const (
	// chunkSize is the most one OpenWriter chunk carries
	chunkSize = 256 << 10
	// maxReadLength is the most one ReadFile asks for, under maxMessage
	maxReadLength = 8 << 20
)

// ReadFile reads up to length bytes at offset and reports whether they reach the end of file
func (p *Provider) ReadFile(
	ctx context.Context, ref provider.Ref, path string, offset int64, length int,
) ([]byte, bool, error) {
	id, err := vmID(ref)
	if err != nil {
		return nil, false, err
	}
	if offset < 0 || length < 0 {
		return nil, false, invalid(fmt.Errorf("offset %d and length %d", offset, length))
	}
	resp, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.ReadFileResponse], error,
	) {
		return p.api.ReadFile(ctx, connect.NewRequest(&hostv1.ReadFileRequest{
			Id: id, Path: path, Offset: uint64(offset), Length: uint32(min(length, maxReadLength)),
		}))
	})
	if err != nil {
		return nil, false, err
	}
	if len(resp.GetData()) > length {
		return nil, false, internal(fmt.Errorf("the daemon read %d bytes of %d asked",
			len(resp.GetData()), length))
	}
	return resp.GetData(), resp.GetEof(), nil
}

// WriteFile replaces path with data and its mode exactly, making missing parents
func (p *Provider) WriteFile(
	ctx context.Context, ref provider.Ref, path string, data []byte, mode fs.FileMode,
) error {
	id, err := vmID(ref)
	if err != nil {
		return err
	}
	if mode&^fs.ModePerm != 0 {
		return invalid(fmt.Errorf("file mode %v is not permission bits", mode))
	}
	_, err = call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.WriteFileResponse], error,
	) {
		return p.api.WriteFile(ctx, connect.NewRequest(&hostv1.WriteFileRequest{
			Id: id, Path: path, Data: data, Mode: uint32(mode),
		}))
	})
	return err
}

// ListFiles lists path down to depth levels, the daemon walking at most MaxListDirs directories
func (p *Provider) ListFiles(
	ctx context.Context, ref provider.Ref, path string, depth int, into *provider.Listing,
) error {
	id, err := vmID(ref)
	if err != nil {
		return err
	}
	if depth < 1 {
		return invalid(fmt.Errorf("depth %d is below 1", depth))
	}
	// A full listing still asks for one entry, so a directory with more reads truncated
	limit := uint32(min(max(into.Room(), 1), math.MaxInt32))
	resp, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.ListFilesResponse], error,
	) {
		return p.api.ListFiles(ctx, connect.NewRequest(&hostv1.ListFilesRequest{
			Id: id, Path: path, Depth: uint32(min(depth, math.MaxInt32)), Limit: limit,
		}))
	})
	if err != nil {
		return err
	}
	for _, e := range resp.GetEntries() {
		if !into.Add(entryOf(e)) {
			break
		}
	}
	if resp.GetTruncated() {
		into.Truncated = true
	}
	return nil
}

// StatFile describes path without following a final symlink
func (p *Provider) StatFile(
	ctx context.Context, ref provider.Ref, path string,
) (provider.FileEntry, error) {
	id, err := vmID(ref)
	if err != nil {
		return provider.FileEntry{}, err
	}
	resp, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.StatFileResponse], error,
	) {
		return p.api.StatFile(ctx, connect.NewRequest(&hostv1.StatFileRequest{
			Id: id, Path: path,
		}))
	})
	if err != nil {
		return provider.FileEntry{}, err
	}
	return entryOf(resp.GetEntry()), nil
}

// entryOf is the daemon's file entry as the port describes one
func entryOf(e *hostv1.FileEntry) provider.FileEntry {
	return provider.FileEntry{
		Path: e.GetPath(), Size: int64(min(e.GetSize(), math.MaxInt64)), IsDir: e.GetIsDir(),
		Mode: fs.FileMode(e.GetMode()), Modified: timeOf(e.GetModified()),
		Regular: e.GetRegular(),
	}
}

/* Reader */

// OpenReader streams a regular file from offset to the size it had when the daemon opened it
func (p *Provider) OpenReader(
	ctx context.Context, ref provider.Ref, path string, offset int64,
) (provider.FileReader, error) {
	id, err := vmID(ref)
	if err != nil {
		return nil, err
	}
	if offset < 0 {
		return nil, invalid(fmt.Errorf("offset %d is negative", offset))
	}
	sctx, cancel := context.WithCancel(ctx)
	stream, err := p.api.OpenReader(sctx, connect.NewRequest(&hostv1.OpenReaderRequest{
		Id: id, Path: path, Offset: uint64(offset),
	}))
	if err != nil {
		cancel()
		return nil, streamError(err)
	}
	body := &readerBody{stream: stream, cancel: cancel}
	info, err := body.first()
	switch {
	case err != nil:
	case !info.Regular:
		err = invalid(fmt.Errorf("%s is not a regular file", path))
	case offset > info.Size:
		err = invalid(fmt.Errorf("offset %d is past the end of %s at %d", offset, path,
			info.Size))
	}
	if err != nil {
		_ = body.Close()
		return nil, err
	}
	return provider.NewFileReader(ctx, body, info, offset, streamError), nil
}

// readerBody is the file's data frames as one byte stream
type readerBody struct {
	cancel context.CancelFunc
	// mu keeps Close from closing the stream under a Read that waits on it
	mu     sync.Mutex
	stream *connect.ServerStreamForClient[hostv1.OpenReaderResponse]
	buf    []byte
	err    error
}

// first reads the stream's first message, the file as the daemon opened it
func (b *readerBody) first() (provider.FileEntry, error) {
	if !b.stream.Receive() {
		if err := b.stream.Err(); err != nil {
			return provider.FileEntry{}, streamError(err)
		}
		return provider.FileEntry{}, internal(errors.New("the reader stream ended at once"))
	}
	e, ok := b.stream.Msg().GetFrame().(*hostv1.OpenReaderResponse_Entry)
	if !ok {
		return provider.FileEntry{}, internal(errors.New("the reader stream began with data"))
	}
	return entryOf(e.Entry), nil
}

// Read returns a bare io.EOF where the daemon ended the stream, which NewFileReader checks
func (b *readerBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.buf) == 0 {
		if b.err != nil {
			return 0, b.err
		}
		if !b.stream.Receive() {
			b.err = cmpErr(b.stream.Err(), io.EOF)
			continue
		}
		data, ok := b.stream.Msg().GetFrame().(*hostv1.OpenReaderResponse_Data)
		if !ok {
			b.err = internal(errors.New("the reader stream sent a second entry"))
			continue
		}
		b.buf = data.Data
	}
	n := copy(p, b.buf)
	b.buf = b.buf[n:]
	return n, nil
}

func (b *readerBody) Close() error {
	b.cancel()
	b.mu.Lock()
	defer b.mu.Unlock()
	_ = b.stream.Close()
	return nil
}

// cmpErr is err, or def when err is nil
func cmpErr(err, def error) error {
	if err != nil {
		return err
	}
	return def
}

/* Writer */

// OpenWriter streams spec.Size bytes into path, which only the commit replaces
func (p *Provider) OpenWriter(
	ctx context.Context, ref provider.Ref, path string, spec provider.WriteSpec,
) (provider.FileWriter, error) {
	id, err := vmID(ref)
	if err != nil {
		return nil, err
	}
	if err := spec.Check(); err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(ctx)
	w := &writeTarget{
		stream: p.api.OpenWriter(sctx), cancel: cancel, sum: sha256.New(), want: spec.SHA256,
	}
	header := &hostv1.WriterHeader{
		Id: id, Path: path, Size: uint64(spec.Size), Mode: uint32(spec.Mode),
		Sha256: spec.SHA256,
	}
	w.mu.Lock()
	err = w.send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Header{
		Header: header,
	}})
	w.mu.Unlock()
	if err != nil {
		_ = w.Discard(ctx)
		return nil, err
	}
	return provider.NewFileWriter(ctx, spec, w), nil
}

// writeTarget sends chunks of 256 KiB and a commit with the SHA-256 of what it sent
type writeTarget struct {
	cancel context.CancelFunc
	// mu keeps Discard from closing the stream under a Send that waits on it
	mu     sync.Mutex
	stream *connect.ClientStreamForClient[hostv1.OpenWriterRequest, hostv1.OpenWriterResponse]
	sum    hash.Hash
	// want is the caller's expected SHA-256, nil when it gave none
	want []byte
}

func (w *writeTarget) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for len(p) > 0 {
		c := p[:min(len(p), chunkSize)]
		err := w.send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Chunk{
			Chunk: c,
		}})
		if err != nil {
			return n, err
		}
		w.sum.Write(c)
		n += len(c)
		p = p[len(c):]
	}
	return n, nil
}

// send sends one message, reading the daemon's answer when it already ended the stream
func (w *writeTarget) send(m *hostv1.OpenWriterRequest) error {
	err := w.stream.Send(m)
	if errors.Is(err, io.EOF) {
		_, err = w.stream.CloseAndReceive()
		return streamError(cmpErr(err, errors.New("the daemon ended the writer stream")))
	}
	if err != nil {
		return streamError(err)
	}
	return nil
}

// Finish checks the sums, then commits with the SHA-256 of the bytes sent
func (w *writeTarget) Finish(ctx context.Context, sum []byte) (provider.FileEntry, error) {
	got := w.sum.Sum(nil)
	for _, want := range [][]byte{sum, w.want} {
		if want != nil && !bytes.Equal(want, got) {
			return provider.FileEntry{}, invalid(errors.New("the bytes written do not match " +
				"the expected SHA-256"))
		}
	}
	stop := context.AfterFunc(ctx, w.cancel)
	defer stop()
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.stream.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Commit{
		Commit: &hostv1.Commit{Sha256: got},
	}})
	if err != nil && !errors.Is(err, io.EOF) {
		_, _ = w.stream.CloseAndReceive()
		return provider.FileEntry{}, streamError(err)
	}
	resp, err := w.stream.CloseAndReceive()
	if err != nil {
		return provider.FileEntry{}, streamError(err)
	}
	w.cancel()
	return entryOf(resp.Msg.GetEntry()), nil
}

// Discard ends the stream with no commit, so the daemon removes its temporary file
func (w *writeTarget) Discard(context.Context) error {
	w.cancel()
	w.mu.Lock()
	defer w.mu.Unlock()
	_, _ = w.stream.CloseAndReceive()
	return nil
}
