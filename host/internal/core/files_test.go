package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/helper"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// entryOut sends one file entry as the helper does
func entryOut(out func(envelope.Envelope) error, e envelope.Entry) error {
	b, err := envelope.EncodeEntry(e)
	if err != nil {
		return err
	}
	return out(envelope.Envelope{Kind: envelope.KindEntry, Body: b})
}

func dataOut(out func(envelope.Envelope) error, b []byte) error {
	return out(envelope.Envelope{Kind: envelope.KindData, Body: b})
}

func TestReadFileAnswersBytesAndEOF(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.agents.script(agentwire.CallRead, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		for _, s := range []string{"ab", "", "c"} {
			if err := dataOut(out, []byte(s)); err != nil {
				return failedEnd, err
			}
		}
		return envelope.End{EOF: true}, nil
	})
	cl := h.client(t, "self-client")
	resp, err := cl.ReadFile(context.Background(), connect.NewRequest(&hostv1.ReadFileRequest{
		Id: rec.ID, Path: "/etc/os-release", Offset: 7, Length: 3}))
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Msg.GetData()) != "abc" || !resp.Msg.GetEof() {
		t.Errorf("the read answered %q eof %v", resp.Msg.GetData(), resp.Msg.GetEof())
	}
	q, _ := r.agents.last(agentwire.CallRead)
	if q.Path != "/etc/os-release" || q.Offset != 7 || q.Length != 3 {
		t.Errorf("the agent got %+v", q)
	}
	// a length past one message is cut to maxRead, which a read answers up to
	if _, err := cl.ReadFile(context.Background(), connect.NewRequest(&hostv1.ReadFileRequest{
		Id: rec.ID, Path: "/a", Length: 1<<32 - 1})); err != nil {
		t.Fatal(err)
	}
	if q, _ := r.agents.last(agentwire.CallRead); q.Length != maxRead {
		t.Errorf("a read of 4 GiB asked the agent for %d bytes, want %d", q.Length, maxRead)
	}
	if _, err := cl.ReadFile(context.Background(), connect.NewRequest(&hostv1.ReadFileRequest{
		Id: rec.ID, Path: "/a", Offset: 1 << 63})); err == nil {
		t.Error("an offset past int64 was read")
	} else if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
		t.Errorf("an offset past int64 answered %v", err)
	}
	// a missing file is not_found, as the agent says
	r.agents.script(agentwire.CallRead, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{Code: envelope.CodeNotFound}, nil
	})
	_, err = cl.ReadFile(context.Background(), connect.NewRequest(&hostv1.ReadFileRequest{
		Id: rec.ID, Path: "/nope", Length: 3}))
	if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
		t.Errorf("a missing file answered %v", err)
	}
}

func TestWriteFileSendsBytesAndSum(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	body := []byte("#!/bin/sh\necho hi\n")
	var got []byte
	r.agents.script(agentwire.CallWrite, func(_ context.Context, _ records.Record,
		_ agentwire.Request, in io.Reader, _ func(envelope.Envelope) error) (envelope.End,
		error) {
		var err error
		got, err = io.ReadAll(in)
		if err != nil {
			return failedEnd, err
		}
		return envelope.End{}, nil
	})
	cl := h.client(t, "self-client")
	if _, err := cl.WriteFile(context.Background(), connect.NewRequest(&hostv1.WriteFileRequest{
		Id: rec.ID, Path: "/root/run.sh", Data: body, Mode: 0o755})); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	q, _ := r.agents.last(agentwire.CallWrite)
	if q.Path != "/root/run.sh" || q.Size != int64(len(body)) || q.Mode != 0o755 ||
		q.SHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("the agent got %+v", q)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("the agent read %q", got)
	}
	r.agents.script(agentwire.CallWrite, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{Code: envelope.CodeNoSpace}, nil
	})
	_, err := cl.WriteFile(context.Background(), connect.NewRequest(&hostv1.WriteFileRequest{
		Id: rec.ID, Path: "/root/big", Data: body, Mode: 0o644}))
	if c, code := refusal(t, err); c != connect.CodeResourceExhausted ||
		code != hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE {
		t.Errorf("a full disk answered %v", err)
	}
}

func TestListAndStatAnswerEntries(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	mod := time.Date(2026, 12, 5, 10, 0, 0, 123, time.UTC)
	file := envelope.Entry{Path: "/root/a", Size: 3, Mode: 0o644, ModUnixNano: mod.UnixNano(),
		Regular: true}
	dir := envelope.Entry{Path: "/root/d", Size: 4096, Mode: 0o20000000755,
		ModUnixNano: mod.UnixNano(), IsDir: true}
	r.agents.script(agentwire.CallList, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		for _, e := range []envelope.Entry{file, dir} {
			if err := entryOut(out, e); err != nil {
				return failedEnd, err
			}
		}
		return envelope.End{Truncated: true}, nil
	})
	r.agents.script(agentwire.CallStat, func(_ context.Context, _ records.Record,
		_ agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		return envelope.End{}, entryOut(out, file)
	})
	cl := h.client(t, "self-client")
	list, err := cl.ListFiles(context.Background(), connect.NewRequest(&hostv1.ListFilesRequest{
		Id: rec.ID, Path: "/root", Depth: 2, Limit: 2}))
	if err != nil {
		t.Fatal(err)
	}
	if q, _ := r.agents.last(agentwire.CallList); q.Path != "/root" || q.Depth != 2 ||
		q.Limit != 2 {
		t.Errorf("the agent got %+v", q)
	}
	es := list.Msg.GetEntries()
	if len(es) != 2 || !list.Msg.GetTruncated() {
		t.Fatalf("the list answered %v", list.Msg)
	}
	check := func(what string, got *hostv1.FileEntry, want envelope.Entry) {
		t.Helper()
		if got.GetPath() != want.Path || got.GetSize() != uint64(want.Size) ||
			got.GetMode() != want.Mode || got.GetIsDir() != want.IsDir ||
			got.GetRegular() != want.Regular || !got.GetModified().AsTime().Equal(mod) {
			t.Errorf("%s answered %v, want %+v", what, got, want)
		}
	}
	check("the list's file", es[0], file)
	check("the list's directory", es[1], dir)
	st, err := cl.StatFile(context.Background(), connect.NewRequest(&hostv1.StatFileRequest{
		Id: rec.ID, Path: "/root/a"}))
	if err != nil {
		t.Fatal(err)
	}
	check("the stat", st.Msg.GetEntry(), file)
}

func TestOpenReaderFirstMessageIsEntry(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	body := []byte("0123456789")
	r.agents.script(agentwire.CallOpenRead, func(_ context.Context, _ records.Record,
		req agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		if req.Path == "/nope" {
			return envelope.End{Code: envelope.CodeNotFound}, nil
		}
		if err := entryOut(out, envelope.Entry{Path: req.Path, Size: int64(len(body)),
			Mode: 0o600, Regular: true}); err != nil {
			return failedEnd, err
		}
		for _, chunk := range [][]byte{body[req.Offset:6], body[6:]} {
			if err := dataOut(out, chunk); err != nil {
				return failedEnd, err
			}
		}
		return envelope.End{EOF: true}, nil
	})
	cl := h.streamClient(t, "self-client")
	stream, err := cl.OpenReader(context.Background(), connect.NewRequest(
		&hostv1.OpenReaderRequest{Id: rec.ID, Path: "/root/f", Offset: 2}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if !stream.Receive() {
		t.Fatal(stream.Err())
	}
	e := stream.Msg().GetEntry()
	if e == nil || e.GetSize() != 10 || !e.GetRegular() || e.GetPath() != "/root/f" {
		t.Fatalf("the first message is %v, want the entry", stream.Msg())
	}
	var got []byte
	for stream.Receive() {
		d, ok := stream.Msg().GetFrame().(*hostv1.OpenReaderResponse_Data)
		if !ok {
			t.Fatalf("a message after the entry is %v", stream.Msg())
		}
		got = append(got, d.Data...)
	}
	if err := stream.Err(); err != nil || string(got) != "23456789" {
		t.Fatalf("the stream carried %q: %v", got, err)
	}
	missing, err := cl.OpenReader(context.Background(), connect.NewRequest(
		&hostv1.OpenReaderRequest{Id: rec.ID, Path: "/nope"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = missing.Close() }()
	if missing.Receive() {
		t.Fatalf("a missing file sent %v", missing.Msg())
	}
	if _, code := refusal(t, missing.Err()); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
		t.Errorf("a missing file answered %v", missing.Err())
	}
}

// fakeDisk is the guest's files as a scripted open_write sees them, committed on a right sum
type fakeDisk struct {
	mu    sync.Mutex
	files map[string][]byte
	// reads is what each open_write read from its input, and how that input ended
	reads map[string]error
}

func (d *fakeDisk) get(path string) []byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.files[path]
}

// openWrite reads the chunks, checks the commit's sum as the helper does, then replaces the file
func (d *fakeDisk) openWrite(_ context.Context, _ records.Record, req agentwire.Request,
	in io.Reader, out func(envelope.Envelope) error) (envelope.End, error) {
	if req.Path == "/full/f" {
		// the agent refuses at the first byte it cannot write
		buf := make([]byte, 1)
		_, _ = in.Read(buf)
		return envelope.End{Code: envelope.CodeNoSpace}, nil
	}
	b, err := io.ReadAll(in)
	d.mu.Lock()
	d.reads[req.Path] = err
	d.mu.Unlock()
	if err != nil {
		return failedEnd, err
	}
	c, ok := in.(helper.Committer)
	if !ok {
		return failedEnd, errors.New("an open_write input with no commit sum")
	}
	sum := sha256.Sum256(b)
	if int64(len(b)) != req.Size || !bytes.Equal(c.CommitSum(), sum[:]) {
		return envelope.End{Code: envelope.CodeInvalid}, nil
	}
	d.mu.Lock()
	d.files[req.Path] = b
	d.mu.Unlock()
	if err := entryOut(out, envelope.Entry{Path: req.Path, Size: int64(len(b)),
		Mode: req.Mode, Regular: true}); err != nil {
		return failedEnd, err
	}
	return envelope.End{}, nil
}

// writeStream opens an OpenWriter stream for path and sends its header and chunks
func writeStream(ctx context.Context, t *testing.T, cl hostv1connect.HostServiceClient,
	id, path string, body []byte) *connect.ClientStreamForClient[hostv1.OpenWriterRequest,
	hostv1.OpenWriterResponse] {
	t.Helper()
	sum := sha256.Sum256(body)
	s := cl.OpenWriter(ctx)
	if err := s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Header{
		Header: &hostv1.WriterHeader{Id: id, Path: path, Size: uint64(len(body)), Mode: 0o640,
			Sha256: sum[:]}}}); err != nil {
		t.Fatal(err)
	}
	for at := 0; at < len(body); at += 256 << 10 {
		chunk := body[at:min(at+256<<10, len(body))]
		err := s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Chunk{
			Chunk: chunk}})
		// the daemon ended the stream early, which CloseAndReceive reads
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func commit(sum []byte) *hostv1.OpenWriterRequest {
	return &hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Commit{
		Commit: &hostv1.Commit{Sha256: sum}}}
}

func TestOpenWriterCommit(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	disk := &fakeDisk{files: map[string][]byte{}, reads: map[string]error{}}
	r.agents.script(agentwire.CallOpenWrite, disk.openWrite)
	cl := h.streamClient(t, "self-client")
	old := []byte("old")
	body := make([]byte, 1<<20)
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)

	t.Run("a right sum replaces the file", func(t *testing.T) {
		disk.files["/root/f"] = old
		s := writeStream(context.Background(), t, cl, rec.ID, "/root/f", body)
		if err := s.Send(commit(sum[:])); err != nil {
			t.Fatal(err)
		}
		resp, err := s.CloseAndReceive()
		if err != nil {
			t.Fatal(err)
		}
		if e := resp.Msg.GetEntry(); e.GetSize() != 1<<20 || e.GetPath() != "/root/f" ||
			e.GetMode() != 0o640 {
			t.Errorf("the commit answered %v", resp.Msg)
		}
		if !bytes.Equal(disk.get("/root/f"), body) {
			t.Error("the file does not hold the bytes sent")
		}
		q, _ := r.agents.last(agentwire.CallOpenWrite)
		if q.Size != 1<<20 || q.Mode != 0o640 || q.SHA256 != hex.EncodeToString(sum[:]) {
			t.Errorf("the agent got %+v", q)
		}
	})
	t.Run("a wrong sum leaves the old file", func(t *testing.T) {
		disk.files["/root/f"] = old
		s := writeStream(context.Background(), t, cl, rec.ID, "/root/f", body)
		wrong := sha256.Sum256([]byte("other"))
		if err := s.Send(commit(wrong[:])); err != nil {
			t.Fatal(err)
		}
		_, err := s.CloseAndReceive()
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a wrong sum answered %v", err)
		}
		if !bytes.Equal(disk.get("/root/f"), old) {
			t.Error("a wrong sum replaced the file")
		}
	})
	t.Run("a cancelled stream leaves the old file", func(t *testing.T) {
		disk.files["/root/c"] = old
		ctx, cancel := context.WithCancel(context.Background())
		s := writeStream(ctx, t, cl, rec.ID, "/root/c", body[:512<<10])
		cancel()
		_, _ = s.CloseAndReceive()
		deadline := time.Now().Add(2 * time.Second)
		for {
			disk.mu.Lock()
			err, ended := disk.reads["/root/c"]
			disk.mu.Unlock()
			if ended {
				if err == nil {
					t.Error("the cancelled stream read as complete")
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the cancelled stream never ended its write")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !bytes.Equal(disk.get("/root/c"), old) {
			t.Error("a cancelled stream replaced the file")
		}
	})
	t.Run("a stream closed with no commit leaves the old file", func(t *testing.T) {
		disk.files["/root/n"] = old
		s := writeStream(context.Background(), t, cl, rec.ID, "/root/n", body)
		_, err := s.CloseAndReceive()
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a stream with no commit answered %v", err)
		}
		if !bytes.Equal(disk.get("/root/n"), old) {
			t.Error("a stream with no commit replaced the file")
		}
	})
	t.Run("ENOSPC is no_space", func(t *testing.T) {
		s := writeStream(context.Background(), t, cl, rec.ID, "/full/f", body)
		_ = s.Send(commit(sum[:]))
		_, err := s.CloseAndReceive()
		if c, code := refusal(t, err); c != connect.CodeResourceExhausted ||
			code != hostv1.RefusalCode_REFUSAL_CODE_NO_SPACE {
			t.Errorf("a full disk answered %v", err)
		}
	})
	t.Run("a stream that opens with a chunk", func(t *testing.T) {
		s := cl.OpenWriter(context.Background())
		_ = s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Chunk{
			Chunk: []byte("x")}})
		_, err := s.CloseAndReceive()
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_INVALID {
			t.Errorf("a stream with no header answered %v", err)
		}
	})
}

// everyCall makes each exec and file call on id, answering each call's error by its name
func everyCall(t *testing.T, cl hostv1connect.HostServiceClient, id string) map[string]error {
	t.Helper()
	ctx := context.Background()
	out := map[string]error{}
	stream, err := cl.Exec(ctx, connect.NewRequest(&hostv1.ExecRequest{Id: id,
		Argv: []string{"true"}}))
	if err == nil {
		for stream.Receive() {
		}
		err = stream.Err()
		_ = stream.Close()
	}
	out["Exec"] = err
	_, out["ReadFile"] = cl.ReadFile(ctx, connect.NewRequest(&hostv1.ReadFileRequest{Id: id,
		Path: "/a", Length: 1}))
	_, out["WriteFile"] = cl.WriteFile(ctx, connect.NewRequest(&hostv1.WriteFileRequest{Id: id,
		Path: "/a", Data: []byte("a"), Mode: 0o644}))
	_, out["ListFiles"] = cl.ListFiles(ctx, connect.NewRequest(&hostv1.ListFilesRequest{Id: id,
		Path: "/", Depth: 1}))
	_, out["StatFile"] = cl.StatFile(ctx, connect.NewRequest(&hostv1.StatFileRequest{Id: id,
		Path: "/a"}))
	rd, err := cl.OpenReader(ctx, connect.NewRequest(&hostv1.OpenReaderRequest{Id: id,
		Path: "/a"}))
	if err == nil {
		for rd.Receive() {
		}
		err = rd.Err()
		_ = rd.Close()
	}
	out["OpenReader"] = err
	s := cl.OpenWriter(ctx)
	sum := sha256.Sum256([]byte("a"))
	_ = s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Header{
		Header: &hostv1.WriterHeader{Id: id, Path: "/a", Size: 1, Mode: 0o644}}})
	_ = s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Chunk{
		Chunk: []byte("a")}})
	_ = s.Send(commit(sum[:]))
	_, out["OpenWriter"] = s.CloseAndReceive()
	return out
}

func TestNotFoundOnGoneVM(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	cl := h.streamClient(t, "self-client")
	unknown := records.VMID("self-client", "main", "never")
	for _, id := range []string{rec.ID, unknown} {
		r.clearLog()
		for call, err := range everyCall(t, cl, id) {
			if c, code := refusal(t, err); c != connect.CodeNotFound ||
				code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
				t.Errorf("%s on %s answered %v, want not_found", call, id, err)
			}
		}
		if steps := r.steps(); len(steps) != 0 {
			t.Errorf("calls on a VM that is not live did %v", steps)
		}
	}
	// another caller's live VM reads as no VM at all
	other := r.create(r.prod(), "k2", "2x2", time.Hour)
	for call, err := range everyCall(t, h.streamClient(t, "dev-client"), other.ID) {
		if _, code := refusal(t, err); code != hostv1.RefusalCode_REFUSAL_CODE_NOT_FOUND {
			t.Errorf("dev-client's %s on self-client's VM answered %v", call, err)
		}
	}
	if _, ok := r.agents.last(agentwire.CallExec); ok {
		t.Error("a call on another caller's VM reached its agent")
	}
}

// answerAll scripts every exec and file call to end as the helper would on success
func answerAll(r *rig) {
	r.agents.script(agentwire.CallExec, func(context.Context, records.Record,
		agentwire.Request, io.Reader, func(envelope.Envelope) error) (envelope.End, error) {
		return envelope.End{HasExit: true}, nil
	})
	entry := func(_ context.Context, _ records.Record, req agentwire.Request, in io.Reader,
		out func(envelope.Envelope) error) (envelope.End, error) {
		if in != nil {
			if _, err := io.Copy(io.Discard, in); err != nil {
				return failedEnd, err
			}
		}
		return envelope.End{}, entryOut(out, envelope.Entry{Path: req.Path, Regular: true})
	}
	r.agents.script(agentwire.CallStat, entry)
	r.agents.script(agentwire.CallOpenWrite, entry)
	r.agents.script(agentwire.CallOpenRead, func(_ context.Context, _ records.Record,
		req agentwire.Request, _ io.Reader, out func(envelope.Envelope) error) (envelope.End,
		error) {
		return envelope.End{EOF: true}, entryOut(out, envelope.Entry{Path: req.Path,
			Regular: true})
	})
	r.agents.script(agentwire.CallWrite, func(_ context.Context, _ records.Record,
		_ agentwire.Request, in io.Reader, _ func(envelope.Envelope) error) (envelope.End,
		error) {
		_, err := io.Copy(io.Discard, in)
		return envelope.End{}, err
	})
}

func TestEveryCallSucceedsOnALiveVM(t *testing.T) {
	r, h := coreHarness(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	answerAll(r)
	for call, err := range everyCall(t, h.streamClient(t, "self-client"), rec.ID) {
		if err != nil {
			t.Errorf("%s: %v", call, err)
		}
	}
	if n := r.core.calls(rec.ID); n != 0 {
		t.Errorf("the core holds %d calls after all ended", n)
	}
}

// wakeCall makes one call on a paused VM and checks it woke the VM before its agent call
func wakeCall(t *testing.T, r *rig, id, name, agentCall string, call func() error) {
	t.Helper()
	r.advance(70 * time.Second)
	r.core.Sweep()
	if !r.core.paused(id) {
		t.Fatalf("the VM did not pause before %s", name)
	}
	r.clearLog()
	if err := call(); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if got := r.steps(); !subsequence(got, []string{"resume", "balloon 0", agentCall}) {
		t.Errorf("%s on a paused VM did %v, want a wake before the %s call", name, got,
			agentCall)
	}
	if r.core.paused(id) {
		t.Errorf("the VM reads paused after %s", name)
	}
}

// wakeEveryCall is the exec and file half of TestEveryCallWakesAPausedVM (S24)
func wakeEveryCall(t *testing.T, r *rig, id string) {
	t.Helper()
	answerAll(r)
	h := newHarnessWith(t, r.core, r.store)
	cl := h.streamClient(t, "self-client")
	ctx := context.Background()
	wakeCall(t, r, id, "ReadFile", agentwire.CallRead, func() error {
		_, err := cl.ReadFile(ctx, connect.NewRequest(&hostv1.ReadFileRequest{Id: id,
			Path: "/a", Length: 1}))
		return err
	})
	wakeCall(t, r, id, "OpenWriter", agentwire.CallOpenWrite, func() error {
		s := cl.OpenWriter(ctx)
		sum := sha256.Sum256([]byte("a"))
		_ = s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Header{
			Header: &hostv1.WriterHeader{Id: id, Path: "/a", Size: 1, Mode: 0o644}}})
		_ = s.Send(&hostv1.OpenWriterRequest{Frame: &hostv1.OpenWriterRequest_Chunk{
			Chunk: []byte("a")}})
		_ = s.Send(commit(sum[:]))
		_, err := s.CloseAndReceive()
		return err
	})
	wakeCall(t, r, id, "ListFiles", agentwire.CallList, func() error {
		_, err := cl.ListFiles(ctx, connect.NewRequest(&hostv1.ListFilesRequest{Id: id,
			Path: "/", Depth: 1}))
		return err
	})
	wakeCall(t, r, id, "Exec", agentwire.CallExec, func() error {
		stream, err := cl.Exec(ctx, connect.NewRequest(&hostv1.ExecRequest{Id: id,
			Argv: []string{"true"}}))
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
		}
		if err := stream.Err(); err != nil {
			return fmt.Errorf("exec: %w", err)
		}
		return nil
	})
}
