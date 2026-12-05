package helper

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-run/agentwire"
)

const (
	// callWait bounds how long the helper waits for the core's call
	callWait = 10 * time.Second
	// finishWait bounds the write of the last envelope once the call has ended
	finishWait = time.Second
	// maxOKLine caps Firecracker's answer to CONNECT, OK and a port of at most 10 digits
	maxOKLine = 16
	// memoryLimit keeps the helper's heap well under its group's memory.max
	memoryLimit = 40 << 20
	// maxExit is the largest exit an exec reports, 128 plus a signal included
	maxExit = 255
	// maxProcs is the helper's GOMAXPROCS, enough for one relay
	maxProcs = 2
)

// Main hardens the helper, writes CONNECT 52 on fd 3, reads the OK line and relays to fd 4
func Main(vsock, core *os.File) int {
	vc, cc, err := setup(vsock, core)
	if err != nil {
		if cc != nil {
			refuseSetup(cc)
		}
		return 1
	}
	serve(vc, cc, time.Now)
	return 0
}

// setup closes what it inherited, refuses root, takes both sockets and hardens the process
func setup(vsock, core *os.File) (net.Conn, net.Conn, error) {
	// fds 3 and 4 are the sockets, anything above came by mistake and stays out of the relay
	inherited := closeInherited()
	cc, err := fileConn(core)
	if err != nil {
		_ = vsock.Close()
		return nil, nil, err
	}
	// cc goes back with every later failure, so the core hears why the call fails
	if inherited != nil {
		_ = vsock.Close()
		return nil, cc, inherited
	}
	if os.Geteuid() == 0 || os.Getegid() == 0 {
		_ = vsock.Close()
		return nil, cc, errors.New("helper: never as root")
	}
	vc, err := fileConn(vsock)
	if err != nil {
		return nil, cc, err
	}
	debug.SetMemoryLimit(memoryLimit)
	// A fixed count keeps the threads well under pids.max and stops the runtime's CPU-limit reads
	runtime.GOMAXPROCS(maxProcs)
	// Both sockets are pollable before the filter, which leaves no call to make them so
	if err := harden(); err != nil {
		_ = vc.Close()
		return nil, cc, err
	}
	return vc, cc, nil
}

// refuseSetup waits for the core's call, then fails it with FailSetup, so the core sees why
func refuseSetup(cc net.Conn) {
	defer func() { _ = cc.Close() }()
	_ = cc.SetDeadline(time.Now().Add(callWait))
	if _, err := envelope.Read(cc); err != nil {
		return
	}
	_ = envelope.Write(cc, envelope.Envelope{Kind: envelope.KindFail,
		Body: []byte{envelope.FailSetup}})
}

// fileConn turns an inherited socket into a connection whose deadlines work, closing the file
func fileConn(f *os.File) (net.Conn, error) {
	if f == nil {
		return nil, errors.New("helper: a descriptor is missing")
	}
	defer func() { _ = f.Close() }()
	return net.FileConn(f)
}

// outcome is how a call ends, an end, a failure reason, or nothing when the core has left
type outcome struct {
	end    envelope.End
	fail   byte
	silent bool
}

func failWith(reason byte) outcome { return outcome{fail: reason} }

// refused is the end of a call the helper will not carry or whose input is wrong
var refused = outcome{end: envelope.End{Code: envelope.CodeInvalid}}

// session is one call the helper relays between the agent and the core
type session struct {
	vsock, core net.Conn
	now         func() time.Time
	deadline    time.Time
	req         agentwire.Request

	mu        sync.Mutex
	result    *outcome
	sent      int64
	committed bool
}

// serve relays one call, then closes both connections
func serve(vsock, core net.Conn, now func() time.Time) {
	s := &session{vsock: vsock, core: core, now: now}
	defer func() { _ = core.Close() }()
	o, _ := s.decide(s.run())
	s.finish(o)
}

// decide keeps the first outcome either side reaches and says whether o was it
func (s *session) decide(o outcome) (outcome, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.result == nil {
		s.result = &o
		return o, true
	}
	return *s.result, false
}

// stop ends the call from the core's side, closing the agent so the relay wakes
func (s *session) stop(o outcome) {
	if _, won := s.decide(o); won {
		_ = s.vsock.Close()
	}
}

// finish closes the agent first, so an unfinished write never commits, then tells the core
func (s *session) finish(o outcome) {
	_ = s.vsock.Close()
	if o.silent {
		return
	}
	_ = s.core.SetWriteDeadline(s.now().Add(finishWait))
	e := envelope.Envelope{Kind: envelope.KindEnd, Body: envelope.EncodeEnd(o.end)}
	if o.fail != 0 {
		e = envelope.Envelope{Kind: envelope.KindFail, Body: []byte{o.fail}}
	}
	_ = envelope.Write(s.core, e)
}

// callable lists the calls whose results the envelopes carry, realpath's path among none
var callable = map[string]bool{
	agentwire.CallPing: true, agentwire.CallIdentity: true, agentwire.CallExec: true,
	agentwire.CallRead: true, agentwire.CallWrite: true, agentwire.CallList: true,
	agentwire.CallStat: true, agentwire.CallOpenRead: true, agentwire.CallOpenWrite: true,
}

func (s *session) run() outcome {
	if err := s.core.SetReadDeadline(s.now().Add(callWait)); err != nil {
		return outcome{silent: true}
	}
	e, err := envelope.Read(s.core)
	if err != nil {
		return outcome{silent: true}
	}
	if e.Kind != envelope.KindCall {
		return refused
	}
	s.deadline, s.req, err = decodeCall(e.Body)
	if err != nil || !callable[s.req.Call] {
		return refused
	}
	if !s.now().Before(s.deadline) {
		return failWith(envelope.FailDeadline)
	}
	if s.vsock.SetDeadline(s.deadline) != nil || s.core.SetDeadline(s.deadline) != nil {
		return failWith(envelope.FailIO)
	}
	if o, ok := s.connect(); !ok {
		return o
	}
	js, err := json.Marshal(s.req)
	if err != nil {
		return refused
	}
	if err := agentwire.WriteFrame(s.vsock, agentwire.Frame{Kind: agentwire.KindReq,
		Payload: js}); err != nil {
		return ioFail(err)
	}
	if s.req.Call == agentwire.CallWrite || s.req.Call == agentwire.CallOpenWrite {
		go s.pump()
	} else {
		go s.watch()
	}
	return s.relay(agentwire.NewReader(s.vsock, agentwire.Limits{Deadline: s.deadline}))
}

// connect writes CONNECT 52 and reads Firecracker's OK line a byte at a time, so no frame is lost
func (s *session) connect() (outcome, bool) {
	if _, err := fmt.Fprintf(s.vsock, "CONNECT %d\n", agentwire.Port); err != nil {
		return connFail(err), false
	}
	line := make([]byte, 0, maxOKLine)
	var b [1]byte
	for {
		n, err := s.vsock.Read(b[:])
		if n == 1 {
			if b[0] == '\n' {
				break
			}
			if len(line) == maxOKLine {
				return failWith(envelope.FailConnect), false
			}
			line = append(line, b[0])
		}
		if err != nil {
			return connFail(err), false
		}
	}
	if !okLine(line) {
		return failWith(envelope.FailConnect), false
	}
	return outcome{}, true
}

// okLine says whether line is OK, a space and the host port, 1 to 10 digits
func okLine(line []byte) bool {
	port, found := bytes.CutPrefix(line, []byte("OK "))
	if !found || len(port) == 0 || len(port) > 10 {
		return false
	}
	for _, c := range port {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func timedOut(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &ne) && ne.Timeout()
}

func connFail(err error) outcome {
	if timedOut(err) {
		return failWith(envelope.FailDeadline)
	}
	return failWith(envelope.FailConnect)
}

func ioFail(err error) outcome {
	if timedOut(err) {
		return failWith(envelope.FailDeadline)
	}
	return failWith(envelope.FailIO)
}

// readFail names why the agent's frames stopped
func readFail(err error) outcome {
	switch {
	case errors.Is(err, agentwire.ErrFlood):
		return failWith(envelope.FailFlood)
	case errors.Is(err, agentwire.ErrDeadline), timedOut(err):
		return failWith(envelope.FailDeadline)
	case errors.Is(err, agentwire.ErrTooLarge), errors.Is(err, agentwire.ErrUnknownKind),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return failWith(envelope.FailFrame)
	}
	return failWith(envelope.FailIO)
}

// watch ends the call when the core closes or sends anything, as no input is due
func (s *session) watch() {
	_, err := envelope.Read(s.core)
	if timedOut(err) {
		s.stop(failWith(envelope.FailDeadline))
		return
	}
	s.stop(outcome{silent: true})
}

// pump forwards a write's bytes from the core and commits an open_write on a matching sum
func (s *session) pump() {
	sum := sha256.New()
	var sent int64
	for {
		e, err := envelope.Read(s.core)
		if err != nil {
			if timedOut(err) {
				s.stop(failWith(envelope.FailDeadline))
			} else {
				s.stop(outcome{silent: true})
			}
			return
		}
		switch e.Kind {
		case envelope.KindData:
			if int64(len(e.Body)) > s.req.Size-sent {
				s.stop(refused)
				return
			}
			sent += int64(len(e.Body))
			sum.Write(e.Body)
			// Counted before the write, so the agent's end can never outrun the count
			s.setSent(sent)
			if agentwire.WriteFrame(s.vsock, agentwire.Frame{Kind: agentwire.KindData,
				Payload: e.Body}) != nil {
				return
			}
		case envelope.KindCommit:
			if sent != s.req.Size || s.req.Call == agentwire.CallWrite && len(e.Body) != 0 ||
				len(e.Body) != 0 && !bytes.Equal(sum.Sum(nil), e.Body) {
				s.stop(refused)
				return
			}
			if s.req.Call == agentwire.CallOpenWrite {
				s.setCommitted()
				if agentwire.WriteFrame(s.vsock, agentwire.Frame{Kind: agentwire.KindEnd,
					Payload: []byte("{}")}) != nil {
					return
				}
			}
			s.watch()
			return
		default:
			s.stop(refused)
			return
		}
	}
}

func (s *session) setSent(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = n
}

func (s *session) setCommitted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = true
}

// progress is how many bytes went to the agent and whether the commit followed them
func (s *session) progress() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent, s.committed
}

// relay reads the agent's answer in its call's order, sending the core envelopes as it goes
func (s *session) relay(rd *agentwire.Reader) outcome {
	switch s.req.Call {
	case agentwire.CallExec:
		return s.stream(rd, agentwire.KindOut, envelope.KindOut, -1)
	case agentwire.CallRead:
		return s.stream(rd, agentwire.KindData, envelope.KindData, s.req.Length)
	case agentwire.CallOpenRead:
		return s.openRead(rd)
	case agentwire.CallWrite, agentwire.CallOpenWrite:
		return s.written(rd)
	}
	return s.stream(rd, 0, 0, 0)
}

// stream relays frames of kind as out envelopes until the end, at most limit bytes unless negative
func (s *session) stream(rd *agentwire.Reader, kind agentwire.Kind, out byte,
	limit int64) outcome {
	var got int64
	for {
		f, err := rd.Next()
		if err != nil {
			return readFail(err)
		}
		if f.Kind == agentwire.KindEnd {
			return s.lastEnd(f)
		}
		// A zero kind takes no byte frames at all
		if kind == 0 || f.Kind != kind {
			return failWith(envelope.FailFrame)
		}
		got += int64(len(f.Payload))
		if limit >= 0 && got > limit {
			return failWith(envelope.FailFrame)
		}
		if o, ok := s.send(envelope.Envelope{Kind: out, Body: f.Payload}); !ok {
			return o
		}
	}
}

// openRead takes the agent's two ends, the entry at open and the end after exactly its bytes
func (s *session) openRead(rd *agentwire.Reader) outcome {
	f, err := rd.Next()
	if err != nil {
		return readFail(err)
	}
	if f.Kind != agentwire.KindEnd {
		return failWith(envelope.FailFrame)
	}
	e, ok := decodeEnd(f)
	switch {
	case !ok:
		return failWith(envelope.FailJSON)
	case e.Code != "":
		return codeEnd(e)
	case e.Entry == nil || !only(e, hasEntry) || e.Entry.Size < s.req.Offset:
		return failWith(envelope.FailJSON)
	}
	if o, ok := s.sendEntry(*e.Entry); !ok {
		return o
	}
	want, got := e.Entry.Size-s.req.Offset, int64(0)
	for {
		f, err := rd.Next()
		if err != nil {
			return readFail(err)
		}
		switch f.Kind {
		case agentwire.KindData:
			got += int64(len(f.Payload))
			if got > want {
				return failWith(envelope.FailFrame)
			}
			if o, ok := s.send(envelope.Envelope{Kind: envelope.KindData,
				Body: f.Payload}); !ok {
				return o
			}
		case agentwire.KindEnd:
			e, ok := decodeEnd(f)
			switch {
			case !ok:
				return failWith(envelope.FailJSON)
			case e.Code != "":
				return codeEnd(e)
			case !e.EOF || !only(e, hasEOF):
				return failWith(envelope.FailJSON)
			case got != want:
				return failWith(envelope.FailFrame)
			}
			return outcome{end: envelope.End{EOF: true}}
		default:
			return failWith(envelope.FailFrame)
		}
	}
}

// written takes the end of a write, which may come early as a refusal while bytes still flow
func (s *session) written(rd *agentwire.Reader) outcome {
	f, err := rd.Next()
	if err != nil {
		return readFail(err)
	}
	if f.Kind != agentwire.KindEnd {
		return failWith(envelope.FailFrame)
	}
	e, ok := decodeEnd(f)
	if !ok {
		return failWith(envelope.FailJSON)
	}
	if e.Code != "" {
		return codeEnd(e)
	}
	sent, committed := s.progress()
	if s.req.Call == agentwire.CallWrite {
		switch {
		case !only(e, 0):
			return failWith(envelope.FailJSON)
		case sent != s.req.Size:
			return failWith(envelope.FailFrame)
		}
		return outcome{}
	}
	switch {
	case !committed:
		return failWith(envelope.FailFrame)
	case e.Entry == nil || !only(e, hasEntry):
		return failWith(envelope.FailJSON)
	}
	if o, ok := s.sendEntry(*e.Entry); !ok {
		return o
	}
	return outcome{}
}

// lastEnd checks the end of a call with one end against its call's shape and turns it fixed
func (s *session) lastEnd(f agentwire.Frame) outcome {
	e, ok := decodeEnd(f)
	if !ok {
		return failWith(envelope.FailJSON)
	}
	if e.Code != "" {
		return codeEnd(e)
	}
	var fixed envelope.End
	switch s.req.Call {
	case agentwire.CallExec:
		if e.Exit == nil || *e.Exit < 0 || *e.Exit > maxExit || !only(e, hasExit) {
			return failWith(envelope.FailJSON)
		}
		fixed = envelope.End{HasExit: true, Exit: int32(*e.Exit)}
	case agentwire.CallRead:
		if !only(e, hasEOF) {
			return failWith(envelope.FailJSON)
		}
		fixed.EOF = e.EOF
	case agentwire.CallStat:
		if e.Entry == nil || !only(e, hasEntry) {
			return failWith(envelope.FailJSON)
		}
		if o, ok := s.sendEntry(*e.Entry); !ok {
			return o
		}
	case agentwire.CallList:
		if !only(e, hasEntries|hasTruncated) || s.req.Limit > 0 && len(e.Entries) > s.req.Limit {
			return failWith(envelope.FailJSON)
		}
		for _, en := range e.Entries {
			if o, ok := s.sendEntry(en); !ok {
				return o
			}
		}
		fixed.Truncated = e.Truncated
	default:
		if !only(e, 0) {
			return failWith(envelope.FailJSON)
		}
	}
	return outcome{end: fixed}
}

// decodeEnd reads an end as strictly as the wire allows, under the 64 KiB JSON cap
func decodeEnd(f agentwire.Frame) (agentwire.End, bool) {
	var e agentwire.End
	return e, agentwire.DecodeJSON(f, agentwire.DefaultLimits(), &e) == nil
}

// The fields of an end besides its code
const (
	hasExit = 1 << iota
	hasEOF
	hasEntry
	hasEntries
	hasTruncated
	hasPath
)

// only says whether e sets no field outside allowed
func only(e agentwire.End, allowed int) bool {
	set := 0
	for _, f := range []struct {
		on  bool
		bit int
	}{{e.Exit != nil, hasExit}, {e.EOF, hasEOF}, {e.Entry != nil, hasEntry},
		{e.Entries != nil, hasEntries}, {e.Truncated, hasTruncated}, {e.Path != "", hasPath}} {
		if f.on {
			set |= f.bit
		}
	}
	return set&^allowed == 0
}

// codes maps the agent's codes to the fixed ones
var codes = map[string]byte{
	agentwire.CodeNotFound: envelope.CodeNotFound,
	agentwire.CodeNoSpace:  envelope.CodeNoSpace,
	agentwire.CodeInvalid:  envelope.CodeInvalid,
	agentwire.CodeInternal: envelope.CodeInternal,
}

// codeEnd turns a failed end fixed, which carries its code and nothing else
func codeEnd(e agentwire.End) outcome {
	c, known := codes[e.Code]
	if !known || !only(e, 0) {
		return failWith(envelope.FailJSON)
	}
	return outcome{end: envelope.End{Code: c}}
}

// send writes an envelope to the core, a core gone or stuck ending the call
func (s *session) send(e envelope.Envelope) (outcome, bool) {
	if err := envelope.Write(s.core, e); err != nil {
		if timedOut(err) {
			return failWith(envelope.FailDeadline), false
		}
		return outcome{silent: true}, false
	}
	return outcome{}, true
}

// sendEntry sends one entry in its fixed shape, one it cannot carry failing the call
func (s *session) sendEntry(en agentwire.Entry) (outcome, bool) {
	b, err := envelope.EncodeEntry(envelope.Entry{Path: en.Path, Size: en.Size, Mode: en.Mode,
		ModUnixNano: en.ModUnixNano, IsDir: en.IsDir, Regular: en.Regular})
	if err != nil {
		return failWith(envelope.FailJSON), false
	}
	return s.send(envelope.Envelope{Kind: envelope.KindEntry, Body: b})
}
