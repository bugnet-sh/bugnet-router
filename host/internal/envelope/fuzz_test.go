package envelope

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"testing"
)

// readErrors are the only errors Read over a byte slice may end with
var readErrors = []error{io.EOF, io.ErrUnexpectedEOF, ErrSize, ErrUnknownKind}

func FuzzEnvelope(f *testing.F) {
	var stream bytes.Buffer
	entry, err := EncodeEntry(Entry{Path: "/root/a", Size: 3, Regular: true, Mode: 0o644})
	if err != nil {
		f.Fatal(err)
	}
	for _, e := range []Envelope{
		{Kind: KindOut, Body: []byte("hi\n")},
		{Kind: KindData, Body: []byte{0, 1, 2}},
		{Kind: KindEntry, Body: entry},
		{Kind: KindEnd, Body: EncodeEnd(End{HasExit: true, Exit: 2})},
		{Kind: KindFail, Body: []byte{FailDeadline}},
		{Kind: KindCommit, Body: make([]byte, 32)},
		{Kind: KindCall, Body: append(make([]byte, callFixed), `{"call":"ping"}`...)},
	} {
		if err := Write(&stream, e); err != nil {
			f.Fatal(err)
		}
	}
	f.Add([]byte{})
	f.Add(stream.Bytes())
	f.Add(header(KindOut, MaxBody+1))
	f.Add(header(KindData, 1<<32-1))
	f.Add(header(KindEnd, 7))
	f.Add(append(header(KindOut, 100), make([]byte, 40)...))
	f.Add(append(header('z', 1), 'z'))
	f.Fuzz(func(t *testing.T, data []byte) {
		var envs []Envelope
		r := bytes.NewReader(data)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for {
			e, err := Read(r)
			if err != nil {
				if !oneOf(err, readErrors) {
					t.Fatalf("ended with %v, not a named error", err)
				}
				break
			}
			envs = append(envs, e)
		}
		runtime.ReadMemStats(&after)
		if grew, most := after.TotalAlloc-before.TotalAlloc,
			uint64(MaxBody+len(data)+64<<10); grew > most {
			t.Fatalf("allocated %d bytes for %d input bytes, over %d", grew, len(data), most)
		}
		var again bytes.Buffer
		for _, e := range envs {
			lo, hi, _ := bounds(e.Kind)
			if len(e.Body) < lo || len(e.Body) > hi || cap(e.Body) > hi {
				t.Fatalf("%q of %d bytes, capacity %d, passed its cap %d", e.Kind, len(e.Body),
					cap(e.Body), hi)
			}
			if err := Write(&again, e); err != nil {
				t.Fatalf("an envelope Read returned does not write back: %v", err)
			}
		}
		if !bytes.Equal(again.Bytes(), data[:again.Len()]) {
			t.Fatal("the envelopes written back differ from the input they came from")
		}
	})
}

func FuzzDecodeEnd(f *testing.F) {
	f.Add(EncodeEnd(End{}))
	f.Add(EncodeEnd(End{Code: CodeInternal, HasExit: true, Exit: -1, EOF: true, Truncated: true}))
	f.Add([]byte{})
	f.Add(make([]byte, EndSize+1))
	f.Fuzz(func(t *testing.T, b []byte) {
		e, err := DecodeEnd(b)
		if err != nil {
			return
		}
		if len(b) != EndSize {
			t.Fatalf("an end of %d bytes decoded", len(b))
		}
		if e.Code > CodeInternal {
			t.Fatalf("code %d decoded", e.Code)
		}
		if !bytes.Equal(EncodeEnd(e), b) {
			t.Fatalf("%x decoded to %+v, which encodes to other bytes", b, e)
		}
	})
}

func FuzzDecodeEntry(f *testing.F) {
	for _, e := range []Entry{{}, {Path: "/root/a b", Size: 9, Regular: true, Mode: 0o600},
		{Path: "/d", IsDir: true, Mode: 1<<31 | 0o755, ModUnixNano: 1}} {
		b, err := EncodeEntry(e)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Add(make([]byte, entryFixed))
	f.Fuzz(func(t *testing.T, b []byte) {
		var e Entry
		var err error
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		e, err = DecodeEntry(b)
		runtime.ReadMemStats(&after)
		if grew := after.TotalAlloc - before.TotalAlloc; grew > MaxPath+64<<10 {
			t.Fatalf("allocated %d bytes for an entry of %d bytes", grew, len(b))
		}
		if err != nil {
			return
		}
		if len(e.Path) > MaxPath || len(b) != entryFixed+len(e.Path) {
			t.Fatalf("an entry of %d bytes decoded with a path of %d", len(b), len(e.Path))
		}
		again, err := EncodeEntry(e)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("%x decoded to %+v, which encodes to %x: %v", b, e, again, err)
		}
	})
}

func oneOf(err error, named []error) bool {
	for _, n := range named {
		if errors.Is(err, n) {
			return true
		}
	}
	return false
}
