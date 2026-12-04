package envelope

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"runtime"
	"strings"
	"testing"
)

// header is an envelope header announcing n body bytes
func header(kind byte, n uint32) []byte {
	b := []byte{kind, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[1:], n)
	return b
}

// tripwire serves its bytes and fails the test if more are asked for
type tripwire struct {
	t    *testing.T
	b    []byte
	read int
}

func (r *tripwire) Read(p []byte) (int, error) {
	if r.read >= len(r.b) {
		r.t.Errorf("read past the %d header bytes", len(r.b))
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, r.b[r.read:])
	r.read += n
	return n, nil
}

// allocated reports the bytes f allocates
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestEnvelopeCap(t *testing.T) {
	over := []struct {
		kind byte
		n    uint32
	}{
		{KindOut, MaxBody + 1},
		{KindData, MaxBody + 1},
		{KindOut, math.MaxUint32},
		{KindEntry, MaxEntry + 1},
		{KindCall, callFixed + MaxRequest + 1},
		{KindEnd, EndSize + 1},
		{KindEnd, math.MaxUint32},
		{KindFail, 2},
		{KindCommit, 33},
	}
	for _, tc := range over {
		var err error
		r := &tripwire{t: t, b: header(tc.kind, tc.n)}
		if grew := allocated(func() { _, err = Read(r) }); grew > 4096 {
			t.Errorf("%q of %d bytes allocated %d bytes before it failed", tc.kind, tc.n, grew)
		}
		if !errors.Is(err, ErrSize) {
			t.Errorf("%q of %d bytes read as %v, not ErrSize", tc.kind, tc.n, err)
		}
		if r.read != headerSize {
			t.Errorf("%q of %d bytes read %d bytes", tc.kind, tc.n, r.read)
		}
		body := make([]byte, min(tc.n, MaxBody+64))
		if err := Write(io.Discard, Envelope{Kind: tc.kind, Body: body}); !errors.Is(err,
			ErrSize) {
			t.Errorf("Write took %q of %d bytes: %v", tc.kind, len(body), err)
		}
	}
	for n := range uint32(64) {
		_, err := Read(bytes.NewReader(append(header(KindEnd, n), make([]byte, n)...)))
		switch {
		case n == EndSize && err != nil:
			t.Errorf("an end of %d bytes failed: %v", n, err)
		case n != EndSize && !errors.Is(err, ErrSize):
			t.Errorf("an end of %d bytes read as %v, not ErrSize", n, err)
		}
	}
	for _, n := range []uint32{0, 2, entryFixed - 1} {
		if _, err := Read(bytes.NewReader(append(header(KindEntry, n),
			make([]byte, n)...))); !errors.Is(err, ErrSize) {
			t.Errorf("an entry of %d bytes read as %v", n, err)
		}
	}
	for _, n := range []uint32{0, 2} {
		if _, err := Read(bytes.NewReader(append(header(KindFail, n),
			make([]byte, n)...))); !errors.Is(err, ErrSize) {
			t.Errorf("a failure of %d bytes read as %v", n, err)
		}
	}
	for _, n := range []uint32{1, 31} {
		if _, err := Read(bytes.NewReader(append(header(KindCommit, n),
			make([]byte, n)...))); !errors.Is(err, ErrSize) {
			t.Errorf("a commit of %d bytes read as %v", n, err)
		}
	}
	if _, err := Read(bytes.NewReader(append(header('z', 1), 'z'))); !errors.Is(err,
		ErrUnknownKind) {
		t.Errorf("kind z read as %v", err)
	}
	if err := Write(io.Discard, Envelope{Kind: 'z'}); !errors.Is(err, ErrUnknownKind) {
		t.Errorf("Write took kind z: %v", err)
	}
}

func TestReadAtTheCaps(t *testing.T) {
	for _, e := range []Envelope{
		{Kind: KindOut, Body: bytes.Repeat([]byte{0xff}, MaxBody)},
		{Kind: KindData, Body: []byte{}},
		{Kind: KindFail, Body: []byte{FailFlood}},
		{Kind: KindCommit, Body: make([]byte, 32)},
		{Kind: KindCommit, Body: []byte{}},
		{Kind: KindCall, Body: make([]byte, callFixed+MaxRequest)},
	} {
		var buf bytes.Buffer
		if err := Write(&buf, e); err != nil {
			t.Fatalf("write %q of %d bytes: %v", e.Kind, len(e.Body), err)
		}
		if buf.Len() != headerSize+len(e.Body) {
			t.Fatalf("%q of %d bytes took %d bytes", e.Kind, len(e.Body), buf.Len())
		}
		got, err := Read(&buf)
		if err != nil || got.Kind != e.Kind || !bytes.Equal(got.Body, e.Body) {
			t.Fatalf("%q of %d bytes read back as %q of %d: %v", e.Kind, len(e.Body), got.Kind,
				len(got.Body), err)
		}
	}
}

func TestReadCutAndEOF(t *testing.T) {
	if _, err := Read(bytes.NewReader(nil)); err != io.EOF {
		t.Errorf("an empty stream read as %v, not io.EOF", err)
	}
	if _, err := Read(bytes.NewReader([]byte{KindOut, 0, 0})); err != io.ErrUnexpectedEOF {
		t.Errorf("a cut header read as %v", err)
	}
	cut := append(header(KindOut, 100), make([]byte, 40)...)
	if _, err := Read(bytes.NewReader(cut)); err != io.ErrUnexpectedEOF {
		t.Errorf("a cut body read as %v", err)
	}
}

func TestEndAndEntryRoundTrip(t *testing.T) {
	codes := []byte{CodeOK, CodeNotFound, CodeNoSpace, CodeInvalid, CodeInternal}
	exits := []int32{0, 1, 127, 128 + 9, 255, -1, math.MinInt32, math.MaxInt32}
	n := 0
	for _, code := range codes {
		for _, hasExit := range []bool{false, true} {
			for _, exit := range exits {
				if !hasExit && exit != 0 {
					continue
				}
				for _, eof := range []bool{false, true} {
					for _, truncated := range []bool{false, true} {
						e := End{Code: code, HasExit: hasExit, Exit: exit, EOF: eof,
							Truncated: truncated}
						b := EncodeEnd(e)
						if len(b) != EndSize {
							t.Fatalf("%+v encoded to %d bytes", e, len(b))
						}
						got, err := DecodeEnd(b)
						if err != nil || got != e {
							t.Fatalf("%+v read back as %+v: %v", e, got, err)
						}
						n++
					}
				}
			}
		}
	}
	if n != len(codes)*(1+len(exits))*4 {
		t.Fatalf("checked %d ends", n)
	}

	for _, e := range []Entry{
		{},
		{Path: "/", IsDir: true, Mode: 1<<31 | 0o755},
		{Path: "/root/a.txt", Size: 12, Mode: 0o644, ModUnixNano: 1733300000123456789,
			Regular: true},
		{Path: "/l", Mode: 1<<27 | 0o777, ModUnixNano: -1},
		{Path: "/big", Size: math.MaxInt64, Mode: math.MaxUint32, ModUnixNano: math.MinInt64,
			Regular: true},
		{Path: "/" + strings.Repeat("é", (MaxPath-1)/2) + "x"},
	} {
		b, err := EncodeEntry(e)
		if err != nil {
			t.Fatalf("encode %q: %v", e.Path, err)
		}
		if len(b) != entryFixed+len(e.Path) {
			t.Fatalf("%q encoded to %d bytes", e.Path, len(b))
		}
		got, err := DecodeEntry(b)
		if err != nil || got != e {
			t.Fatalf("%+v read back as %+v: %v", e, got, err)
		}
	}
	if long := "/" + strings.Repeat("a", MaxPath-1); len(long) != MaxPath {
		t.Fatal("the long path is not MaxPath bytes")
	} else if b, err := EncodeEntry(Entry{Path: long}); err != nil {
		t.Fatalf("a path of %d bytes: %v", MaxPath, err)
	} else if got, err := DecodeEntry(b); err != nil || got.Path != long {
		t.Fatalf("a path of %d bytes read back as %d bytes: %v", MaxPath, len(got.Path), err)
	}
}

func TestEndAndEntryRefusals(t *testing.T) {
	good := EncodeEnd(End{Code: CodeOK, HasExit: true, Exit: 3})
	for name, mutate := range map[string]func(b []byte) []byte{
		"short":          func(b []byte) []byte { return b[:EndSize-1] },
		"long":           func(b []byte) []byte { return append(b, 0) },
		"unknown code":   func(b []byte) []byte { b[0] = CodeInternal + 1; return b },
		"code 255":       func(b []byte) []byte { b[0] = 255; return b },
		"has-exit 2":     func(b []byte) []byte { b[1] = 2; return b },
		"exit, no flag":  func(b []byte) []byte { b[1] = 0; return b },
		"eof 2":          func(b []byte) []byte { b[6] = 2; return b },
		"truncated 0x80": func(b []byte) []byte { b[7] = 0x80; return b },
	} {
		if _, err := DecodeEnd(mutate(bytes.Clone(good))); err == nil {
			t.Errorf("an end with %s decoded", name)
		}
	}

	for name, e := range map[string]Entry{
		"a path of 4,097 bytes": {Path: "/" + strings.Repeat("a", MaxPath)},
		"a NUL":                 {Path: "/a\x00b"},
		"invalid UTF-8":         {Path: "/a\xffb"},
		"a negative size":       {Path: "/a", Size: -1},
		"a dir and a file":      {Path: "/a", IsDir: true, Regular: true},
	} {
		if _, err := EncodeEntry(e); err == nil {
			t.Errorf("an entry with %s encoded", name)
		}
	}
	good, err := EncodeEntry(Entry{Path: "/abc", Size: 1, Regular: true})
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(b []byte) []byte{
		"short":            func(b []byte) []byte { return b[:len(b)-1] },
		"long":             func(b []byte) []byte { return append(b, 'x') },
		"no fixed part":    func(b []byte) []byte { return b[:entryFixed-1] },
		"unknown flag":     func(b []byte) []byte { b[20] |= 4; return b },
		"both flags":       func(b []byte) []byte { b[20] = 3; return b },
		"a negative size":  func(b []byte) []byte { b[0] = 0x80; return b },
		"a NUL":            func(b []byte) []byte { b[len(b)-1] = 0; return b },
		"invalid UTF-8":    func(b []byte) []byte { b[len(b)-1] = 0xff; return b },
		"length past body": func(b []byte) []byte { b[22] = 5; return b },
		"path of 4,097": func([]byte) []byte {
			b := make([]byte, entryFixed+MaxPath+1)
			binary.BigEndian.PutUint16(b[21:], MaxPath+1)
			for i := entryFixed; i < len(b); i++ {
				b[i] = 'a'
			}
			return b
		},
	} {
		if _, err := DecodeEntry(mutate(bytes.Clone(good))); err == nil {
			t.Errorf("an entry with %s decoded", name)
		}
	}
}
