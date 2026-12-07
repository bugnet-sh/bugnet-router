// Package envelope is the wire between the vsock helper and the core, in fixed and capped shapes
// The core reads only envelopes, so it never runs the agent frame reader or decodes guest JSON
package envelope

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"unicode/utf8"
)

// Caps on what one envelope carries
const (
	// MaxBody caps the stdout or file bytes of one envelope, one agent frame's worth
	MaxBody = 1 << 20
	// MaxPath caps an entry's path in bytes
	MaxPath = 4096
	// MaxRequest caps the JSON of a call, the agent wire's JSON cap
	MaxRequest = 64 << 10
	// EndSize is an end's fixed length
	EndSize = 8
	// MaxEntry is the longest entry, its fixed fields and a path of MaxPath bytes
	MaxEntry = entryFixed + MaxPath
)

// headerSize is the kind byte and the 4-byte big-endian body length
const headerSize = 5

// entryFixed is an entry's size, mode, mtime, flags and path length
const entryFixed = 8 + 4 + 8 + 1 + 2

// callFixed is the deadline that leads a call's body
const callFixed = 8

// sumSize is the length of a commit-time SHA-256
const sumSize = 32

// Kinds the helper sends the core
const (
	// KindOut carries stdout bytes as the agent sent them
	KindOut byte = 'o'
	// KindData carries file bytes, from the helper or, in a write, from the core
	KindData byte = 'd'
	// KindEntry carries one file entry
	KindEntry byte = 'n'
	// KindEnd carries the end of a call
	KindEnd byte = 'e'
	// KindFail carries the reason the helper failed the call as internal
	KindFail byte = 'x'
)

// Kinds the core sends the helper
const (
	// KindCall carries the call's deadline and its request as JSON the core encoded
	KindCall byte = 'q'
	// KindCommit ends a write's bytes, with an open_write's commit-time SHA-256 or nothing
	KindCommit byte = 'c'
)

// Codes an end carries
const (
	CodeOK byte = iota
	CodeNotFound
	CodeNoSpace
	CodeInvalid
	CodeInternal
)

// Reasons a KindFail carries, each failing the call as internal
const (
	// FailFrame is a frame over 1 MiB, of an unknown kind, cut short or out of its call's order
	FailFrame byte = iota + 1
	// FailJSON is an end over 64 KiB, malformed, or holding fields its call never carries
	FailJSON
	// FailFlood is more than 2,000 frames inside one second
	FailFlood
	// FailDeadline is a call that reached its deadline
	FailDeadline
	// FailConnect is a CONNECT 52 that Firecracker did not answer with its OK line
	FailConnect
	// FailIO is a vsock connection that failed
	FailIO
	// FailSetup is a helper that could not set itself up, its descriptors, user or filter
	FailSetup
)

var (
	// ErrSize means a body length its kind does not allow
	ErrSize = errors.New("envelope: body size not allowed for its kind")
	// ErrUnknownKind means a kind byte the wire does not define
	ErrUnknownKind = errors.New("envelope: unknown kind")
)

// Envelope is one kind byte and its body
type Envelope struct {
	Kind byte
	Body []byte
}

// End is fixed binary, code byte, has-exit byte, exit int32, eof byte, truncated byte
type End struct {
	Code      byte
	HasExit   bool
	Exit      int32
	EOF       bool
	Truncated bool
}

// Entry is fixed binary, size, mode, mtime, flags and path length, then the path
type Entry struct {
	Path        string
	Size        int64
	Mode        uint32
	ModUnixNano int64
	IsDir       bool
	Regular     bool
}

// Entry flags
const (
	flagDir     = 1 << 0
	flagRegular = 1 << 1
)

// bounds is the least and most body bytes a kind takes, false for an unknown kind
func bounds(kind byte) (int, int, bool) {
	switch kind {
	case KindOut, KindData:
		return 0, MaxBody, true
	case KindEntry:
		return entryFixed, MaxEntry, true
	case KindEnd:
		return EndSize, EndSize, true
	case KindFail:
		return 1, 1, true
	case KindCall:
		return callFixed, callFixed + MaxRequest, true
	case KindCommit:
		return 0, sumSize, true
	}
	return 0, 0, false
}

// check refuses a body length its kind does not take
func check(kind byte, n uint64) error {
	lo, hi, ok := bounds(kind)
	if !ok {
		return fmt.Errorf("%w %#x", ErrUnknownKind, kind)
	}
	if n < uint64(lo) || n > uint64(hi) || kind == KindCommit && n != 0 && n != sumSize {
		return fmt.Errorf("%w, %q of %d bytes", ErrSize, kind, n)
	}
	return nil
}

// Write writes e to w as one header and its body, refusing a kind or length Read would refuse
func Write(w io.Writer, e Envelope) error {
	if err := check(e.Kind, uint64(len(e.Body))); err != nil {
		return err
	}
	hdr := make([]byte, headerSize, headerSize+min(len(e.Body), 64))
	hdr[0] = e.Kind
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(e.Body)))
	if len(e.Body) <= 64 {
		_, err := w.Write(append(hdr, e.Body...))
		return err
	}
	bufs := net.Buffers{hdr, e.Body}
	_, err := bufs.WriteTo(w)
	return err
}

// Read reads one envelope, checking its length against its kind before allocating the body
func Read(r io.Reader) (Envelope, error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Envelope{}, err
	}
	n := binary.BigEndian.Uint32(hdr[1:])
	if err := check(hdr[0], uint64(n)); err != nil {
		return Envelope{}, err
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return Envelope{}, err
	}
	return Envelope{Kind: hdr[0], Body: body}, nil
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// byteBool reads a flag byte, which must be 0 or 1
func byteBool(b byte, name string) (bool, error) {
	switch b {
	case 0:
		return false, nil
	case 1:
		return true, nil
	}
	return false, fmt.Errorf("envelope: %s byte %d", name, b)
}

// EncodeEnd writes e in its fixed shape, an exit only when HasExit
func EncodeEnd(e End) []byte {
	b := make([]byte, EndSize)
	b[0] = e.Code
	b[1] = boolByte(e.HasExit)
	if e.HasExit {
		binary.BigEndian.PutUint32(b[2:6], uint32(e.Exit))
	}
	b[6] = boolByte(e.EOF)
	b[7] = boolByte(e.Truncated)
	return b
}

// DecodeEnd reads an end of exactly EndSize bytes, refusing an unknown code or a bad flag
func DecodeEnd(b []byte) (End, error) {
	if len(b) != EndSize {
		return End{}, fmt.Errorf("envelope: an end of %d bytes", len(b))
	}
	if b[0] > CodeInternal {
		return End{}, fmt.Errorf("envelope: end code %d", b[0])
	}
	e := End{Code: b[0], Exit: int32(binary.BigEndian.Uint32(b[2:6]))}
	var err error
	if e.HasExit, err = byteBool(b[1], "has-exit"); err != nil {
		return End{}, err
	}
	if !e.HasExit && e.Exit != 0 {
		return End{}, errors.New("envelope: an exit without its flag")
	}
	if e.EOF, err = byteBool(b[6], "eof"); err != nil {
		return End{}, err
	}
	if e.Truncated, err = byteBool(b[7], "truncated"); err != nil {
		return End{}, err
	}
	return e, nil
}

// checkEntry refuses an entry the fixed shape cannot carry or the core must never see
func checkEntry(e Entry) error {
	switch {
	case len(e.Path) > MaxPath:
		return fmt.Errorf("envelope: a path of %d bytes", len(e.Path))
	case strings.IndexByte(e.Path, 0) >= 0:
		return errors.New("envelope: a path holding NUL")
	case !utf8.ValidString(e.Path):
		return errors.New("envelope: a path that is not UTF-8")
	case e.Size < 0:
		return fmt.Errorf("envelope: a size of %d", e.Size)
	case e.IsDir && e.Regular:
		return errors.New("envelope: an entry both a directory and a regular file")
	}
	return nil
}

// EncodeEntry writes e in its fixed shape, refusing what DecodeEntry would refuse
func EncodeEntry(e Entry) ([]byte, error) {
	if err := checkEntry(e); err != nil {
		return nil, err
	}
	b := make([]byte, entryFixed+len(e.Path))
	binary.BigEndian.PutUint64(b[0:8], uint64(e.Size))
	binary.BigEndian.PutUint32(b[8:12], e.Mode)
	binary.BigEndian.PutUint64(b[12:20], uint64(e.ModUnixNano))
	if e.IsDir {
		b[20] |= flagDir
	}
	if e.Regular {
		b[20] |= flagRegular
	}
	binary.BigEndian.PutUint16(b[21:23], uint16(len(e.Path)))
	copy(b[entryFixed:], e.Path)
	return b, nil
}

// DecodeEntry reads an entry whose length is exactly its fixed part and its path
func DecodeEntry(b []byte) (Entry, error) {
	if len(b) < entryFixed || len(b) > MaxEntry {
		return Entry{}, fmt.Errorf("envelope: an entry of %d bytes", len(b))
	}
	n := int(binary.BigEndian.Uint16(b[21:23]))
	if n > MaxPath || len(b) != entryFixed+n {
		return Entry{}, fmt.Errorf("envelope: an entry of %d bytes names a path of %d", len(b),
			n)
	}
	if b[20]&^(flagDir|flagRegular) != 0 {
		return Entry{}, fmt.Errorf("envelope: entry flags %#x", b[20])
	}
	e := Entry{
		Path:        string(b[entryFixed:]),
		Size:        int64(binary.BigEndian.Uint64(b[0:8])),
		Mode:        binary.BigEndian.Uint32(b[8:12]),
		ModUnixNano: int64(binary.BigEndian.Uint64(b[12:20])),
		IsDir:       b[20]&flagDir != 0,
		Regular:     b[20]&flagRegular != 0,
	}
	if err := checkEntry(e); err != nil {
		return Entry{}, err
	}
	return e, nil
}
