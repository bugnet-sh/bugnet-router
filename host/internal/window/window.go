// Package window is the weekly patch window, its arithmetic and the files it reads (spec 8.5)
// It reads no clock, the core feeds it each sweep, and fc-security and fcwatch write its files
package window

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Window is a weekly time in UTC, a weekday and the time since that day's midnight
type Window struct {
	Day time.Weekday
	At  time.Duration
}

const (
	day        = 24 * time.Hour
	daysInWeek = 7
)

// Next is the first window time in UTC after now, with Day modulo a week and At modulo a day
func Next(now time.Time, w Window) time.Time {
	now = now.UTC()
	wd := ((int(w.Day) % daysInWeek) + daysInWeek) % daysInWeek
	at := ((w.At % day) + day) % day
	y, m, d := now.Date()
	ahead := (wd - int(now.Weekday()) + daysInWeek) % daysInWeek
	t := time.Date(y, m, d+ahead, 0, 0, 0, 0, time.UTC).Add(at)
	if !t.After(now) {
		t = t.AddDate(0, 0, daysInWeek)
	}
	return t
}

// Pending is true while a reboot is required or a live VM runs a Firecracker before securityFC
func Pending(rebootRequired bool, securityFC string, liveFC []string) bool {
	if rebootRequired {
		return true
	}
	// each version is cleaned first, so padding never reads as an older Firecracker (R39)
	securityFC = CleanVersion(securityFC)
	// an empty securityFC means ship-host has shipped no security release
	if securityFC == "" {
		return false
	}
	// a version that does not parse counts as older, so an unreadable one keeps the window pending
	if !IsVersion(securityFC) {
		return true
	}
	for _, v := range liveFC {
		if CompareVersions(CleanVersion(v), securityFC) < 0 {
			return true
		}
	}
	return false
}

// DrainBy is the next window while a fix is pending and the zero time when nothing is
func DrainBy(now time.Time, w Window, pending bool) time.Time {
	if !pending {
		return time.Time{}
	}
	return Next(now, w)
}

// Release is /var/lib/bugnet-host/release/fc-release.json, written by fcwatch
type Release struct {
	Latest string    `json:"latest"`
	SeenAt time.Time `json:"seen_at"`
}

// maxReleaseBytes caps the release file, which holds one short object
const maxReleaseBytes = 64 << 10

// ReadRelease reads one whole release, and a missing file gives an error that is fs.ErrNotExist
func ReadRelease(path string) (Release, error) {
	b, err := readSmall(path, maxReleaseBytes)
	if err != nil {
		return Release{}, err
	}
	var r Release
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return Release{}, fmt.Errorf("parse %s: %w", path, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Release{}, fmt.Errorf("parse %s: data after the release", path)
	}
	if _, ok := parseVersion(r.Latest); !ok {
		return Release{}, fmt.Errorf("%s latest %q is not a version such as v1.18.1", path,
			r.Latest)
	}
	if r.SeenAt.IsZero() {
		return Release{}, fmt.Errorf("%s has no seen_at", path)
	}
	return r, nil
}

// readSmall reads a whole regular file of at most limit bytes, never through a link (R39)
func readSmall(path string, limit int64) ([]byte, error) {
	// the open never blocks and only a regular file is read, so a FIFO cannot stall the sweep
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if st, err := f.Stat(); err != nil {
		return nil, err
	} else if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%s is over %d bytes", path, limit)
	}
	return b, nil
}

// CleanVersion trims space and a leading Firecracker v or v, as fc-shipped and --version hold it
func CleanVersion(s string) string {
	s = strings.TrimSpace(s)
	if rest, ok := strings.CutPrefix(s, "Firecracker v"); ok {
		return rest
	}
	return strings.TrimPrefix(s, "v")
}

// IsVersion reports whether s is major.minor.patch as CompareVersions reads it
func IsVersion(s string) bool {
	_, ok := parseVersion(s)
	return ok
}

// CompareVersions orders versions such as v1.18.0 by major, minor and patch, a leading v allowed
func CompareVersions(a, b string) int {
	va, okA := parseVersion(a)
	vb, okB := parseVersion(b)
	// a version that does not parse sorts before every one that does
	switch {
	case okA && okB:
		return cmp.Or(cmp.Compare(va[0], vb[0]), cmp.Compare(va[1], vb[1]),
			cmp.Compare(va[2], vb[2]))
	case okA:
		return 1
	case okB:
		return -1
	}
	// two that do not parse compare as text, so the order stays total
	return strings.Compare(a, b)
}

// parseVersion reads major.minor.patch, each one or more ASCII digits, after an optional v
func parseVersion(s string) ([3]uint64, bool) {
	var v [3]uint64
	parts := strings.Split(strings.TrimPrefix(s, "v"), ".")
	if len(parts) != len(v) {
		return v, false
	}
	for i, p := range parts {
		if p == "" || strings.Trim(p, "0123456789") != "" {
			return v, false
		}
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return v, false
		}
		v[i] = n
	}
	return v, true
}
