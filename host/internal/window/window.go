// Package window is the arithmetic of the weekly patch window and the release file (spec 8.5)
// It reads no clock and keeps no state, the core feeds it each sweep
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

// Next is the first window time after now, in UTC, never now itself
// Day counts modulo a week and At modulo a day, so a window out of range still gives a time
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
// securityFC is the newest security release ship-host has shipped, empty when there is none
// A version that does not parse counts as older, so an unreadable one keeps the window pending
func Pending(rebootRequired bool, securityFC string, liveFC []string) bool {
	if rebootRequired {
		return true
	}
	if securityFC == "" {
		return false
	}
	if _, ok := parseVersion(securityFC); !ok {
		return true
	}
	for _, v := range liveFC {
		if CompareVersions(v, securityFC) < 0 {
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

// Release is /var/lib/bugnet-host/fc-release.json, written by fcwatch
type Release struct {
	Latest string    `json:"latest"`
	SeenAt time.Time `json:"seen_at"`
}

// maxReleaseBytes caps the release file, which holds one short object
const maxReleaseBytes = 64 << 10

// ReadRelease reads the release file, refusing one that is too large or not one whole release
// A missing file gives an error that is fs.ErrNotExist, so the caller can tell fcwatch never ran
// The open never blocks and only a regular file is read, so a FIFO cannot stall the core's sweep
func ReadRelease(path string) (Release, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return Release{}, err
	}
	defer f.Close()
	if st, err := f.Stat(); err != nil {
		return Release{}, err
	} else if !st.Mode().IsRegular() {
		return Release{}, fmt.Errorf("%s is not a regular file", path)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxReleaseBytes+1))
	if err != nil {
		return Release{}, fmt.Errorf("read %s: %w", path, err)
	}
	if len(b) > maxReleaseBytes {
		return Release{}, fmt.Errorf("%s is over %d bytes", path, maxReleaseBytes)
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

// CompareVersions orders versions such as v1.18.0 by major, minor and patch, a leading v allowed
// A version that does not parse sorts before every one that does, and two such compare as text
func CompareVersions(a, b string) int {
	va, okA := parseVersion(a)
	vb, okB := parseVersion(b)
	switch {
	case okA && okB:
		return cmp.Or(cmp.Compare(va[0], vb[0]), cmp.Compare(va[1], vb[1]),
			cmp.Compare(va[2], vb[2]))
	case okA:
		return 1
	case okB:
		return -1
	}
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
