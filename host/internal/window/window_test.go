package window

import (
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// tuesday4 is the production window of spec 8.5, Tuesday at 4 hours UTC
var tuesday4 = Window{Day: time.Tuesday, At: 4 * time.Hour}

// at is a UTC time in December 2026, where the 7th is a Monday
func at(date, hour, minute, second int) time.Time {
	return time.Date(2026, 12, date, hour, minute, second, 0, time.UTC)
}

func TestNextWindow(t *testing.T) {
	cases := []struct {
		name string
		now  time.Time
		w    Window
		want time.Time
	}{
		{"monday 16:00 gives tuesday 04:00", at(7, 16, 0, 0), tuesday4, at(8, 4, 0, 0)},
		{"tuesday 04:00:01 gives the tuesday after", at(8, 4, 0, 1), tuesday4, at(15, 4, 0, 0)},
		{"tuesday 03:59:59 gives the same morning", at(8, 3, 59, 59), tuesday4, at(8, 4, 0, 0)},
		{"the window itself gives the tuesday after", at(8, 4, 0, 0), tuesday4, at(15, 4, 0, 0)},
		{"sunday gives tuesday", at(6, 12, 0, 0), tuesday4, at(8, 4, 0, 0)},
		{"wednesday gives the tuesday after", at(9, 0, 0, 0), tuesday4, at(15, 4, 0, 0)},
		{"across a year", at(31, 23, 0, 0), tuesday4,
			time.Date(2027, 1, 5, 4, 0, 0, 0, time.UTC)},
		{"another day and time", at(7, 16, 0, 0),
			Window{Day: time.Saturday, At: 23*time.Hour + 30*time.Minute}, at(12, 23, 30, 0)},
		{"a window at midnight", at(7, 0, 0, 0), Window{Day: time.Monday}, at(14, 0, 0, 0)},
		{"a local time counts in UTC",
			time.Date(2026, 12, 8, 12, 0, 0, 0, time.FixedZone("plus9", 9*3600)), tuesday4,
			at(8, 4, 0, 0)},
		{"a local evening that is already tuesday in UTC",
			time.Date(2026, 12, 7, 23, 30, 0, 0, time.FixedZone("minus5", -5*3600)), tuesday4,
			at(15, 4, 0, 0)},
		{"a wednesday at plus 14 that is still tuesday in UTC before the window",
			time.Date(2026, 12, 9, 1, 0, 0, 0, time.FixedZone("plus14", 14*3600)),
			Window{Day: time.Tuesday, At: 20 * time.Hour}, at(8, 20, 0, 0)},
	}
	for _, c := range cases {
		got := Next(c.now, c.w)
		if !got.Equal(c.want) {
			t.Errorf("%s: Next(%s) = %s, want %s", c.name, c.now, got, c.want)
		}
		if got.Location() != time.UTC {
			t.Errorf("%s: Next gives location %s, want UTC", c.name, got.Location())
		}
		if !got.After(c.now) {
			t.Errorf("%s: Next(%s) = %s is not after now", c.name, c.now, got)
		}
	}
}

// maxIntDays is how many days after monday 7 December the next math.MaxInt weekday at 04:00 is
var maxIntDays = (int(math.MaxInt%7)-int(time.Monday)+6)%7 + 1

func TestNextWindowOutOfRange(t *testing.T) {
	// Day counts modulo a week and At modulo a day, so Next always gives a time within a week
	cases := []struct {
		w    Window
		want time.Time
	}{
		{Window{Day: time.Tuesday + 7, At: 4 * time.Hour}, at(8, 4, 0, 0)},
		{Window{Day: time.Tuesday - 7, At: 4 * time.Hour}, at(8, 4, 0, 0)},
		{Window{Day: time.Tuesday, At: 28 * time.Hour}, at(8, 4, 0, 0)},
		{Window{Day: time.Tuesday, At: -20 * time.Hour}, at(8, 4, 0, 0)},
		// only the modulo keeps math.MaxInt's weekday sum from overflowing, on 32 and 64 bits
		{Window{Day: math.MaxInt, At: 4 * time.Hour}, at(7+maxIntDays, 4, 0, 0)},
	}
	now := at(7, 16, 0, 0)
	for _, c := range cases {
		if got := Next(now, c.w); !got.Equal(c.want) {
			t.Errorf("Next(%s, %+v) = %s, want %s", now, c.w, got, c.want)
		}
	}
}

func TestDrainByIsTheWindow(t *testing.T) {
	if got, want := DrainBy(at(7, 16, 0, 0), tuesday4, true), at(8, 4, 0, 0); !got.Equal(want) {
		t.Errorf("pending at monday 16:00, DrainBy = %s, want %s", got, want)
	}
	if got, want := DrainBy(at(8, 5, 0, 0), tuesday4, true), at(15, 4, 0, 0); !got.Equal(want) {
		t.Errorf("pending on tuesday at 05:00, DrainBy = %s, want %s", got, want)
	}
	now := at(10, 9, 30, 0)
	if got, want := DrainBy(now, tuesday4, true), Next(now, tuesday4); !got.Equal(want) {
		t.Errorf("pending, DrainBy = %s, want the next window %s", got, want)
	}
}

func TestNotPendingSkips(t *testing.T) {
	if Pending(false, "", nil) {
		t.Error("no reboot-required and no shipped security release reads pending")
	}
	if Pending(false, "", []string{"1.18.0", "garbage"}) {
		t.Error("live VMs with no shipped security release read pending")
	}
	for _, now := range []time.Time{at(7, 16, 0, 0), at(8, 4, 0, 0), at(8, 5, 0, 0)} {
		if got := DrainBy(now, tuesday4, Pending(false, "", []string{"1.18.0"})); !got.IsZero() {
			t.Errorf("nothing pending at %s, DrainBy = %s, want the zero time", now, got)
		}
	}
}

func TestPendingOnSecurityRelease(t *testing.T) {
	cases := []struct {
		name     string
		reboot   bool
		security string
		live     []string
		want     bool
	}{
		{"a live VM on 1.18.0 under a shipped 1.18.1", false, "1.18.1", []string{"1.18.0"}, true},
		{"one of several live VMs on 1.18.0", false, "1.18.1",
			[]string{"1.18.1", "1.18.0", "1.18.1"}, true},
		{"every live VM on 1.18.1", false, "1.18.1", []string{"1.18.1", "1.18.1"}, false},
		{"every live VM on 1.18.1 with v tags", false, "v1.18.1", []string{"v1.18.1", "1.18.1"},
			false},
		{"a live VM newer than the release", false, "1.18.1", []string{"1.19.0"}, false},
		{"no live VM", false, "1.18.1", nil, false},
		{"1.18.1 never marked by fc-security", false, "", []string{"1.18.0"}, false},
		{"a reboot required and nothing else", true, "", nil, true},
		{"a reboot required with every VM current", true, "1.18.1", []string{"1.18.1"}, true},
		{"a live version that does not parse", false, "1.18.1", []string{""}, true},
		{"a shipped release that does not parse", false, "1.18", []string{"1.18.1"}, true},
		// versions are trimmed and lose a leading Firecracker v or v before the compare (R39)
		{"padded versions that are all 1.18.1", false, " v1.18.1\n",
			[]string{"Firecracker v1.18.1", "1.18.1\n", " v1.18.1 "}, false},
		{"a padded live VM on 1.18.0", false, "1.18.1\n", []string{" v1.18.0 "}, true},
		{"a mark of only spaces", false, " \n", []string{"1.18.0"}, false},
	}
	for _, c := range cases {
		if got := Pending(c.reboot, c.security, c.live); got != c.want {
			t.Errorf("%s: Pending(%v, %q, %q) = %v, want %v", c.name, c.reboot, c.security,
				c.live, got, c.want)
		}
	}
}

func TestCompareVersions(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"1.18.0", "1.18.1", -1},
		{"1.18.1", "1.18.0", 1},
		{"1.18.1", "1.18.1", 0},
		{"v1.18.1", "1.18.1", 0},
		{"v1.18.0", "v1.18.1", -1},
		{"1.9.0", "1.18.0", -1},
		{"1.18.10", "1.18.9", 1},
		{"2.0.0", "1.99.99", 1},
		{"0.0.0", "0.0.1", -1},
		{"01.18.0", "1.18.0", 0},
		// a version that does not parse sorts before every one that does
		{"", "0.0.0", -1},
		{"1.18", "0.0.0", -1},
		{"1.18.0.1", "0.0.0", -1},
		{"1.18.0-rc1", "0.0.0", -1},
		{"V1.18.0", "0.0.0", -1},
		{"vv1.18.0", "0.0.0", -1},
		{"1.x.0", "0.0.0", -1},
		{" 1.18.0", "0.0.0", -1},
		{"1.18.0\n", "0.0.0", -1},
		{"+1.18.0", "0.0.0", -1},
		{"1.-1.0", "0.0.0", -1},
		{"1..0", "0.0.0", -1},
		{"1.18.99999999999999999999", "0.0.0", -1},
		{"1.18.0", "garbage", 1},
		// two that do not parse compare as text, so the order stays total
		{"abc", "abd", -1},
		{"abc", "abc", 0},
	}
	for _, c := range cases {
		if got := CompareVersions(c.a, c.b); got != c.want {
			t.Errorf("CompareVersions(%q, %q) = %d, want %d", c.a, c.b, got, c.want)
		}
		if got := CompareVersions(c.b, c.a); got != -c.want {
			t.Errorf("CompareVersions(%q, %q) = %d, want %d", c.b, c.a, got, -c.want)
		}
	}
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "fc-release.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadRelease(t *testing.T) {
	p := writeFile(t, `{"latest": "v1.18.1", "seen_at": "2026-12-07T16:00:00Z"}`+"\n")
	r, err := ReadRelease(p)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Release{Latest: "v1.18.1", SeenAt: at(7, 16, 0, 0)}); r.Latest != want.Latest ||
		!r.SeenAt.Equal(want.SeenAt) {
		t.Errorf("ReadRelease = %+v, want %+v", r, want)
	}

	_, err = ReadRelease(filepath.Join(t.TempDir(), "fc-release.json"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing file gives %v, want an error that is fs.ErrNotExist", err)
	}

	bad := []struct{ name, body string }{
		{"bad JSON", `{"latest": "v1.18.1", "seen_at": `},
		{"not an object", `["v1.18.1"]`},
		{"an empty file", ``},
		{"a latest that is no version", `{"latest": "main", "seen_at": "2026-12-07T16:00:00Z"}`},
		{"no latest", `{"seen_at": "2026-12-07T16:00:00Z"}`},
		{"no seen_at", `{"latest": "v1.18.1"}`},
		{"an unknown field", `{"latest": "v1.18.1", "seen_at": "2026-12-07T16:00:00Z", "x": 1}`},
		{"a second value", `{"latest": "v1.18.1", "seen_at": "2026-12-07T16:00:00Z"} {}`},
		{"too large", `{"latest": "v1.18.1", "seen_at": "2026-12-07T16:00:00Z"}` +
			strings.Repeat(" ", maxReleaseBytes)},
	}
	for _, c := range bad {
		if r, err := ReadRelease(writeFile(t, c.body)); err == nil {
			t.Errorf("%s: ReadRelease = %+v, want an error", c.name, r)
		} else if errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: ReadRelease error %v reads as a missing file", c.name, err)
		}
	}
}

func TestReadReleaseRefusesOtherFiles(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	refusesAtOnce(t, "a FIFO with no writer", fifo)
	// the test holds both ends, so the FIFO has a writer that never writes
	held, err := os.OpenFile(fifo, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	refusesAtOnce(t, "a FIFO with a silent writer", fifo)
	refusesAtOnce(t, "a directory", dir)
}

// refusesAtOnce fails the test unless ReadRelease on path returns an error within 5 s
func refusesAtOnce(t *testing.T, name, path string) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := ReadRelease(path)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Errorf("%s reads as a release", name)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("ReadRelease on %s still blocks after 5 s", name)
	}
}
