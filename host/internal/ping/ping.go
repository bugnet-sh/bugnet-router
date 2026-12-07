// Package ping sends the self host's outside heartbeat, one per run of the ping timer (12.12 a)
// A missed ping or a fail ping pages a person, so the addresses are secrets never printed
// A service pages as its check goes down, so a new line first sends an ok ping, then the fail
// A key folds VM ids, times, lone and long numbers, and a key absent an hour is forgotten
package ping

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"
)

// The bounds of one ping, the lines a fail ping carries and what is read of an answer
const (
	maxBody   = 10 << 10
	maxAnswer = 64 << 10
)

// The bounds of the seen file, its keys and its size, each line a time, a tab and a key
const (
	maxKeys     = 1024
	maxKeyBytes = 512
	maxSeen     = maxKeys * (maxKeyBytes + 22)
)

// forgetAfter is how long a key may be absent before its line pages again as new
const forgetAfter = time.Hour

// tempAge is how old another run's temp file must be before a save removes it
const tempAge = time.Minute

// emptyKey is the key of an empty line, which a line of its own can never read as
const emptyKey = "\x00empty"

// longRun is the fewest digits a key folds wherever they stand, past every size, version or device
const longRun = 5

// The tokens a line's key folds, a VM's id and an RFC 3339 time, each one variable value
var (
	vmIDRE = regexp.MustCompile(`\bvm-[0-9a-f]{20}\b`)
	timeRE = regexp.MustCompile(`[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}` +
		`(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})`)
)

// Run sends one heartbeat, a GET to okURL while all reads ok, else the lines POSTed to failURL
func Run(ctx context.Context, status func() (ok bool, problems []string, err error),
	okURL, failURL string, c *http.Client) error {
	return Seen{}.Run(ctx, status, okURL, failURL, c)
}

// Seen is the file of the line keys the fail pings carried since the last ok ping, none if empty
type Seen struct {
	Path string
	// Now is when a key was last seen, time.Now unless a test sets it
	Now func() time.Time
}

// Run is the package's Run, with an ok ping just before a fail ping that carries a new line
func (s Seen) Run(ctx context.Context, status func() (ok bool, problems []string, err error),
	okURL, failURL string, c *http.Client) error {
	if err := check("ok", okURL); err != nil {
		return err
	}
	if err := check("fail", failURL); err != nil {
		return err
	}
	ok, problems, err := status()
	switch {
	case err != nil:
		problems = append([]string{fmt.Sprintf("no answer from the core: %v", err)}, problems...)
	case !ok && len(problems) == 0:
		problems = []string{"the core reads not ok"}
	case ok && len(problems) == 0:
		if err := send(ctx, c, http.MethodGet, "ok", okURL, ""); err != nil {
			return err
		}
		// the check is up, so the next line pages with no ok ping before it
		if prev, err := s.load(s.now()); err != nil || len(prev) > 0 {
			return s.save(nil)
		}
		return nil
	}
	if s.Path == "" {
		return send(ctx, c, http.MethodPost, "fail", failURL, body(problems))
	}
	now := s.now()
	loaded, err := s.load(now)
	if err != nil {
		loaded = nil
		problems = append(problems, fmt.Sprintf("heartbeat state unreadable: %v", err))
	}
	// a key absent an hour is forgotten, so its line pages again once it comes back
	prev := maps.Clone(loaded)
	maps.DeleteFunc(prev, func(_ string, at time.Time) bool { return now.Sub(at) > forgetAfter })
	keys, fresh := merge(prev, problems, now)
	// the check is down while fail pings were sent, so only an ok ping lets a new line page
	again := len(loaded) > 0 && fresh
	// the keys are kept before any ping, so a file that cannot be written never pings twice a run
	if err := s.save(keys); err != nil {
		again = false
		problems = append(problems, fmt.Sprintf("heartbeat state unwritable: %v", err))
	}
	var okErr error
	if again {
		// an ok ping that failed leaves the check down, so the next run sends it again
		if okErr = send(ctx, c, http.MethodGet, "ok", okURL, ""); okErr != nil {
			_ = s.save(loaded)
		}
	}
	// the keys stay after a failed fail ping, the next one turning a check still up down
	return errors.Join(okErr, send(ctx, c, http.MethodPost, "fail", failURL, body(problems)))
}

// now is the run's time, which stamps each key a line carries
func (s Seen) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// key folds a line's VM ids, times, lone and long numbers to #, a short one in a name kept
func key(line string) string {
	if line == "" {
		return emptyKey
	}
	line = vmIDRE.ReplaceAllString(line, "vm-#")
	line = timeRE.ReplaceAllString(line, "#")
	rs := []rune(line)
	var b strings.Builder
	for i := 0; i < len(rs); i++ {
		r := rs[i]
		if isDigit(r) {
			j := i
			for j < len(rs) && isDigit(rs[j]) {
				j++
			}
			// a size, a version or a device such as 2x2, 1.18.1 or nvme0n1 pages on its own
			lone := (i == 0 || !inName(rs[i-1])) && (j == len(rs) || !inName(rs[j]) ||
				rs[j] == '.' && (j+1 == len(rs) || !inName(rs[j+1])))
			// a long run is a temp file's random number, a stamp or an inode, never a name
			if lone || j-i >= longRun {
				b.WriteByte('#')
			} else {
				b.WriteString(string(rs[i:j]))
			}
			i = j - 1
			continue
		}
		if unicode.IsControl(r) {
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
	}
	k := b.String()
	if len(k) > maxKeyBytes {
		k = strings.ToValidUTF8(k[:maxKeyBytes], "")
	}
	return k
}

func isDigit(r rune) bool { return r >= '0' && r <= '9' }

// inName says whether a rune beside digits makes them part of a name, size, version or device
func inName(r rune) bool {
	return isDigit(r) || unicode.IsLetter(r) || r == '.' || r == '_' || r == '-'
}

// merge adds the lines' keys to prev stamped now, and says whether a line's key was not in prev
func merge(prev map[string]time.Time, lines []string, now time.Time) (map[string]time.Time,
	bool) {
	out := maps.Clone(prev)
	if out == nil {
		out = map[string]time.Time{}
	}
	fresh := false
	for _, l := range lines {
		k := key(l)
		if _, ok := prev[k]; !ok {
			fresh = true
		}
		out[k] = now
	}
	// past maxKeys the file keeps the newest lines alone, and a run that still overflows sends
	// no ok ping, so a host with too many lines never flaps its check
	if len(out) > maxKeys {
		out = map[string]time.Time{}
		for _, l := range lines {
			out[key(l)] = now
		}
		if len(out) > maxKeys {
			for _, k := range slices.Sorted(maps.Keys(out))[maxKeys:] {
				delete(out, k)
			}
			return out, false
		}
	}
	return out, fresh
}

// load reads the seen keys and when each was last seen, a missing file none, never by a link
func (s Seen) load(now time.Time) (map[string]time.Time, error) {
	f, err := os.OpenFile(s.Path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if st, err := f.Stat(); err != nil {
		return nil, err
	} else if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", s.Path)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxSeen+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxSeen {
		return nil, fmt.Errorf("%s is over %d bytes", s.Path, maxSeen)
	}
	keys := map[string]time.Time{}
	for l := range strings.SplitSeq(string(b), "\n") {
		if l == "" {
			continue
		}
		// a line with no readable time reads as seen now, so it is forgotten an hour from this run
		at, k := now, l
		if stamp, rest, ok := strings.Cut(l, "\t"); ok {
			if sec, err := strconv.ParseInt(stamp, 10, 64); err == nil {
				at, k = time.Unix(sec, 0), rest
			}
		}
		keys[k] = at
	}
	return keys, nil
}

// save writes the keys whole by temp file, rename and a sync of the folder, none for no path
func (s Seen) save(keys map[string]time.Time) error {
	if s.Path == "" {
		return nil
	}
	dir, name := filepath.Dir(s.Path), filepath.Base(s.Path)
	tmp, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return err
	}
	dropTemps(dir, name, tmp)
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		fmt.Fprintf(&b, "%d\t%s\n", keys[k].Unix(), k)
	}
	_, err = tmp.WriteString(b.String())
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), s.Path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// dropTemps removes the temp files of name an earlier run left, older than mine by tempAge
func dropTemps(dir, name string, mine *os.File) {
	st, err := mine.Stat()
	if err != nil {
		return
	}
	left, err := filepath.Glob(filepath.Join(dir, "."+name+".tmp-*"))
	if err != nil {
		return
	}
	for _, p := range left {
		// the age is read against my temp's own time, so a run that is writing keeps its file
		fi, err := os.Lstat(p)
		if err == nil && p != mine.Name() && fi.Mode().IsRegular() &&
			st.ModTime().Sub(fi.ModTime()) > tempAge {
			_ = os.Remove(p)
		}
	}
}

// check refuses an address that is not https with a host, naming which and never its value
func check(which, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("the %s address is not an https URL", which)
	}
	return nil
}

// body is the lines, one a line, cut at maxBody with a last line saying how many were left out
func body(lines []string) string {
	var b strings.Builder
	for i, l := range lines {
		rest := fmt.Sprintf("and %d more lines\n", len(lines)-i)
		if b.Len()+len(l)+1+len(rest) > maxBody {
			b.WriteString(rest)
			break
		}
		b.WriteString(l)
		b.WriteByte('\n')
	}
	return b.String()
}

// send makes one ping and wants a 2xx answer, its errors naming the ping and not the address
func send(ctx context.Context, c *http.Client, method, which, addr, text string) error {
	req, err := http.NewRequestWithContext(ctx, method, addr, strings.NewReader(text))
	if err != nil {
		return fmt.Errorf("the %s ping: %w", which, redact(err))
	}
	if text != "" {
		req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	}
	resp, err := c.Do(req)
	if err != nil {
		return fmt.Errorf("the %s ping: %w", which, redact(err))
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAnswer))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("the %s ping was answered %d", which, resp.StatusCode)
	}
	return nil
}

// redact drops the address a url.Error names, keeping why the request failed
func redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
