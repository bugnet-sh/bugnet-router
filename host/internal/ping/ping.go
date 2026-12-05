// Package ping sends the self host's outside heartbeat, one per run of the ping timer (12.12 a)
// A missed ping or a fail ping pages a person, so the addresses are secrets never printed
// A service pages as its check goes down, so a new line first sends an ok ping, then the fail
package ping

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"unicode"
)

// The bounds of one ping, the lines a fail ping carries and what is read of an answer
const (
	maxBody   = 10 << 10
	maxAnswer = 64 << 10
)

// The bounds of the seen file, its keys and its size
const (
	maxKeys     = 1024
	maxKeyBytes = 512
	maxSeen     = maxKeys * (maxKeyBytes + 1)
)

// Run sends one heartbeat, a GET to okURL while all reads ok, else the lines POSTed to failURL
func Run(ctx context.Context, status func() (ok bool, problems []string, err error),
	okURL, failURL string, c *http.Client) error {
	return Seen{}.Run(ctx, status, okURL, failURL, c)
}

// Seen is the file of the line keys the fail pings carried since the last ok ping, none if empty
type Seen struct {
	Path string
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
		if prev, err := s.load(); err != nil || len(prev) > 0 {
			return s.save(nil)
		}
		return nil
	}
	if s.Path == "" {
		return send(ctx, c, http.MethodPost, "fail", failURL, body(problems))
	}
	prev, err := s.load()
	if err != nil {
		prev = nil
		problems = append(problems, fmt.Sprintf("heartbeat state unreadable: %v", err))
	}
	keys, fresh := merge(prev, problems)
	// the check is down while fail pings were sent, so only an ok ping lets a new line page
	again := len(prev) > 0 && fresh
	// the keys are kept before any ping, so a file that cannot be written never pings twice a run
	if err := s.save(keys); err != nil {
		again = false
		problems = append(problems, fmt.Sprintf("heartbeat state unwritable: %v", err))
	}
	var okErr error
	if again {
		// an ok ping that failed leaves the check down, so the next run sends it again
		if okErr = send(ctx, c, http.MethodGet, "ok", okURL, ""); okErr != nil {
			_ = s.save(prev)
		}
	}
	// the keys stay after a failed fail ping, the next one turning a check still up down
	return errors.Join(okErr, send(ctx, c, http.MethodPost, "fail", failURL, body(problems)))
}

// key is a line with each run of digits one # and control bytes spaces, cut at maxKeyBytes
func key(line string) string {
	var b strings.Builder
	digits := false
	for _, r := range line {
		switch {
		case r >= '0' && r <= '9':
			if !digits {
				b.WriteByte('#')
			}
			digits = true
			continue
		case unicode.IsControl(r):
			b.WriteByte(' ')
		default:
			b.WriteRune(r)
		}
		digits = false
	}
	k := b.String()
	if len(k) > maxKeyBytes {
		k = strings.ToValidUTF8(k[:maxKeyBytes], "")
	}
	return k
}

// merge adds the lines' keys to prev, sorted, and says whether a line's key was not in prev
func merge(prev, lines []string) ([]string, bool) {
	out := slices.Clone(prev)
	fresh := false
	for _, l := range lines {
		k := key(l)
		if !slices.Contains(prev, k) {
			fresh = true
		}
		if !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	// past maxKeys the file keeps the newest lines alone, and a run that still overflows sends
	// no ok ping, so a host with too many lines never flaps its check
	if len(out) > maxKeys {
		out = out[:0]
		for _, l := range lines {
			if k := key(l); !slices.Contains(out, k) {
				out = append(out, k)
			}
		}
		slices.Sort(out)
		if len(out) > maxKeys {
			return out[:maxKeys], false
		}
	}
	return out, fresh
}

// load reads the seen keys, a missing file none, never through a link
func (s Seen) load() ([]string, error) {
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
	var keys []string
	for k := range strings.SplitSeq(string(b), "\n") {
		if k != "" {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

// save writes the keys whole by temp file and rename, none for no path
func (s Seen) save(keys []string) error {
	if s.Path == "" {
		return nil
	}
	dir := filepath.Dir(s.Path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(s.Path)+".tmp-*")
	if err != nil {
		return err
	}
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('\n')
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
	}
	return err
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
