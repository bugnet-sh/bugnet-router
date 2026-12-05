// Package ping sends the self host's outside heartbeat, one per run of the ping timer (12.12 a)
// A missed ping or a fail ping pages a person, so the addresses are secrets never printed
package ping

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// The bounds of one ping, the lines a fail ping carries and what is read of an answer
const (
	maxBody   = 10 << 10
	maxAnswer = 64 << 10
)

// Run sends one heartbeat, a GET to okURL while all reads ok, else the lines POSTed to failURL
func Run(ctx context.Context, status func() (ok bool, problems []string, err error),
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
		return send(ctx, c, http.MethodGet, "ok", okURL, "")
	}
	return send(ctx, c, http.MethodPost, "fail", failURL, body(problems))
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
