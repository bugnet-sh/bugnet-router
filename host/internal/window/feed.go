package window

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"time"
)

// FeedURL lists Firecracker's newest releases, the release feed fcwatch reads each week (7.8)
const FeedURL = "https://api.github.com/repos/firecracker-microvm/firecracker/releases?per_page=30"

// The bounds of one feed read and one firecracker --version run
const (
	maxFeedBytes    = 8 << 20
	maxVersionLines = 64 << 10
	versionWait     = 10 * time.Second
)

// feedAgent names the release check to GitHub, which answers no request without one
const feedAgent = "fc-release-check"

// release is the part of one entry of the feed the check reads
type release struct {
	Tag        string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
}

// Latest reads the feed at url and answers its newest release that is no draft or prerelease
func Latest(ctx context.Context, c *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", feedAgent)
	resp, err := c.Do(req)
	if err != nil {
		return "", fmt.Errorf("the release feed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxFeedBytes+1))
	if err != nil {
		return "", fmt.Errorf("the release feed: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("the release feed answered %d", resp.StatusCode)
	}
	if len(b) > maxFeedBytes {
		return "", fmt.Errorf("the release feed is over %d bytes", maxFeedBytes)
	}
	var rels []release
	if err := json.Unmarshal(b, &rels); err != nil {
		return "", fmt.Errorf("the release feed: %w", err)
	}
	best := ""
	for _, r := range rels {
		v := CleanVersion(r.Tag)
		if r.Draft || r.Prerelease || !IsVersion(v) {
			continue
		}
		if best == "" || CompareVersions(v, best) > 0 {
			best = v
		}
	}
	if best == "" {
		return "", errors.New("the release feed names no release")
	}
	return "v" + best, nil
}

// BinaryVersion runs path --version and reads its first line, as the core does at start (R39)
func BinaryVersion(ctx context.Context, path string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, versionWait)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--version")
	cmd.Env = []string{}
	// a child that keeps the pipe open past the kill holds Wait no longer than this
	cmd.WaitDelay = time.Second
	out := &capped{max: maxVersionLines}
	cmd.Stdout = out
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s --version: %w", path, err)
	}
	return ParseBinaryVersion(out.b.Bytes())
}

// ParseBinaryVersion reads the version from the first line firecracker --version prints
func ParseBinaryVersion(out []byte) (string, error) {
	line, _, _ := bytes.Cut(out, []byte("\n"))
	s := strings.TrimSpace(string(line))
	v := CleanVersion(s)
	if !strings.HasPrefix(s, "Firecracker v") || !IsVersion(v) {
		return "", fmt.Errorf("firecracker --version printed %q, not Firecracker v and a version",
			s)
	}
	return v, nil
}

// capped keeps the first max bytes written to it and drops the rest
type capped struct {
	b   bytes.Buffer
	max int
}

func (c *capped) Write(p []byte) (int, error) {
	if room := c.max - c.b.Len(); room > 0 {
		c.b.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}
