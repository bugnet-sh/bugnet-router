package window

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// feed serves body with status on a TLS test server and answers its URL and client
func feed(t *testing.T, status int, body string) (string, *http.Client, *[]*http.Request) {
	t.Helper()
	var seen []*http.Request
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Clone(context.Background()))
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/repos/firecracker-microvm/firecracker/releases", srv.Client(), &seen
}

func TestLatestFromFeed(t *testing.T) {
	body := `[
		{"tag_name": "v1.19.0-rc1", "draft": false, "prerelease": true},
		{"tag_name": "v1.18.2", "draft": false, "prerelease": false, "body": "fixes"},
		{"tag_name": "v1.20.0", "draft": true, "prerelease": false},
		{"tag_name": "v1.17.9", "draft": false, "prerelease": false},
		{"tag_name": "nightly", "draft": false, "prerelease": false},
		{"tag_name": "v1.18.10", "draft": false, "prerelease": false}
	]`
	url, c, seen := feed(t, http.StatusOK, body)
	got, err := Latest(context.Background(), c, url)
	if err != nil || got != "v1.18.10" {
		t.Fatalf("Latest = %q, %v, want v1.18.10", got, err)
	}
	if len(*seen) != 1 {
		t.Fatalf("the feed was asked %d times", len(*seen))
	}
	r := (*seen)[0]
	if r.Method != http.MethodGet || r.Header.Get("User-Agent") == "" ||
		r.Header.Get("Accept") != "application/vnd.github+json" {
		t.Errorf("the feed was asked %s with %v", r.Method, r.Header)
	}
	if !strings.HasPrefix(FeedURL, "https://api.github.com/repos/firecracker-microvm/"+
		"firecracker/releases") {
		t.Errorf("FeedURL is %s", FeedURL)
	}
}

func TestLatestRefuses(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"a refusal", http.StatusForbidden, `{"message": "rate limit"}`},
		{"no release", http.StatusOK, `[]`},
		{"only drafts and tags that are no version", http.StatusOK,
			`[{"tag_name": "v2.0.0", "draft": true}, {"tag_name": "main"}]`},
		{"not a list", http.StatusOK, `{"tag_name": "v1.18.1"}`},
		{"cut JSON", http.StatusOK, `[{"tag_name": "v1.18.1"`},
		{"too large", http.StatusOK, `[{"tag_name": "v1.18.1"}]` +
			strings.Repeat(" ", maxFeedBytes)},
	}
	for _, c := range cases {
		url, client, _ := feed(t, c.status, c.body)
		if got, err := Latest(context.Background(), client, url); err == nil {
			t.Errorf("%s: Latest = %q with no error", c.name, got)
		}
	}
	url, client, _ := feed(t, http.StatusOK, `[]`)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Latest(ctx, client, url); err == nil {
		t.Error("a cancelled fetch gives no error")
	}
}

func TestParseBinaryVersion(t *testing.T) {
	// firecracker --version prints its version, a blank line, then its exit log line
	out := "Firecracker v1.18.0\n\n2026-12-05T15:36:04.494475078 [anonymous-instance:main] " +
		"Firecracker exiting successfully. exit_code=0\n"
	if got, err := ParseBinaryVersion([]byte(out)); err != nil || got != "1.18.0" {
		t.Errorf("ParseBinaryVersion = %q, %v, want 1.18.0", got, err)
	}
	if got, err := ParseBinaryVersion([]byte("Firecracker v1.18.1")); err != nil ||
		got != "1.18.1" {
		t.Errorf("a line with no newline reads %q, %v", got, err)
	}
	for _, bad := range []string{"", "\nFirecracker v1.18.0\n", "jailer v1.18.0\n",
		"Firecracker v1.18\n", "Firecracker main\n", "1.18.0\n"} {
		if got, err := ParseBinaryVersion([]byte(bad)); err == nil {
			t.Errorf("ParseBinaryVersion(%q) = %q with no error", bad, got)
		}
	}
}

// script writes an executable shell script named firecracker into a fresh folder
func script(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell scripts")
	}
	p := filepath.Join(t.TempDir(), "firecracker")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestBinaryVersion(t *testing.T) {
	ok := script(t, `[ "$1" = --version ] || exit 9
printf 'Firecracker v1.18.0\n\n2026-12-05T15:36:04 [anonymous-instance:main] exiting\n'`)
	if got, err := BinaryVersion(context.Background(), ok); err != nil || got != "1.18.0" {
		t.Errorf("BinaryVersion = %q, %v, want 1.18.0", got, err)
	}
	for name, body := range map[string]string{
		"a failed run": "echo 'Firecracker v1.18.0'; exit 3",
		"garbage":      "echo 'no version here'",
		"no output":    "exit 0",
	} {
		if got, err := BinaryVersion(context.Background(), script(t, body)); err == nil {
			t.Errorf("%s: BinaryVersion = %q with no error", name, got)
		}
	}
	missing := filepath.Join(t.TempDir(), "none")
	if _, err := BinaryVersion(context.Background(), missing); err == nil {
		t.Error("a missing binary gives no error")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := BinaryVersion(ctx, script(t, "sleep 30")); err == nil {
		t.Error("a binary that hangs gives no error")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a hung binary held BinaryVersion for %v", took)
	}
}
