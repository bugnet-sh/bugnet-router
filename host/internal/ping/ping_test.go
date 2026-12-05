package ping

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// hit is one request the heartbeat service saw
type hit struct {
	method, path, body string
}

// service is a TLS heartbeat service, its ok and fail addresses and the requests it saw
type service struct {
	ok, fail string
	client   *http.Client
	status   int
	// getStatus answers the ok pings alone when set
	getStatus int
	mu        sync.Mutex
	hits      []hit
}

func newService(t *testing.T) *service {
	t.Helper()
	s := &service{status: http.StatusOK}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.hits = append(s.hits, hit{r.Method, r.URL.Path, string(b)})
		status := s.status
		if r.Method == http.MethodGet && s.getStatus != 0 {
			status = s.getStatus
		}
		s.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte("OK"))
	}))
	t.Cleanup(srv.Close)
	s.ok = srv.URL + "/0b8d6f2e-secret-uuid"
	s.fail = s.ok + "/fail"
	s.client = srv.Client()
	return s
}

func (s *service) seen() []hit {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]hit(nil), s.hits...)
}

func reads(ok bool, lines []string, err error) func() (bool, []string, error) {
	return func() (bool, []string, error) { return ok, lines, err }
}

func TestPingOK(t *testing.T) {
	s := newService(t)
	if err := Run(context.Background(), reads(true, nil, nil), s.ok, s.fail, s.client); err != nil {
		t.Fatal(err)
	}
	got := s.seen()
	if len(got) != 1 || got[0].method != http.MethodGet || got[0].path != "/0b8d6f2e-secret-uuid" ||
		got[0].body != "" {
		t.Errorf("an ok host sent %+v, want one GET to the ok address", got)
	}
}

func TestPingFail(t *testing.T) {
	cases := []struct {
		name   string
		status func() (bool, []string, error)
		want   []string
	}{
		{"a problem line", reads(true, []string{"reboot required", "clock unsynced"}, nil),
			[]string{"reboot required", "clock unsynced"}},
		{"an unreachable core", reads(false, nil, errors.New("connect: no such file")),
			[]string{"no answer from the core: connect: no such file"}},
		{"a core that reads not ok with no line", reads(false, nil, nil),
			[]string{"the core reads not ok"}},
		{"a core that reads not ok with a line", reads(false, []string{"cordoned: disk"}, nil),
			[]string{"cordoned: disk"}},
	}
	for _, c := range cases {
		s := newService(t)
		if err := Run(context.Background(), c.status, s.ok, s.fail, s.client); err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		got := s.seen()
		if len(got) != 1 || got[0].method != http.MethodPost ||
			got[0].path != "/0b8d6f2e-secret-uuid/fail" {
			t.Errorf("%s: sent %+v, want one POST to the fail address", c.name, got)
			continue
		}
		if want := strings.Join(c.want, "\n") + "\n"; got[0].body != want {
			t.Errorf("%s: the fail ping carried %q, want %q", c.name, got[0].body, want)
		}
	}
}

func TestPingBodyIsBounded(t *testing.T) {
	s := newService(t)
	var lines []string
	for range 2000 {
		lines = append(lines, "VM vm-0123456789abcdef0123 cut by the detector: abuse_scan")
	}
	if err := Run(context.Background(), reads(true, lines, nil), s.ok, s.fail,
		s.client); err != nil {
		t.Fatal(err)
	}
	got := s.seen()
	if len(got) != 1 || len(got[0].body) > maxBody {
		t.Fatalf("the fail ping carried %d bytes, cap %d", len(got[0].body), maxBody)
	}
	if !strings.HasPrefix(got[0].body, lines[0]+"\n") ||
		!strings.Contains(got[0].body, "more lines") {
		t.Errorf("a cut body does not say what it left out: %q", got[0].body[len(got[0].body)-80:])
	}
}

func TestPingErrorsNeverNameTheAddress(t *testing.T) {
	s := newService(t)
	s.status = http.StatusNotFound
	err := Run(context.Background(), reads(true, nil, nil), s.ok, s.fail, s.client)
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("a 404 answer gives %v", err)
	}
	// a service that does not answer names the failure, never the secret part of the address
	dead := "https://127.0.0.1:1/0b8d6f2e-secret-uuid"
	for _, e := range []error{err,
		Run(context.Background(), reads(true, nil, nil), dead, dead+"/fail", s.client),
		Run(context.Background(), reads(true, []string{"x"}, nil), dead, dead+"/fail",
			s.client)} {
		if e == nil {
			t.Error("a failed ping gives no error")
			continue
		}
		if strings.Contains(e.Error(), "secret-uuid") {
			t.Errorf("the error names the address: %v", e)
		}
	}
}

func TestPingRefusesBadAddresses(t *testing.T) {
	s := newService(t)
	plain := strings.Replace(s.ok, "https://", "http://", 1)
	for name, pair := range map[string][2]string{
		"plain http ok":   {plain, s.fail},
		"plain http fail": {s.ok, plain + "/fail"},
		"an empty ok":     {"", s.fail},
		"an empty fail":   {s.ok, ""},
		"no host":         {"https:///x", s.fail},
		"not a URL":       {"hc ping", s.fail},
	} {
		err := Run(context.Background(), reads(true, nil, nil), pair[0], pair[1], s.client)
		if err == nil {
			t.Errorf("%s: Run took the addresses", name)
		} else if strings.Contains(err.Error(), "secret-uuid") {
			t.Errorf("%s: the error names the address: %v", name, err)
		}
	}
	if got := s.seen(); len(got) != 0 {
		t.Errorf("bad addresses still sent %+v", got)
	}
}

// methods are the methods of the hits from the nth on
func methods(hits []hit, from int) string {
	var m []string
	for _, h := range hits[from:] {
		m = append(m, h.method)
	}
	return strings.Join(m, " ")
}

func TestPingPagesEachNewLine(t *testing.T) {
	s := newService(t)
	seen := Seen{Path: filepath.Join(t.TempDir(), "sent")}
	steps := []struct {
		ok    bool
		lines []string
		want  string
	}{
		{false, []string{"reboot required"}, "POST"},
		{false, []string{"reboot required"}, "POST"},
		// a new line while the check is down sends an ok ping first, so the fail ping pages
		{false, []string{"reboot required", "SMART warning: sdb reallocated"}, "GET POST"},
		{false, []string{"reboot required", "SMART warning: sdb reallocated"}, "POST"},
		{false, []string{"SMART warning: sdb reallocated"}, "POST"},
		// a line that went and came back while the check stayed down pages no second time
		{false, []string{"reboot required", "SMART warning: sdb reallocated"}, "POST"},
		{true, nil, "GET"},
		// after an ok ping the check is up, so a fail ping alone pages a line never seen
		{false, []string{"clock unsynced"}, "POST"},
	}
	for i, st := range steps {
		from := len(s.seen())
		err := seen.Run(context.Background(), reads(st.ok, st.lines, nil), s.ok, s.fail, s.client)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if got := methods(s.seen(), from); got != st.want {
			t.Errorf("step %d with %q sent %s, want %s", i, st.lines, got, st.want)
		}
	}
	// the fail ping still carries every standing line, the ok ping nothing
	for _, h := range s.seen() {
		if h.method == http.MethodGet && (h.body != "" || h.path != "/0b8d6f2e-secret-uuid") {
			t.Errorf("an ok ping sent %+v", h)
		}
	}
	if b := s.seen()[4].body; b != "reboot required\nSMART warning: sdb reallocated\n" {
		t.Errorf("the paging fail ping carried %q", b)
	}
}

func TestPingMovingNumbersAreOneLine(t *testing.T) {
	s := newService(t)
	seen := Seen{Path: filepath.Join(t.TempDir(), "sent")}
	for i, l := range []string{"memory under the floor: 1210 MiB free, floor 2048 MiB",
		"memory under the floor: 980 MiB free, floor 2048 MiB",
		"certificate gate expires 2026-12-30T04:00:00Z"} {
		from := len(s.seen())
		if err := seen.Run(context.Background(), reads(true, []string{l}, nil), s.ok, s.fail,
			s.client); err != nil {
			t.Fatal(err)
		}
		want := "POST"
		if i == 2 {
			want = "GET POST"
		}
		if got := methods(s.seen(), from); got != want {
			t.Errorf("%q sent %s, want %s", l, got, want)
		}
	}
	if k := key("VM vm-0a1b cut at 12:00\x07"); k != "VM vm-#a#b cut at #:# " {
		t.Errorf("key gives %q", k)
	}
}

func TestPingWithNoSeenFileNeverFlaps(t *testing.T) {
	s := newService(t)
	seen := Seen{Path: filepath.Join(t.TempDir(), "gone", "sent")}
	for _, lines := range [][]string{{"reboot required"}, {"reboot required", "clock unsynced"}} {
		if err := seen.Run(context.Background(), reads(true, lines, nil), s.ok, s.fail,
			s.client); err != nil {
			t.Fatal(err)
		}
	}
	got := s.seen()
	if methods(got, 0) != "POST POST" {
		t.Fatalf("with no seen file the heartbeat sent %s", methods(got, 0))
	}
	if !strings.Contains(got[1].body, "clock unsynced\nheartbeat state unwritable: ") {
		t.Errorf("the fail ping does not say the seen file failed: %q", got[1].body)
	}
	// a seen file that reads but cannot be written again sends no ok ping either
	dir := t.TempDir()
	seen = Seen{Path: filepath.Join(dir, "sent")}
	if err := os.WriteFile(seen.Path, []byte("reboot required\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if err := seen.Run(context.Background(), reads(true, []string{"reboot required",
		"clock unsynced"}, nil), s.ok, s.fail, s.client); err != nil {
		t.Fatal(err)
	}
	if got := methods(s.seen(), 2); got != "POST" {
		t.Errorf("with a seen file it cannot write the heartbeat sent %s", got)
	}
}

func TestPingSendsAFailedOkPingAgain(t *testing.T) {
	s := newService(t)
	seen := Seen{Path: filepath.Join(t.TempDir(), "sent")}
	run := func(lines ...string) error {
		return seen.Run(context.Background(), reads(true, lines, nil), s.ok, s.fail, s.client)
	}
	if err := run("reboot required"); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.getStatus = http.StatusBadGateway
	s.mu.Unlock()
	// the ok ping fails, the fail ping still goes, and the next run sends both again
	err := run("reboot required", "clock unsynced")
	if err == nil || !strings.Contains(err.Error(), "the ok ping was answered 502") {
		t.Errorf("a failed ok ping gave %v", err)
	}
	if got := methods(s.seen(), 1); got != "GET POST" {
		t.Errorf("a failed ok ping sent %s", got)
	}
	s.mu.Lock()
	s.getStatus = http.StatusOK
	s.status = http.StatusBadGateway
	s.mu.Unlock()
	// the ok ping goes, the fail ping fails, so the check is up and the next fail ping pages
	if err := run("reboot required", "clock unsynced"); err == nil {
		t.Error("a failed fail ping gave no error")
	}
	s.mu.Lock()
	s.status = http.StatusOK
	s.mu.Unlock()
	if err := run("reboot required", "clock unsynced"); err != nil {
		t.Fatal(err)
	}
	if got := methods(s.seen(), 3); got != "GET POST POST" {
		t.Errorf("after the failed pings the heartbeat sent %s, want GET POST POST", got)
	}
}

func TestPingSeenFileIsNoLink(t *testing.T) {
	s := newService(t)
	dir := t.TempDir()
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := Seen{Path: filepath.Join(dir, "sent")}
	if err := os.Symlink(target, seen.Path); err != nil {
		t.Fatal(err)
	}
	if err := seen.Run(context.Background(), reads(true, []string{"reboot required"}, nil), s.ok,
		s.fail, s.client); err != nil {
		t.Fatal(err)
	}
	if got := s.seen(); len(got) != 1 || !strings.Contains(got[0].body, "state unreadable") {
		t.Errorf("a linked seen file sent %+v", got)
	}
	if b, _ := os.ReadFile(target); string(b) != "keep\n" {
		t.Errorf("the seen file was written through its link: %q", b)
	}
	if fi, err := os.Lstat(seen.Path); err != nil || !fi.Mode().IsRegular() {
		t.Errorf("the seen file is %v, %v, want a regular file", fi, err)
	}
	es, _ := os.ReadDir(dir)
	if len(es) != 1 {
		t.Errorf("the seen file's folder holds %d entries, a temp file left", len(es))
	}
}
