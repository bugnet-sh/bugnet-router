package ping

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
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
	mu       sync.Mutex
	hits     []hit
}

func newService(t *testing.T) *service {
	t.Helper()
	s := &service{status: http.StatusOK}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.hits = append(s.hits, hit{r.Method, r.URL.Path, string(b)})
		status := s.status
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
