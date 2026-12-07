package core

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/ping"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// TestARecordTheDiskRefusesPagesOnce keeps one key for a tombstone save each sweep retries
func TestARecordTheDiskRefusesPagesOnce(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	p := r.create(r.prod(), "p", "canary", 11*time.Hour)
	// a file where the temp folder was fails every save, as a full or read-only disk does
	tmp := filepath.Join(filepath.Dir(filepath.Dir(r.store.ExitPath(p.ID))), "vms.tmp")
	if err := os.Rename(tmp, tmp+".aside"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmp, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Remove(tmp)
		_ = os.Rename(tmp+".aside", tmp)
	})
	_ = r.core.Destroy(ctx, r.prod(), p.ID, records.EndDestroyed)

	var mu sync.Mutex
	var sent []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		_, _ = io.ReadAll(q.Body)
		mu.Lock()
		sent = append(sent, q.Method)
		mu.Unlock()
	}))
	defer srv.Close()
	seen := ping.Seen{Path: filepath.Join(t.TempDir(), "sent")}
	var lines []string
	for range 3 {
		r.core.Sweep()
		probs := r.core.Problems()
		for _, l := range probs {
			if strings.Contains(l, "tombstone "+p.ID) {
				lines = append(lines, l)
			}
		}
		if err := seen.Run(ctx, func() (bool, []string, error) { return true, probs, nil },
			srv.URL+"/ok", srv.URL+"/ok/fail", srv.Client()); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(lines) != 3 || strings.Join(sent, " ") != "POST POST POST" {
		t.Errorf("one standing save failure sent %v over the lines %q, want POST POST POST", sent,
			lines)
	}
}
