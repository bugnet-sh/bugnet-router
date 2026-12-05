package records

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Heartbeat is the file the core rewrites every 10 s, the end time of VMs a reboot took (spec 3.2)
type Heartbeat struct {
	path string
}

// NewHeartbeat names the heartbeat file, /var/lib/bugnet-host/heartbeat in production
func NewHeartbeat(path string) Heartbeat {
	return Heartbeat{path: path}
}

// Beat writes now through one fixed temp file, so it has one writer, the core's sweep (R32)
func (h Heartbeat) Beat(now time.Time) error {
	tmp := h.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(now.UTC().Truncate(time.Second).Format(time.RFC3339) + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, h.path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(h.path))
}

// Last reads the time of the last beat, an error wrapping fs.ErrNotExist before the first
func (h Heartbeat) Last() (time.Time, error) {
	b, err := os.ReadFile(h.path)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(string(b)))
	if err != nil {
		return time.Time{}, fmt.Errorf("records: heartbeat: %w", err)
	}
	return t, nil
}
