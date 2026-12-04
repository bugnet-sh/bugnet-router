// Package records keeps one JSON record per VM under <state>/vms/<id>.json (spec 3.2)
// A write goes through a fsynced temp file in vms.tmp and a rename, so a crash never cuts a record
package records

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// State is where a VM is in its life
type State string

// The four states, a gone record is a tombstone
const (
	StateCreating State = "creating"
	StateRunning  State = "running"
	StateDegraded State = "degraded"
	StateGone     State = "gone"
)

// End reasons a gone record carries (spec 3.9, 3.10, 3.11, 3.13)
const (
	EndDestroyed     = "destroyed"
	EndLifetime      = "lifetime"
	EndGuestExit     = "guest_exit"
	EndVMMCrash      = "vmm_crash"
	EndOOM           = "oom"
	EndHostOOM       = "host_oom"
	EndMemoryReclaim = "memory_reclaim"
	EndHostReboot    = "host_reboot"
	EndDaemonLost    = "daemon_lost"
	EndCreateFailed  = "create_failed"
	EndDiskFailed    = "disk_failed"
	EndAbuseScan     = "abuse_scan"
	EndAbuseFlood    = "abuse_flood"
	EndAbuseMining   = "abuse_mining"
	EndAbuseSpoof    = "abuse_spoof"
)

// Record is one VM, named as in spec 3.2
type Record struct {
	ID             string            `json:"id"`
	Key            string            `json:"key"`
	Deployment     string            `json:"deployment"`
	Client         string            `json:"client"`
	Labels         map[string]string `json:"labels,omitempty"`
	Size           string            `json:"size"`
	ImageVersion   string            `json:"image_version"`
	TemplateID     string            `json:"template_id,omitempty"`
	Slot           int               `json:"slot"`
	UID            int               `json:"uid"`
	Jail           string            `json:"jail,omitempty"`
	Cgroup         string            `json:"cgroup,omitempty"`
	ThinID         uint32            `json:"thin_id,omitempty"`
	PID            int               `json:"pid,omitempty"`
	PIDStartTime   uint64            `json:"pid_start_time,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	ExpiresAt      time.Time         `json:"expires_at"`
	State          State             `json:"state"`
	EndReason      string            `json:"end_reason,omitempty"`
	EndedAt        time.Time         `json:"ended_at,omitzero"`
	Evidence       json.RawMessage   `json:"evidence,omitempty"`
	HostBootID     string            `json:"host_boot_id,omitempty"`
	RouteTokenHash string            `json:"route_token_hash,omitempty"`
	Paused         bool              `json:"paused"`
	LastPing       time.Time         `json:"last_ping,omitzero"`
}

// VMID is vm- and the first 20 hex of SHA-256 over identity, deployment and key, NUL between
func VMID(client, deployment, key string) string {
	sum := sha256.Sum256([]byte(client + "\x00" + deployment + "\x00" + key))
	return "vm-" + hex.EncodeToString(sum[:])[:20]
}

var idRE = regexp.MustCompile(`^vm-[0-9a-f]{20}$`)

// ValidID reports whether id has the shape VMID gives
func ValidID(id string) bool {
	return idRE.MatchString(id)
}

// Store is the vms folder of the state directory
type Store struct {
	vms, tmp string
	// afterTemp, set by tests, stops Put after the temp write as a crash would
	afterTemp func() error
}

// Open makes <dir>/vms and <dir>/vms.tmp at 0700 and clears temp files an earlier run left
func Open(dir string) (*Store, error) {
	s := &Store{vms: filepath.Join(dir, "vms"), tmp: filepath.Join(dir, "vms.tmp")}
	for _, d := range []string{s.vms, s.tmp} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, err
		}
		if err := os.Chmod(d, 0o700); err != nil {
			return nil, err
		}
	}
	left, err := os.ReadDir(s.tmp)
	if err != nil {
		return nil, err
	}
	for _, e := range left {
		if err := os.Remove(filepath.Join(s.tmp, e.Name())); err != nil {
			return nil, err
		}
	}
	if len(left) > 0 {
		if err := syncDir(s.tmp); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// ExitPath is the waiter's status file beside a record, which Prune removes with it
func (s *Store) ExitPath(id string) string {
	return filepath.Join(s.vms, id+".exit")
}

func (s *Store) path(id string) string {
	return filepath.Join(s.vms, id+".json")
}

// Put writes a record whole, temp file, fsync, rename, fsync of the folder
func (s *Store) Put(r Record) error {
	if err := valid(r); err != nil {
		return err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	tmp, err := writeTemp(s.tmp, r.ID, append(b, '\n'))
	if err != nil {
		return err
	}
	if s.afterTemp != nil {
		if err := s.afterTemp(); err != nil {
			return err
		}
	}
	if err := os.Rename(tmp, s.path(r.ID)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(s.vms)
}

// Get reads one record, false when none exists
func (s *Store) Get(id string) (Record, bool, error) {
	if !idRE.MatchString(id) {
		return Record{}, false, fmt.Errorf("records: %q is not a VM id", id)
	}
	r, err := read(s.path(id))
	if errors.Is(err, fs.ErrNotExist) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, err
	}
	return r, true, nil
}

// All reads every record in id order, leaving out the waiters' exit files
func (s *Store) All() ([]Record, error) {
	es, err := os.ReadDir(s.vms)
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, e := range es {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !idRE.MatchString(id) {
			continue
		}
		r, err := read(filepath.Join(s.vms, e.Name()))
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

// Prune removes tombstones that ended more than keep before now, each with its exit file
func (s *Store) Prune(now time.Time, keep time.Duration) (int, error) {
	all, err := s.All()
	if err != nil {
		return 0, err
	}
	n := 0
	for _, r := range all {
		if r.State != StateGone || now.Sub(r.EndedAt) <= keep {
			continue
		}
		if err := os.Remove(s.path(r.ID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return n, err
		}
		if err := os.Remove(s.ExitPath(r.ID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return n, err
		}
		n++
	}
	if n > 0 {
		return n, syncDir(s.vms)
	}
	return 0, nil
}

// valid refuses a record no reader could trust, so a bad one never reaches the disk
func valid(r Record) error {
	if !idRE.MatchString(r.ID) {
		return fmt.Errorf("records: %q is not a VM id", r.ID)
	}
	switch r.State {
	case StateCreating, StateRunning, StateDegraded:
	case StateGone:
		if r.EndReason == "" || r.EndedAt.IsZero() {
			return fmt.Errorf("records: %s is gone without an end reason and time", r.ID)
		}
	default:
		return fmt.Errorf("records: %s has no state %q", r.ID, r.State)
	}
	return nil
}

func read(path string) (Record, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Record{}, err
	}
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return Record{}, fmt.Errorf("records: %s: %w", filepath.Base(path), err)
	}
	return r, nil
}

// writeTemp writes b to a new 0600 file in dir and fsyncs it, removing it on any failure
func writeTemp(dir, prefix string, b []byte) (string, error) {
	f, err := os.CreateTemp(dir, prefix+".*")
	if err != nil {
		return "", err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
