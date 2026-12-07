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

// endReasons is every reason a gone record may carry, in spec 3.9's order
var endReasons = []string{EndDestroyed, EndLifetime, EndGuestExit, EndVMMCrash, EndOOM,
	EndHostOOM, EndMemoryReclaim, EndHostReboot, EndDaemonLost, EndCreateFailed, EndDiskFailed,
	EndAbuseScan, EndAbuseFlood, EndAbuseMining, EndAbuseSpoof}

// EndReasons lists the fifteen end reasons the daemon writes
func EndReasons() []string {
	return slices.Clone(endReasons)
}

// Record is one VM, named as in spec 3.2
type Record struct {
	ID           string            `json:"id"`
	Key          string            `json:"key"`
	Deployment   string            `json:"deployment"`
	Client       string            `json:"client"`
	Labels       map[string]string `json:"labels,omitempty"`
	Size         string            `json:"size"`
	ImageVersion string            `json:"image_version"`
	TemplateID   string            `json:"template_id,omitempty"`
	// FCVersion is the Firecracker that runs the VM, which the patch window compares (R39)
	FCVersion string `json:"fc_version,omitempty"`
	Slot      int    `json:"slot"`
	// SlotAt and SlotFreedAt bound the VM's hold on its slot, which whois reads (R28)
	SlotAt      time.Time `json:"slot_at,omitzero"`
	SlotFreedAt time.Time `json:"slot_freed_at,omitzero"`
	// GatePort is the port the guest's gate listens on, which the route names
	GatePort       int             `json:"gate_port,omitempty"`
	UID            int             `json:"uid"`
	Jail           string          `json:"jail,omitempty"`
	Cgroup         string          `json:"cgroup,omitempty"`
	ThinID         uint32          `json:"thin_id,omitempty"`
	PID            int             `json:"pid,omitempty"`
	PIDStartTime   uint64          `json:"pid_start_time,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	ExpiresAt      time.Time       `json:"expires_at"`
	State          State           `json:"state"`
	EndReason      string          `json:"end_reason,omitempty"`
	EndedAt        time.Time       `json:"ended_at,omitzero"`
	Evidence       json.RawMessage `json:"evidence,omitempty"`
	HostBootID     string          `json:"host_boot_id,omitempty"`
	RouteTokenHash string          `json:"route_token_hash,omitempty"`
	Paused         bool            `json:"paused"`
	LastPing       time.Time       `json:"last_ping,omitzero"`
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

// imageVersionRE is an image version such as 2026.12.1, the one shape a path is built from (R40)
var imageVersionRE = regexp.MustCompile(`^[0-9]{4}\.[0-9]{2}\.[0-9]{1,6}$`)

// ValidImageVersion reports whether v is an image version, as the API, ctl and templates check it
func ValidImageVersion(v string) bool {
	return imageVersionRE.MatchString(v)
}

// Store is the vms folder of the state directory
type Store struct {
	vms, tmp string
	// afterTemp, set by tests, stops Put after the temp write as a crash would
	afterTemp func() error
	// beforeRead, set by tests, runs between All's listing and its read of each record
	beforeRead func(name string)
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

// ErrPath is the waiter's error file beside a record, its jailer's words too, pruned with it
func (s *Store) ErrPath(id string) string {
	return filepath.Join(s.vms, id+".err")
}

// slotNameRE is a pooled slot's name, which its files carry until a VM takes the slot
var slotNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// SlotExitPath is a pooled slot's status file, named for its VM once one takes the slot
func (s *Store) SlotExitPath(name string) string {
	return filepath.Join(s.vms, "slot-"+name+".exit")
}

// SlotErrPath is a pooled slot's waiter error file, named for its VM once one takes the slot
func (s *Store) SlotErrPath(name string) string {
	return filepath.Join(s.vms, "slot-"+name+".err")
}

// BindSlotFiles renames a slot's status and error files to the VM's, the waiter keeps writing
func (s *Store) BindSlotFiles(name, id string) error {
	if !slotNameRE.MatchString(name) || !idRE.MatchString(id) {
		return fmt.Errorf("records: slot %q or VM %q is no name", name, id)
	}
	for _, p := range [][2]string{{s.SlotExitPath(name), s.ExitPath(id)},
		{s.SlotErrPath(name), s.ErrPath(id)}} {
		if err := os.Rename(p[0], p[1]); err != nil {
			return err
		}
	}
	return syncDir(s.vms)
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
		if s.beforeRead != nil {
			s.beforeRead(e.Name())
		}
		r, err := read(filepath.Join(s.vms, e.Name()))
		// a tombstone Prune took after the listing is no record now (R38)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

// slotFileRE is a pooled slot's status or error file, its slot's name between the two parts
var slotFileRE = regexp.MustCompile(`^slot-([a-z0-9][a-z0-9-]{0,63})\.(exit|err)$`)

// RemoveSlotFiles removes the files of every pooled slot a stopped core left and names the slots
func (s *Store) RemoveSlotFiles() ([]string, error) {
	es, err := os.ReadDir(s.vms)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range es {
		m := slotFileRE.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		err := os.Remove(filepath.Join(s.vms, e.Name()))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return out, err
		}
		if !slices.Contains(out, m[1]) {
			out = append(out, m[1])
		}
	}
	if len(out) > 0 {
		return out, syncDir(s.vms)
	}
	return out, nil
}

// vmFileRE is a VM's waiter status or error file, its id before the dot
var vmFileRE = regexp.MustCompile(`^(vm-[0-9a-f]{20})\.(exit|err)$`)

// RemoveStrayFiles removes the waiter files of VMs that have no record and names the VMs
func (s *Store) RemoveStrayFiles() ([]string, error) {
	es, err := os.ReadDir(s.vms)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range es {
		m := vmFileRE.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		if _, err := os.Lstat(s.path(m[1])); !errors.Is(err, fs.ErrNotExist) {
			continue
		}
		err := os.Remove(filepath.Join(s.vms, e.Name()))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return out, err
		}
		if !slices.Contains(out, m[1]) {
			out = append(out, m[1])
		}
	}
	if len(out) > 0 {
		return out, syncDir(s.vms)
	}
	return out, nil
}

// Prune removes tombstones ended more than keep before now with their files, held ids kept
func (s *Store) Prune(now time.Time, keep time.Duration, held ...string) ([]string, error) {
	all, err := s.All()
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, r := range all {
		if r.State != StateGone || now.Sub(r.EndedAt) <= keep || slices.Contains(held, r.ID) {
			continue
		}
		// The waiter's files go first, so a crash between never leaves them without a record
		for _, p := range []string{s.ExitPath(r.ID), s.ErrPath(r.ID), s.path(r.ID)} {
			if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return ids, err
			}
		}
		ids = append(ids, r.ID)
	}
	if len(ids) > 0 {
		return ids, syncDir(s.vms)
	}
	return nil, nil
}

// valid refuses a record no reader could trust, so a bad one never reaches the disk
func valid(r Record) error {
	if !idRE.MatchString(r.ID) {
		return fmt.Errorf("records: %q is not a VM id", r.ID)
	}
	if r.ID != VMID(r.Client, r.Deployment, r.Key) {
		return fmt.Errorf("records: %s is not the id of its identity, deployment and key", r.ID)
	}
	switch r.State {
	case StateCreating, StateRunning, StateDegraded:
	case StateGone:
		if r.EndReason == "" || r.EndedAt.IsZero() {
			return fmt.Errorf("records: %s is gone without an end reason and time", r.ID)
		}
		if !slices.Contains(endReasons, r.EndReason) {
			return fmt.Errorf("records: %s ends %q, no reason of spec 3.9", r.ID, r.EndReason)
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
