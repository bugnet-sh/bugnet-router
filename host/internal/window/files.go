package window

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// Where the window's files live on the self host (spec 8.1, 8.5)
const (
	// StateDir is the daemon's root-owned state folder, which holds the files below
	StateDir = "/var/lib/bugnet-host"
	// RebootFlag is the file the package manager writes while a reboot is required
	RebootFlag = "/run/reboot-required"
	// ReleaseFolder is the one folder of StateDir fcwatch may write in, which the core makes
	ReleaseFolder = "release"
	// ReleaseFile is the newest Firecracker release fcwatch saw, in ReleaseFolder
	ReleaseFile = "fc-release.json"
	// ShippedFile is the Firecracker version ship-host.sh shipped last
	ShippedFile = "fc-shipped"
	// SecurityFile is the version bugnet-hostctl fc-security marked a security release
	SecurityFile = "fc-security"
)

// SavedFile is the window's announced time the core keeps, on tmpfs so a boot clears it
const SavedFile = "/run/bugnet-host/window.json"

// tempAge is how old another writer's temp file must be before a write removes it
const tempAge = time.Minute

// maxVersionBytes bounds fc-shipped and fc-security, each one short line
const maxVersionBytes = 256

// Files reads and writes the window's files in Dir, the reboot flag at RebootFlag
type Files struct {
	Dir        string
	RebootFlag string
}

// HostFiles are the files of the self host itself
func HostFiles() Files {
	return Files{Dir: StateDir, RebootFlag: RebootFlag}
}

// RebootRequired is true while the reboot flag exists
func (f Files) RebootRequired() (bool, error) {
	_, err := os.Lstat(f.RebootFlag)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	}
	return false, err
}

// ReleaseDir is the release check's own folder, all of the state folder its unit may write
func (f Files) ReleaseDir() string {
	return filepath.Join(f.Dir, ReleaseFolder)
}

// FCRelease reads fc-release.json, a missing file an error that is fs.ErrNotExist
func (f Files) FCRelease() (Release, error) {
	return ReadRelease(filepath.Join(f.ReleaseDir(), ReleaseFile))
}

// FCShipped reads fc-shipped, cleaned, an error unless it holds one version
func (f Files) FCShipped() (string, error) {
	return readVersion(filepath.Join(f.Dir, ShippedFile))
}

// SecurityFC is the version fc-security marked once fc-shipped reaches it, empty for none
func (f Files) SecurityFC() (string, error) {
	mark, err := readVersion(filepath.Join(f.Dir, SecurityFile))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	// a mark with no readable shipped version is an error, which the core counts as pending
	shipped, err := f.FCShipped()
	if err != nil {
		return "", err
	}
	if CompareVersions(shipped, mark) < 0 {
		return "", nil
	}
	return mark, nil
}

// MarkSecurity records v as a security release, which bugnet-hostctl fc-security writes
func (f Files) MarkSecurity(v string) error {
	clean := CleanVersion(v)
	if !IsVersion(clean) {
		return fmt.Errorf("%q is not a Firecracker version such as 1.18.1", v)
	}
	return replace(f.Dir, SecurityFile, []byte(clean+"\n"))
}

// WriteRelease writes fc-release.json whole in its folder, by temp file and rename (R39, R53)
func (f Files) WriteRelease(r Release) error {
	if !IsVersion(CleanVersion(r.Latest)) || r.SeenAt.IsZero() {
		return fmt.Errorf("a release needs a version and a time, not %q at %v", r.Latest,
			r.SeenAt)
	}
	r.SeenAt = r.SeenAt.UTC().Truncate(time.Second)
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return replace(f.ReleaseDir(), ReleaseFile, append(b, '\n'))
}

// readVersion reads a file of one version, cleaned, never through a link
func readVersion(path string) (string, error) {
	b, err := readSmall(path, maxVersionBytes)
	if err != nil {
		return "", err
	}
	v := CleanVersion(string(b))
	if !IsVersion(v) {
		return "", fmt.Errorf("%s holds %q, not a Firecracker version such as 1.18.1", path,
			string(b))
	}
	return v, nil
}

// replace puts b at dir/name through a fsynced temp file and a rename, a link there replaced
func replace(dir, name string, b []byte) error {
	tmp, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return err
	}
	dropTemps(dir, name, tmp)
	_, err = tmp.Write(b)
	if err == nil {
		err = tmp.Chmod(0o644)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), filepath.Join(dir, name))
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// dropTemps removes the temp files of name an earlier write left, older than mine by tempAge
func dropTemps(dir, name string, mine *os.File) {
	st, err := mine.Stat()
	if err != nil {
		return
	}
	left, err := filepath.Glob(filepath.Join(dir, "."+name+".tmp-*"))
	if err != nil {
		return
	}
	for _, p := range left {
		// the age is read against my temp's own time, so the package reads no clock
		fi, err := os.Lstat(p)
		if err == nil && p != mine.Name() && fi.Mode().IsRegular() &&
			st.ModTime().Sub(fi.ModTime()) > tempAge {
			_ = os.Remove(p)
		}
	}
}

// Saved is the window's announced time and the boot it was announced in
type Saved struct {
	BootID  string    `json:"boot_id"`
	DrainBy time.Time `json:"drain_by"`
}

// maxSavedBytes bounds window.json, which holds one short object
const maxSavedBytes = 4 << 10

// SavedAt keeps the window's announced time at Path across a restart of the core
type SavedAt struct {
	Path string
}

// HostSaved is the self host's own window.json
func HostSaved() SavedAt {
	return SavedAt{Path: SavedFile}
}

// Cordons are the cordons only an uncordon clears, the operator's reason and the escapes seen
type Cordons struct {
	Operator string   `json:"operator,omitempty"`
	Escape   bool     `json:"escape,omitempty"`
	Escapes  []string `json:"escapes,omitempty"`
}

// CordonsName is the cordons' file in the state folder, on disk so a boot keeps them (R69)
const CordonsName = "cordons.json"

// maxCordonsBytes bounds cordons.json, the escapes in it cut to the newest few
const maxCordonsBytes = 64 << 10

// CordonsAt keeps the cordons at Path across a restart of the core and a reboot of the host
type CordonsAt struct {
	Path string
}

// LoadCordons reads the saved cordons, a missing file none and no error
func (s CordonsAt) LoadCordons() (Cordons, error) {
	b, err := readSmall(s.Path, maxCordonsBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return Cordons{}, nil
	}
	if err != nil {
		return Cordons{}, err
	}
	var v Cordons
	if err := json.Unmarshal(b, &v); err != nil {
		return Cordons{}, fmt.Errorf("parse %s: %w", s.Path, err)
	}
	return v, nil
}

// SaveCordons writes the cordons whole, by temp file and rename
func (s CordonsAt) SaveCordons(v Cordons) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return replace(filepath.Dir(s.Path), filepath.Base(s.Path), append(b, '\n'))
}

// LoadWindow reads the saved window, a missing file the zero Saved and no error
func (s SavedAt) LoadWindow() (Saved, error) {
	b, err := readSmall(s.Path, maxSavedBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return Saved{}, nil
	}
	if err != nil {
		return Saved{}, err
	}
	var v Saved
	if err := json.Unmarshal(b, &v); err != nil {
		return Saved{}, fmt.Errorf("parse %s: %w", s.Path, err)
	}
	v.DrainBy = v.DrainBy.UTC()
	return v, nil
}

// SaveWindow writes the window whole, by temp file and rename as fcwatch writes its release
func (s SavedAt) SaveWindow(v Saved) error {
	v.DrainBy = v.DrainBy.UTC()
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return replace(filepath.Dir(s.Path), filepath.Base(s.Path), append(b, '\n'))
}
