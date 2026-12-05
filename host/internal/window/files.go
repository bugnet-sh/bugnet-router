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
	// StateDir is the daemon's root-owned state folder, which holds the three files below
	StateDir = "/var/lib/bugnet-host"
	// RebootFlag is the file the package manager writes while a reboot is required
	RebootFlag = "/run/reboot-required"
	// ReleaseFile is the newest Firecracker release fcwatch saw
	ReleaseFile = "fc-release.json"
	// ShippedFile is the Firecracker version ship-host.sh shipped last
	ShippedFile = "fc-shipped"
	// SecurityFile is the version bugnet-hostctl fc-security marked a security release
	SecurityFile = "fc-security"
)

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

// FCRelease reads fc-release.json, a missing file an error that is fs.ErrNotExist
func (f Files) FCRelease() (Release, error) {
	return ReadRelease(filepath.Join(f.Dir, ReleaseFile))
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

// WriteRelease writes fc-release.json whole, fcwatch's one write, by temp file and rename (R39)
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
	return replace(f.Dir, ReleaseFile, append(b, '\n'))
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
