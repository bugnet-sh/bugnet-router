// Package memory readies a template's memory in a jail by way S or way C (spec 3.4, R5)
// Both bind root-owned files read-only into the jail, way C first copies the data as the VM's
package memory

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// Way is how a VM's memory comes from its template, kept for the VM's life
type Way string

// Way S maps the template's own file, way C a private sparse copy of it (decision 12.2)
const (
	Shared  Way = "S"
	Private Way = "C"
)

// The files a template keeps in its folder, and the names they take at a jail's root
const (
	MemFile   = "mem"
	StateFile = "vmstate"
)

// CopyKind names the bugnet-host process kind that makes way C's copy in the VM's cgroup
const CopyKind = "memcopy"

// CopyPrefix starts the name a copy holds in its template folder only while it is bound
const CopyPrefix = ".copy-"

// Template is one template's folder on the root disk and its recorded non-zero size
type Template struct {
	ID, Dir      string
	NonZeroBytes int64
}

// Prepared is where a load finds its files in the jail and what the way adds to the start charge
type Prepared struct {
	MemPath, StatePath string
	// ChargeMiB is the copy's size under way C and 0 under way S
	ChargeMiB int64
	// Cleanup unmounts and removes both files from the jail, and does nothing a second time
	Cleanup func() error
}

// WayOf is the way [admission] share_template picks
func WayOf(share bool) Way {
	if share {
		return Shared
	}
	return Private
}

// Prepare readies t's memory at the root of jailDir by way w, way C's copy charged to vm
func Prepare(w Way, t Template, jailDir *os.File, vm *cgroup.Group) (Prepared, error) {
	if w != Shared && w != Private {
		return Prepared{}, fmt.Errorf("memory: way %q is neither S nor C", w)
	}
	if !filepath.IsAbs(t.Dir) || filepath.Clean(t.Dir) != t.Dir {
		return Prepared{}, fmt.Errorf("memory: template %s folder %q is not clean and absolute",
			t.ID, t.Dir)
	}
	if t.NonZeroBytes < 0 {
		return Prepared{}, fmt.Errorf("memory: template %s holds %d non-zero bytes", t.ID,
			t.NonZeroBytes)
	}
	if jailDir == nil {
		return Prepared{}, errors.New("memory: no jail")
	}
	if w == Private && vm == nil {
		return Prepared{}, errors.New("memory: way C charges its copy to the VM, none given")
	}
	return prepare(w, t, jailDir, vm)
}

// chargeMiB is way C's charge, the larger of the recorded and the copied size in whole MiB
func chargeMiB(w Way, nonZero, copied int64) int64 {
	if w != Private {
		return 0
	}
	return (max(nonZero, copied) + 1<<20 - 1) >> 20
}

// Sweep removes the copies a crash left named in a template folder, run before any Prepare
func Sweep(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		if !e.Type().IsRegular() || !strings.HasPrefix(e.Name(), CopyPrefix) {
			continue
		}
		err := os.Remove(filepath.Join(dir, e.Name()))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
