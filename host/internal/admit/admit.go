// Package admit decides whether a new VM may start, on real memory use and CPU pressure (spec 3.10)
// It also orders reclaim's victims and checks a lifetime against the drain time
package admit

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

const mib = 1 << 20

// Reading is one look at the host's memory, in MiB, and its CPU pressure
type Reading struct {
	At time.Time
	// TotalMiB is MemTotal of /proc/meminfo
	TotalMiB int64
	// UsedMiB is the real use of every VM cgroup, lab VMs included, and of every helper (R5)
	UsedMiB int64
	// InFlightMiB holds the starting charges of creates admitted and not yet in a reading
	InFlightMiB int64
	// MemAvailableMiB is MemAvailable of /proc/meminfo
	MemAvailableMiB int64
	// TemplatesMiB is what the templates take on disk, holes left out, both versions in a rollout
	TemplatesMiB int64
	// CPUSomeAvg10 is the some avg10 of /proc/pressure/cpu, in percent
	CPUSomeAvg10 float64
}

// Budget is the memory sandboxes may use, the total less the host floor and the templates
func Budget(totalMiB, floorMiB, templatesMiB int64) int64 {
	return totalMiB - floorMiB - templatesMiB
}

// StartLine is the share of the budget past which no new VM starts
func StartLine(budget int64, percent int) int64 {
	return budget * int64(percent) / 100
}

// Free is MemAvailable less the template cache memory.min keeps, at most the budget (R26)
func Free(r Reading, a hostcfg.Admission) int64 {
	return r.MemAvailableMiB - min(max(r.TemplatesMiB, 0), a.TemplateBudgetMiB)
}

// Charge is a new VM's least count until it settles, and its template copy under 12.2 b
func Charge(a hostcfg.Admission, tplNonZeroMiB int64) int64 {
	if a.ShareTemplate {
		// an idle VM's balloon pause brings it near its template's non-zero size (LR Task 33)
		return max(a.StartChargeMiB, tplNonZeroMiB)
	}
	return a.StartChargeMiB + max(tplNonZeroMiB, 0)
}

// Gate admits new VMs and holds starts while CPU pressure stays high, safe for concurrent use
type Gate struct {
	cfg hostcfg.Admission

	mu sync.Mutex
	// last is the newest reading's time, an older reading is ignored
	last time.Time
	// busy is true while every reading since busySince was over cpu_busy_percent
	busy      bool
	busySince time.Time
	held      bool
}

// NewGate makes a gate on the admission settings, with starts open
func NewGate(a hostcfg.Admission) *Gate {
	return &Gate{cfg: a}
}

// Observe feeds the CPU hold one reading, which the core takes for every reading it makes
func (g *Gate) Observe(r Reading) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r.At.Before(g.last) {
		return
	}
	g.last = r.At
	switch {
	case r.CPUSomeAvg10 > g.cfg.CPUBusyPercent:
		if !g.busy {
			g.busy, g.busySince = true, r.At
		}
		if r.At.Sub(g.busySince) >= g.cfg.CPUHold {
			g.held = true
		}
	case r.CPUSomeAvg10 < g.cfg.CPUClearPercent:
		g.busy, g.held = false, false
	case !g.held:
		// Pressure at or under busy ends a run toward a hold, while a hold waits for clear
		g.busy = false
	}
}

// CPUHeld is true from cpu_hold of pressure over busy until a reading under clear
func (g *Gate) CPUHeld() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.held
}

// Admit is true when a new VM of charge MiB fits r and the CPU hold is off, as quotes read it
func (g *Gate) Admit(r Reading, charge int64) bool {
	return !g.CPUHeld() && g.Fits(r, charge)
}

// Fits is true when a new VM of charge MiB fits r's memory, the CPU hold aside (spec 3.10 step 3)
// Real use plus the charges in flight plus charge stays under the start line
// MemAvailable less the charges in flight and charge stays above the host floor
func (g *Gate) Fits(r Reading, charge int64) bool {
	if charge < 0 || r.UsedMiB < 0 || r.InFlightMiB < 0 || r.TemplatesMiB < 0 {
		return false
	}
	line := StartLine(Budget(r.TotalMiB, g.cfg.HostFloorMiB, r.TemplatesMiB),
		g.cfg.StartLinePercent)
	if r.UsedMiB+r.InFlightMiB+charge >= line {
		return false
	}
	return Free(r, g.cfg)-r.InFlightMiB-charge > g.cfg.HostFloorMiB
}

// Victim is a VM memory reclaim may end
type Victim struct {
	ID, Deployment string
	CreatedAt      time.Time
}

// reclaimRank puts lab first and main, the only deployment with paid sandboxes, last
func reclaimRank(deployment string) int {
	switch deployment {
	case "lab":
		return 0
	case "dev":
		return 1
	case "main":
		return 3
	}
	return 2
}

// ReclaimOrder is the order reclaim ends VMs in, lab then dev then main, newest first in each
func ReclaimOrder(vs []Victim) []Victim {
	out := slices.Clone(vs)
	slices.SortFunc(out, func(a, b Victim) int {
		return cmp.Or(cmp.Compare(reclaimRank(a.Deployment), reclaimRank(b.Deployment)),
			b.CreatedAt.Compare(a.CreatedAt), strings.Compare(a.ID, b.ID))
	})
	return out
}

// FitsDrain is true when drainBy is zero or past, or now plus life does not pass it
func FitsDrain(now, drainBy time.Time, life time.Duration) bool {
	return drainBy.IsZero() || !drainBy.After(now) || !now.Add(life).After(drainBy)
}

// memStat holds the memory.stat lines real use reads, in bytes
type memStat struct {
	activeFile, inactiveFile, fileDirty, fileWriteback int64
}

func parseMemStat(raw []byte) (memStat, error) {
	var s memStat
	want := map[string]*int64{
		"active_file": &s.activeFile, "inactive_file": &s.inactiveFile,
		"file_dirty": &s.fileDirty, "file_writeback": &s.fileWriteback,
	}
	for line := range bytes.Lines(raw) {
		key, val, ok := strings.Cut(strings.TrimSpace(string(line)), " ")
		dst := want[key]
		if !ok || dst == nil {
			continue
		}
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil || n < 0 {
			return memStat{}, fmt.Errorf("memory.stat %s reads %q", key, val)
		}
		*dst = n
		delete(want, key)
	}
	for key := range want {
		return memStat{}, fmt.Errorf("memory.stat has no %s line", key)
	}
	return s, nil
}

// CgroupUse is one cgroup's real use in bytes, memory.current less its clean page cache (R5)
// A cgroup that is gone holds nothing and reads 0
func CgroupUse(dir string) (int64, error) {
	raw, gone, err := readCgroupFile(dir, "memory.current")
	if gone || err != nil {
		return 0, err
	}
	current, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || current < 0 {
		return 0, fmt.Errorf("%s/memory.current reads %q", dir, bytes.TrimSpace(raw))
	}
	raw, gone, err = readCgroupFile(dir, "memory.stat")
	if gone || err != nil {
		return 0, err
	}
	s, err := parseMemStat(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", dir, err)
	}
	return max(current-s.activeFile-s.inactiveFile+s.fileDirty+s.fileWriteback, 0), nil
}

// readFile reads a cgroup file, a variable so a test can answer ENODEV
var readFile = os.ReadFile

// readCgroupFile reads one file of a cgroup, gone once the cgroup is, ENODEV included (R26)
func readCgroupFile(dir, name string) (raw []byte, gone bool, err error) {
	raw, err = readFile(filepath.Join(dir, name))
	if errors.Is(err, syscall.ENODEV) {
		return nil, true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		if _, serr := os.Stat(dir); errors.Is(serr, fs.ErrNotExist) {
			return nil, true, nil
		}
	}
	return raw, false, err
}

// UsedMiB sums the real use of cgroups that do not nest, rounded up to a MiB
func UsedMiB(dirs []string) (int64, error) {
	var total int64
	for _, d := range dirs {
		use, err := CgroupUse(d)
		if err != nil {
			return 0, err
		}
		total += use
	}
	return ceilMiB(total), nil
}

// TemplatesMiB is the disk MiB of the files under dir, holes, links and dot names not counted
func TemplatesMiB(dir string) (int64, error) {
	fi, err := os.Lstat(dir)
	if err != nil {
		return 0, err
	}
	// a root that is no real folder, such as a link to one, fails closed (R26)
	if !fi.IsDir() {
		return 0, fmt.Errorf("templates root %s is not a folder", dir)
	}
	var total int64
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path != dir && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if path != dir && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("%s has no block count", path)
		}
		total += int64(st.Blocks) * 512
		return nil
	})
	if err != nil {
		return 0, err
	}
	return ceilMiB(total), nil
}

func ceilMiB(b int64) int64 {
	return (b + mib - 1) / mib
}

// readHost makes a reading from /proc/meminfo and /proc/pressure/cpu as read at at
func readHost(meminfo, pressure []byte, at time.Time) (Reading, error) {
	total, err := meminfoMiB(meminfo, "MemTotal")
	if err != nil {
		return Reading{}, err
	}
	avail, err := meminfoMiB(meminfo, "MemAvailable")
	if err != nil {
		return Reading{}, err
	}
	avg10, err := someAvg10(pressure)
	if err != nil {
		return Reading{}, err
	}
	return Reading{At: at, TotalMiB: total, MemAvailableMiB: avail, CPUSomeAvg10: avg10}, nil
}

// meminfoMiB reads one kB line of /proc/meminfo, rounded down to a MiB
func meminfoMiB(raw []byte, key string) (int64, error) {
	for line := range bytes.Lines(raw) {
		name, rest, ok := strings.Cut(string(line), ":")
		if !ok || name != key {
			continue
		}
		f := strings.Fields(rest)
		if len(f) != 2 || f[1] != "kB" {
			return 0, fmt.Errorf("/proc/meminfo %s reads %q", key, strings.TrimSpace(rest))
		}
		kb, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil || kb < 0 {
			return 0, fmt.Errorf("/proc/meminfo %s reads %q", key, strings.TrimSpace(rest))
		}
		return kb / 1024, nil
	}
	return 0, fmt.Errorf("/proc/meminfo has no %s line", key)
}

// someAvg10 reads avg10 of the some line of /proc/pressure/cpu
func someAvg10(raw []byte) (float64, error) {
	for line := range bytes.Lines(raw) {
		f := strings.Fields(string(line))
		if len(f) == 0 || f[0] != "some" {
			continue
		}
		for _, kv := range f[1:] {
			v, ok := strings.CutPrefix(kv, "avg10=")
			if !ok {
				continue
			}
			p, err := strconv.ParseFloat(v, 64)
			if err != nil || math.IsNaN(p) || p < 0 || p > 100 {
				return 0, fmt.Errorf("/proc/pressure/cpu some avg10 reads %q", v)
			}
			return p, nil
		}
		return 0, errors.New("/proc/pressure/cpu some line has no avg10")
	}
	return 0, errors.New("/proc/pressure/cpu has no some line")
}
