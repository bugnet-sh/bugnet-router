// Package disk keeps the VMs' disks as dm-thin volumes over a read-only base image (spec 3.6)
// The pool table and the thin id allocator live in <state>/thin.json, written as a record is
package disk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
)

// The production pool, on sdb, its state beside the VM records
const (
	DefaultStateDir = "/var/lib/bugnet-host"
	DefaultName     = "bugnet-thin"
	StateFile       = "thin.json"
)

// MaxID is the largest thin id, dm-thin ids are 24 bits and 0 stays unused as a record's no disk
const MaxID = 1<<24 - 1

// PreReadKind names the bugnet-host process kind that runs PreReadMain
const PreReadKind = "preread"

const (
	sector = 512
	// blockSectors is the pool's data block, 64 KiB, the least dm-thin allows
	blockSectors = 128
	// zeroSectors is what Init zeroes at the head of the metadata device, so dm-thin formats it
	zeroSectors = 8
	// metadata from 2 MiB to dm-thin's 16 GiB ceiling, and data of at least 64 MiB
	minMetaSectors = 4096
	maxMetaSectors = 16 << 21
	minDataSectors = 64 << 11
	maxStateBytes  = 64 << 20
	// a volume of at most 16 TiB
	maxSizeGiB = 16 << 10
)

// The answers of device-mapper the pool acts on
var (
	errExists   = errors.New("already exists")
	errNoData   = errors.New("no such thin id")
	errNoDevice = errors.New("no such device")
)

// ErrBusy is a volume still open, whose Delete a teardown retries once its VMM has gone
var ErrBusy = errors.New("device busy")

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Health is the pool's status line and the I/O error count of the disks under it (spec 3.9)
type Health struct {
	Failed, ReadOnly, OutOfData, OutOfMeta, NeedsCheck bool
	DataPct, MetaPct                                   float64
	// IOErrors sums ioerr_cnt, which also counts each SMART query, so only its growth means much
	IOErrors int64
}

// ParseStatus reads one line of dmsetup status for a thin-pool target
func ParseStatus(line string) (Health, error) {
	f := strings.Fields(line)
	if len(f) < 4 || f[2] != "thin-pool" {
		return Health{}, fmt.Errorf("disk: %q is not a thin-pool status", line)
	}
	if f[3] == "Fail" || f[3] == "Error" {
		return Health{Failed: true}, nil
	}
	if len(f) < 8 {
		return Health{}, fmt.Errorf("disk: thin-pool status %q is cut short", line)
	}
	mu, mt, err := ratio(f[4])
	if err != nil {
		return Health{}, err
	}
	du, dt, err := ratio(f[5])
	if err != nil {
		return Health{}, err
	}
	// the used metadata dm-thin prints includes its reserve, so full is out of metadata space
	h := Health{MetaPct: float64(mu) * 100 / float64(mt), DataPct: float64(du) * 100 / float64(dt),
		OutOfMeta: mu >= mt, OutOfData: du >= dt}
	switch f[7] {
	case "rw":
	case "ro":
		h.ReadOnly = true
	case "out_of_data_space":
		h.OutOfData = true
	default:
		return Health{}, fmt.Errorf("disk: thin-pool mode %q in %q", f[7], line)
	}
	h.NeedsCheck = slices.Contains(f[8:], "needs_check")
	return h, nil
}

// ratio reads used/total block counts, total above zero
func ratio(s string) (int64, int64, error) {
	a, b, ok := strings.Cut(s, "/")
	used, err1 := strconv.ParseInt(a, 10, 64)
	total, err2 := strconv.ParseInt(b, 10, 64)
	if !ok || err1 != nil || err2 != nil || used < 0 || total <= 0 {
		return 0, 0, fmt.Errorf("disk: %q is not used/total blocks", s)
	}
	return used, total, nil
}

// parseCount reads a sysfs counter, ioerr_cnt prints hex with a 0x
func parseCount(s string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 0, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("disk: %q is not a count", strings.TrimSpace(s))
	}
	return n, nil
}

// dmOps is what the pool asks of device-mapper, the loop driver and sysfs, a fake in unit tests
type dmOps interface {
	// create makes a device from one table line and resumes it
	create(name, table string) error
	// remove removes a device, one that is not there is no error, an open one is ErrBusy
	remove(name string) error
	// message sends a pool message, errExists or errNoData when dm-thin answers so
	message(pool, msg string) error
	suspend(name string) error
	resume(name string) error
	exists(name string) (bool, error)
	table(name string) (string, error)
	status(name string) (string, error)
	// sectors reads a block device's size in 512-byte sectors
	sectors(dev string) (int64, error)
	// devNumber reads a block device's major and minor numbers as a live table prints them
	devNumber(dev string) (string, error)
	// findLoop names a read-only loop device over base, "" when there is none
	findLoop(base string) (string, error)
	attachLoop(base string) (string, error)
	detachLoop(dev string) error
	// loopBacking reads a loop device's backing file and whether it is read-only
	loopBacking(dev string) (string, bool, error)
	// ioErrors sums ioerr_cnt over the whole disks the devices sit on
	ioErrors(devs ...string) (int64, error)
	// checkBlank fails unless dev is a block device nobody holds and blkid finds nothing on
	checkBlank(dev string) error
	// zeroHead writes zeros over the first zeroSectors of dev
	zeroHead(dev string) error
	// discard drops dev's page cache, dirty pages unwritten, and unmaps its first sectors
	discard(dev string, sectors int64) error
}

// state is thin.json, the pool table and every thin id that may exist in the pool's metadata
type state struct {
	Name         string             `json:"name"`
	MetaDev      string             `json:"meta_dev"`
	DataDev      string             `json:"data_dev"`
	MetaSectors  int64              `json:"meta_sectors"`
	DataSectors  int64              `json:"data_sectors"`
	BlockSectors int64              `json:"block_sectors"`
	LowWater     int64              `json:"low_water"`
	Next         uint32             `json:"next"`
	Volumes      map[uint32]*volume `json:"volumes"`
}

// volume is one thin id, Origin the base file under it, Deleting while its delete is pending
type volume struct {
	Sectors  int64  `json:"sectors"`
	Origin   string `json:"origin,omitempty"`
	Deleting bool   `json:"deleting,omitempty"`
}

// Volume is one thin volume the pool knows, as Volumes lists it
type Volume struct {
	ID       uint32
	Sectors  int64
	Origin   string
	Deleting bool
}

// poolTable is the thin-pool line, block zeroing on, writes fail at once when data runs out
func (s *state) poolTable() string {
	return fmt.Sprintf("0 %d thin-pool %s %s %d %d 2 error_if_no_space no_discard_passdown",
		s.DataSectors/s.BlockSectors*s.BlockSectors, s.MetaDev, s.DataDev, s.BlockSectors,
		s.LowWater)
}

// alloc takes the next id the cursor reaches that no volume holds, live or pending
func (s *state) alloc() (uint32, error) {
	for range MaxID {
		id := s.Next
		s.Next = s.Next%MaxID + 1
		if _, used := s.Volumes[id]; !used {
			return id, nil
		}
	}
	return 0, errors.New("disk: every thin id is in use")
}

func (s *state) check() error {
	switch {
	case !nameRE.MatchString(s.Name):
		return fmt.Errorf("pool name %q", s.Name)
	case !devPath(s.MetaDev) || !devPath(s.DataDev) || s.MetaDev == s.DataDev:
		return fmt.Errorf("devices %q and %q", s.MetaDev, s.DataDev)
	case s.MetaSectors < minMetaSectors || s.MetaSectors > maxMetaSectors:
		return fmt.Errorf("metadata of %d sectors", s.MetaSectors)
	case s.BlockSectors != blockSectors:
		return fmt.Errorf("blocks of %d sectors", s.BlockSectors)
	case s.DataSectors < minDataSectors:
		return fmt.Errorf("data of %d sectors", s.DataSectors)
	case s.LowWater < 1 || s.LowWater > s.DataSectors/s.BlockSectors:
		return fmt.Errorf("low water mark %d", s.LowWater)
	case s.Next < 1 || s.Next > MaxID:
		return fmt.Errorf("next id %d", s.Next)
	case s.Volumes == nil:
		return errors.New("no volumes")
	}
	for id, v := range s.Volumes {
		if id < 1 || id > MaxID || v == nil || v.Sectors <= 0 ||
			(v.Origin != "" && !cleanAbs(v.Origin)) {
			return fmt.Errorf("volume %d", id)
		}
	}
	return nil
}

func cleanAbs(p string) bool {
	return filepath.IsAbs(p) && filepath.Clean(p) == p
}

func devPath(p string) bool {
	return cleanAbs(p) && strings.HasPrefix(p, "/dev/")
}

func loadState(dir string) (state, error) {
	path := filepath.Join(dir, StateFile)
	f, err := os.Open(path)
	if err != nil {
		return state{}, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return state{}, err
	}
	if len(raw) > maxStateBytes {
		return state{}, fmt.Errorf("disk: %s is larger than 64 MiB", path)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var s state
	if err := dec.Decode(&s); err != nil {
		return state{}, fmt.Errorf("disk: %s: %w", path, err)
	}
	if dec.More() {
		return state{}, fmt.Errorf("disk: %s holds more than one value", path)
	}
	if err := s.check(); err != nil {
		return state{}, fmt.Errorf("disk: %s: %w", path, err)
	}
	return s, nil
}

// saveState writes thin.json whole, temp file, fsync, rename, fsync of the folder
func saveState(dir string, s *state) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+StateFile+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(append(b, '\n'))
	if err == nil {
		err = f.Chmod(0o600)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, filepath.Join(dir, StateFile))
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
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

// Pool is one dm-thin pool, its volumes and the base files they read through
type Pool struct {
	// PreRead reads a base file into the page cache from the cache cgroup, AttachOrigin needs it
	PreRead func(path string) error

	dir string
	ops dmOps
	mu  sync.Mutex
	st  state
}

// Init makes the production pool over two blank devices, bugnet-hostctl pool init, once
func Init(metaDev, dataDev string) error {
	return InitAt(DefaultStateDir, DefaultName, metaDev, dataDev)
}

// InitAt makes a pool named name with its thin.json in stateDir, the devices must keep their names
func InitAt(stateDir, name, metaDev, dataDev string) error {
	return initWith(systemDM(), stateDir, name, metaDev, dataDev)
}

func initWith(ops dmOps, dir, name, metaDev, dataDev string) error {
	path := filepath.Join(dir, StateFile)
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("disk: %s exists, the pool is made already", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if !nameRE.MatchString(name) {
		return fmt.Errorf("disk: pool name %q", name)
	}
	if !devPath(metaDev) || !devPath(dataDev) || metaDev == dataDev {
		return fmt.Errorf("disk: a pool needs two devices under /dev, not %q and %q", metaDev,
			dataDev)
	}
	if ok, err := ops.exists(name); err != nil {
		return err
	} else if ok {
		return fmt.Errorf("disk: a device named %s is active already", name)
	}
	s := state{Name: name, MetaDev: metaDev, DataDev: dataDev, BlockSectors: blockSectors, Next: 1,
		Volumes: map[uint32]*volume{}}
	for _, d := range []struct {
		dev string
		n   *int64
	}{{metaDev, &s.MetaSectors}, {dataDev, &s.DataSectors}} {
		if err := ops.checkBlank(d.dev); err != nil {
			return err
		}
		n, err := ops.sectors(d.dev)
		if err != nil {
			return err
		}
		*d.n = n
	}
	// the event at the low water mark comes at 80% data use, the line /monitor shows (spec 3.6)
	s.LowWater = max(1, s.DataSectors/s.BlockSectors/5)
	if err := s.check(); err != nil {
		return fmt.Errorf("disk: %w", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := ops.zeroHead(metaDev); err != nil {
		return err
	}
	if err := ops.create(name, s.poolTable()); err != nil {
		return err
	}
	if err := saveState(dir, &s); err != nil {
		return errors.Join(err, ops.remove(name))
	}
	return nil
}

// Open activates the pool of stateDir after a reboot, or takes the live one after a restart
func Open(stateDir string) (*Pool, error) {
	return openWith(systemDM(), stateDir)
}

func openWith(ops dmOps, dir string) (*Pool, error) {
	s, err := loadState(dir)
	if err != nil {
		return nil, err
	}
	// a temp file a crash left mid-write, thin.json itself is always whole
	left, err := filepath.Glob(filepath.Join(dir, "."+StateFile+".*"))
	if err != nil {
		return nil, err
	}
	for _, f := range left {
		if err := os.Remove(f); err != nil {
			return nil, err
		}
	}
	for dev, want := range map[string]int64{s.MetaDev: s.MetaSectors, s.DataDev: s.DataSectors} {
		n, err := ops.sectors(dev)
		if err != nil {
			return nil, err
		}
		if n != want {
			return nil, fmt.Errorf("disk: %s holds %d sectors, the pool was made on %d", dev, n,
				want)
		}
	}
	live, err := ops.exists(s.Name)
	if err != nil {
		return nil, err
	}
	if live {
		err = checkLive(ops, &s)
	} else {
		err = ops.create(s.Name, s.poolTable())
	}
	if err != nil {
		return nil, err
	}
	return &Pool{dir: dir, ops: ops, st: s}, nil
}

// checkLive fails unless the active pool of that name runs over the recorded devices, zeroing
func checkLive(ops dmOps, s *state) error {
	t, err := ops.table(s.Name)
	if err != nil {
		return err
	}
	f := strings.Fields(t)
	if len(f) < 6 || f[2] != "thin-pool" || f[5] != strconv.FormatInt(s.BlockSectors, 10) ||
		slices.Contains(f, "skip_block_zeroing") {
		return fmt.Errorf("disk: the live %s is not this pool: %q", s.Name, t)
	}
	for i, dev := range []string{s.MetaDev, s.DataDev} {
		n, err := ops.devNumber(dev)
		if err != nil {
			return err
		}
		if f[3+i] != n {
			return fmt.Errorf("disk: the live %s runs over %s, not %s (%s)", s.Name, f[3+i], dev, n)
		}
	}
	return nil
}

// Dir is the folder that holds the pool's thin.json
func (p *Pool) Dir() string {
	return p.dir
}

func (p *Pool) devName(id uint32) string {
	return p.st.Name + "-" + strconv.FormatUint(uint64(id), 10)
}

// Dev is the device node of a volume while it is active
func (p *Pool) Dev(id uint32) string {
	return "/dev/mapper/" + p.devName(id)
}

// thinTable is a volume's line, a snapshot names the same external origin as its source
func (p *Pool) thinTable(id uint32, v *volume, origin string) string {
	t := fmt.Sprintf("0 %d thin /dev/mapper/%s %d", v.Sectors, p.st.Name, id)
	if origin != "" {
		t += " " + origin
	}
	return t
}

// AttachOrigin attaches a base file as a read-only loop device and pre-reads it (R13)
func (p *Pool) AttachOrigin(baseFile string) (string, error) {
	if p.PreRead == nil {
		return "", errors.New("disk: no pre-read is set, the base would be cached by its first VM")
	}
	base, err := baseOf(baseFile)
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	dev, err := p.ops.findLoop(base)
	if err == nil && dev == "" {
		dev, err = p.ops.attachLoop(base)
	}
	if err == nil {
		err = p.checkOrigin(dev, base)
	}
	p.mu.Unlock()
	if err != nil {
		return "", err
	}
	// outside the lock, a pre-read of a base takes seconds on a spinning disk
	if err := p.PreRead(base); err != nil {
		return "", err
	}
	return dev, nil
}

// baseOf checks a base file and names it as the loop driver will, every link resolved
func baseOf(path string) (string, error) {
	if !cleanAbs(path) {
		return "", fmt.Errorf("disk: base %q is not a clean absolute path", path)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	fi, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() || fi.Size() == 0 || fi.Size()%sector != 0 {
		return "", fmt.Errorf("disk: base %s is not a regular file of whole sectors", resolved)
	}
	return resolved, nil
}

// checkOrigin fails unless dev is a read-only loop device over base
func (p *Pool) checkOrigin(dev, base string) error {
	got, ro, err := p.ops.loopBacking(dev)
	if err != nil {
		return err
	}
	if got != base || !ro {
		return fmt.Errorf("disk: %s is over %q read-only %v, not over %s read-only", dev, got, ro,
			base)
	}
	return nil
}

// DetachOrigin detaches a base's loop device once no volume reads through it
func (p *Pool) DetachOrigin(baseFile string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, v := range p.st.Volumes {
		if v.Origin == baseFile {
			return fmt.Errorf("disk: volume %d still reads %s", id, baseFile)
		}
	}
	dev, err := p.ops.findLoop(baseFile)
	if err != nil || dev == "" {
		return err
	}
	return p.ops.detachLoop(dev)
}

// Origins lists the base files the pool's volumes read through, each to attach after a reboot
func (p *Pool) Origins() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, v := range p.st.Volumes {
		if v.Origin != "" && !slices.Contains(out, v.Origin) {
			out = append(out, v.Origin)
		}
	}
	slices.Sort(out)
	return out
}

// Volumes lists every thin id the pool may hold, in id order, pending deletes included
func (p *Pool) Volumes() []Volume {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []Volume
	for _, id := range slices.Sorted(maps.Keys(p.st.Volumes)) {
		v := p.st.Volumes[id]
		out = append(out, Volume{ID: id, Sectors: v.Sectors, Origin: v.Origin,
			Deleting: v.Deleting})
	}
	return out
}

// NewFromOrigin makes a volume of sizeGiB over a base AttachOrigin attached, reads past it are zero
func (p *Pool) NewFromOrigin(sizeGiB int, originDev string) (uint32, string, error) {
	if sizeGiB < 1 || sizeGiB > maxSizeGiB {
		return 0, "", fmt.Errorf("disk: a volume of %d GiB", sizeGiB)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	base, _, err := p.ops.loopBacking(originDev)
	if err != nil {
		return 0, "", err
	}
	if !cleanAbs(base) {
		return 0, "", fmt.Errorf("disk: %s is over %q", originDev, base)
	}
	if dev, err := p.ops.findLoop(base); err != nil {
		return 0, "", err
	} else if dev != originDev {
		return 0, "", fmt.Errorf("disk: %s is not the read-only loop device over %s", originDev,
			base)
	}
	v := &volume{Sectors: int64(sizeGiB) << 21, Origin: base}
	return p.newVolume(v, func(id uint32) error {
		return p.ops.message(p.st.Name, fmt.Sprintf("create_thin %d", id))
	})
}

// Snapshot makes a volume that shares every block of srcID, suspending srcID while it is active
func (p *Pool) Snapshot(srcID uint32) (uint32, string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	src, ok := p.st.Volumes[srcID]
	if !ok || src.Deleting {
		return 0, "", fmt.Errorf("disk: no volume %d to snapshot", srcID)
	}
	v := &volume{Sectors: src.Sectors, Origin: src.Origin}
	return p.newVolume(v, func(id uint32) error {
		msg := fmt.Sprintf("create_snap %d %d", id, srcID)
		live, err := p.ops.exists(p.devName(srcID))
		if err != nil {
			return err
		}
		if !live {
			return p.ops.message(p.st.Name, msg)
		}
		if err := p.ops.suspend(p.devName(srcID)); err != nil {
			return errors.Join(err, p.ops.resume(p.devName(srcID)))
		}
		return errors.Join(p.ops.message(p.st.Name, msg), p.ops.resume(p.devName(srcID)))
	})
}

// newVolume records a new id before the pool holds it, then makes it, and deletes it on failure
func (p *Pool) newVolume(v *volume, mk func(id uint32) error) (uint32, string, error) {
	origin := ""
	if v.Origin != "" {
		var err error
		if origin, err = p.ops.findLoop(v.Origin); err != nil {
			return 0, "", err
		}
		if origin == "" {
			return 0, "", fmt.Errorf("disk: the base %s is not attached, AttachOrigin first",
				v.Origin)
		}
	}
	id, err := p.st.alloc()
	if err != nil {
		return 0, "", err
	}
	p.st.Volumes[id] = v
	if err := saveState(p.dir, &p.st); err != nil {
		delete(p.st.Volumes, id)
		return 0, "", err
	}
	err = mk(id)
	if err == nil {
		err = p.ops.create(p.devName(id), p.thinTable(id, v, origin))
	}
	if err != nil {
		return 0, "", errors.Join(fmt.Errorf("disk: volume %d: %w", id, err), p.deleteLocked(id))
	}
	return id, p.Dev(id), nil
}

// Delete removes a volume's device and its blocks, a failed delete stays pending and its id held
func (p *Pool) Delete(id uint32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.deleteLocked(id)
}

func (p *Pool) deleteLocked(id uint32) error {
	v, ok := p.st.Volumes[id]
	if !ok {
		return nil
	}
	if !v.Deleting {
		v.Deleting = true
		if err := saveState(p.dir, &p.st); err != nil {
			v.Deleting = false
			return err
		}
	}
	if err := p.ops.remove(p.devName(id)); err != nil {
		return fmt.Errorf("disk: volume %d stays pending: %w", id, err)
	}
	err := p.ops.message(p.st.Name, fmt.Sprintf("delete %d", id))
	if err != nil && !errors.Is(err, errNoData) {
		return fmt.Errorf("disk: volume %d stays pending: %w", id, err)
	}
	delete(p.st.Volumes, id)
	return saveState(p.dir, &p.st)
}

// Discard drops an active volume's blocks and its unwritten pages, for a volume about to go
func (p *Pool) Discard(id uint32) error {
	p.mu.Lock()
	v, ok := p.st.Volumes[id]
	var sectors int64
	if ok {
		sectors = v.Sectors
	}
	p.mu.Unlock()
	if !ok {
		return nil
	}
	live, err := p.ops.exists(p.devName(id))
	if err != nil || !live {
		return err
	}
	return p.ops.discard(p.Dev(id), sectors)
}

// Deactivate removes a volume's device and keeps its blocks, as for a template once it is built
func (p *Pool) Deactivate(id uint32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.st.Volumes[id]; !ok {
		return fmt.Errorf("disk: no volume %d", id)
	}
	return p.ops.remove(p.devName(id))
}

// Health reads the pool's status and the I/O errors of the disks under it
func (p *Pool) Health() (Health, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	line, err := p.ops.status(p.st.Name)
	if err != nil {
		return Health{}, err
	}
	h, err := ParseStatus(line)
	if err != nil {
		return Health{}, err
	}
	h.IOErrors, err = p.ops.ioErrors(p.st.MetaDev, p.st.DataDev)
	return h, err
}

// preReadWait bounds one pre-read, a stalled read never holding AttachOrigin for good (R28)
var preReadWait = 10 * time.Minute

// CachePreRead runs exe's preread kind inside g for each base, so g holds its page cache (R13)
func CachePreRead(g *cgroup.Group, exe string) func(string) error {
	return func(path string) error {
		if !filepath.IsAbs(exe) {
			return fmt.Errorf("disk: pre-read helper %q is not an absolute path", exe)
		}
		ctx, cancel := context.WithTimeout(context.Background(), preReadWait)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, PreReadKind, path)
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		cmd.Env = []string{}
		if err := g.Run(cmd); err != nil {
			if ctx.Err() != nil {
				err = fmt.Errorf("%w after %v", ctx.Err(), preReadWait)
			}
			return fmt.Errorf("disk: pre-read of %s: %v: %s", path, err,
				strings.TrimSpace(out.String()))
		}
		return nil
	}
}

// blkidFound is what blkid -o export saw on a device, less its name and its partition entry
func blkidFound(out string) string {
	var found []string
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "DEVNAME=") || strings.HasPrefix(l, "PART_ENTRY_") {
			continue
		}
		found = append(found, l)
	}
	return strings.Join(found, " ")
}
