package templates

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-run/agentwire"

	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/envelope"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/memory"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// RecordFile is a template's record in its folder, beside its two snapshot files
const RecordFile = "template.json"

// runnerPath is the image's bugnet-run, whose SHA-256 the template records
const runnerPath = "/usr/local/lib/bugnet/bugnet-run"

// tmpCheck prints /tmp's mode and what it holds, which a template keeps 1777 and empty (R14)
const tmpCheck = "stat -c %a /tmp && ls -A /tmp"

// growArgv grows the guest's root filesystem to its disk, as spec 4.3 step 3 says
var growArgv = []string{"resize2fs", "/dev/vda"}

// itableArgv stops ext4 zeroing the grown inode tables, which each clone would redo (LR 3b)
var itableArgv = []string{"mount", "-o", "remount,noinit_itable", "/"}

// guestWait bounds each guest step of a build, a resize of 100 GiB among them
var guestWait = 5 * time.Minute

// Built is one template's record, what its build measured (spec 4.3 step 6)
type Built struct {
	Version      string    `json:"version"`
	Size         string    `json:"size"`
	VCPU         int       `json:"vcpu"`
	MemoryMiB    int       `json:"memory_mib"`
	DiskGiB      int       `json:"disk_gib"`
	KernelSHA256 string    `json:"kernel_sha256"`
	FCVersion    string    `json:"fc_version"`
	RunnerSHA256 string    `json:"runner_sha256"`
	MemBytes     int64     `json:"mem_bytes"`
	NonZeroBytes int64     `json:"non_zero_bytes"`
	Created      time.Time `json:"created"`
}

// record is a template's record on disk, the build's measures and the thin volume clones snapshot
type record struct {
	Built
	ThinID uint32 `json:"thin_id"`
}

// Listed is one template as bugnet-hostctl template list prints it, a JSON line each
type Listed struct {
	Built
	ThinID uint32 `json:"thin_id"`
	Ready  bool   `json:"ready"`
}

// Builder is a template build's slot, made by the core with its number, jail and cut network
type Builder interface {
	Jail() *os.File
	UID() int
	VMM() Booter
	Agent(ctx context.Context, req agentwire.Request,
		out func(envelope.Envelope) error) (envelope.End, error)
	// Disk makes the slot's root drive, the block device dev
	Disk(dev string) error
	// KVM runs the boot under the core's KVM lock and moves the boot's threads into the slot
	KVM(boot func() error) error
	// Close ends the builder's Firecracker and tears its slot down
	Close() error
}

// Builders is the core, which makes builder slots and knows which VMs use a version
type Builders interface {
	NewBuilder(ctx context.Context, size hostcfg.Size) (Builder, error)
	// Using counts the version's VMs, those that run or end and those in their create
	Using(version string) (vms, creating int)
	// DeleteVolume deletes a volume, retrying while its device is open, a sweep then retrying it
	DeleteVolume(id uint32) error
	// Recovered answers an error until recovery ended, whose orphan step deletes unnamed volumes
	Recovered() error
}

// Disks is the thin pool a template's disk lives in, disk.Pool in production
type Disks interface {
	AttachOrigin(baseFile string) (string, error)
	NewFromOrigin(sizeGiB int, originDev string) (uint32, string, error)
	Deactivate(id uint32) error
	DetachOrigin(baseFile string) error
}

// Deps holds the core's jail, slot, disk and VMM makers, the kernel path and both template dirs
type Deps struct {
	Cfg hostcfg.Config
	// Store keeps the templates folder on the root disk (R5)
	Store *Store
	// Images is the folder of the pulled bases, on the root disk too
	Images   string
	Kernel   string
	Disks    Disks
	Builders Builders
	// FCVersion is the Firecracker the core read at start, which every snapshot needs again
	FCVersion string
	Now       func() time.Time

	// snap is BootAndSnapshot unless a test sets it
	snap func(ctx context.Context, b Boot) (memory.Template, error)
}

func (d Deps) check() error {
	switch {
	case d.Store == nil || d.Disks == nil || d.Builders == nil:
		return errors.New("templates: a part of the deps is missing")
	case !filepath.IsAbs(d.Images) || !filepath.IsAbs(d.Kernel):
		return errors.New("templates: the images folder and the kernel need absolute paths")
	}
	return nil
}

// Build boots the size from the version's pulled base with no network and stores its template
func Build(ctx context.Context, d Deps, version, sizeName string) (_ Built, err error) {
	if err := d.check(); err != nil {
		return Built{}, err
	}
	if d.FCVersion == "" {
		// a snapshot loads only on the Firecracker that took it, so its record names it (4.3)
		return Built{}, errors.New("templates: the Firecracker version is unread")
	}
	if d.FCVersion != d.Store.fc {
		return Built{}, fmt.Errorf("templates: the build runs Firecracker %q, the store takes %q",
			d.FCVersion, d.Store.fc)
	}
	if !records.ValidImageVersion(version) {
		return Built{}, fmt.Errorf("templates: version %q is not like 2026.12.1", version)
	}
	size, ok := d.Cfg.SizeNamed(sizeName)
	if !ok {
		return Built{}, fmt.Errorf("templates: host.toml has no size %q", sizeName)
	}
	now, snap := d.Now, d.snap
	if now == nil {
		now = time.Now
	}
	if snap == nil {
		snap = BootAndSnapshot
	}
	rec, base, err := images.Read(d.Images, version)
	if err != nil {
		return Built{}, err
	}
	kernel, err := fileSHA256(d.Kernel)
	if err != nil {
		return Built{}, err
	}
	if kernel != rec.KernelSHA256 {
		return Built{}, fmt.Errorf("templates: the base of %s is for kernel %s, the host ships %s",
			version, rec.KernelSHA256, kernel)
	}
	// a sweep's orphan step would delete a volume no template names yet, so it runs first
	if err := d.Builders.Recovered(); err != nil {
		return Built{}, fmt.Errorf("templates: %w", err)
	}
	k := key{version, size.Name}
	if err := d.Store.begin(k); err != nil {
		return Built{}, err
	}
	defer d.Store.done(k)
	origin, err := d.Disks.AttachOrigin(base)
	if err != nil {
		return Built{}, fmt.Errorf("templates: attach the base of %s: %w", version, err)
	}
	thin, dev, err := d.Disks.NewFromOrigin(size.DiskGiB, origin)
	if err != nil {
		return Built{}, fmt.Errorf("templates: the volume of %s %s: %w", version, size.Name, err)
	}
	d.Store.building(k, thin)
	kept := false
	defer func() {
		if !kept {
			// a volume that stays busy is the core's to delete on its sweep, so none is left
			err = errors.Join(err, d.Builders.DeleteVolume(thin))
		}
	}()
	b, err := d.Builders.NewBuilder(ctx, size)
	if err != nil {
		return Built{}, fmt.Errorf("templates: a builder slot: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, b.Close())
		}
	}()
	if err := b.Disk(dev); err != nil {
		return Built{}, err
	}
	ready, err := os.MkdirTemp(d.Store.dir, ".ready-")
	if err != nil {
		return Built{}, err
	}
	defer func() {
		if !kept {
			err = errors.Join(err, os.RemoveAll(ready))
		}
	}()
	var runner string
	tpl, err := snap(ctx, Boot{ID: version + "/" + size.Name, Size: size, VMM: b.VMM(),
		Agent: b.Agent, Jail: b.Jail(), UID: b.UID(), Kernel: d.Kernel, Dir: ready,
		Stage: d.Store.dir, Locked: b.KVM,
		Prepare: func(ctx context.Context, a Agent) (err error) {
			runner, err = prepare(ctx, a)
			return err
		}})
	if err != nil {
		return Built{}, err
	}
	fi, err := os.Stat(filepath.Join(ready, memory.MemFile))
	if err != nil {
		return Built{}, err
	}
	built := Built{Version: version, Size: size.Name, VCPU: size.VCPU,
		MemoryMiB: size.MemoryMiB, DiskGiB: size.DiskGiB, KernelSHA256: kernel,
		FCVersion: d.FCVersion, RunnerSHA256: runner, MemBytes: fi.Size(),
		NonZeroBytes: tpl.NonZeroBytes, Created: now().UTC()}
	if err := writeRecord(filepath.Join(ready, RecordFile), record{built, thin}); err != nil {
		return Built{}, err
	}
	// the builder ends before its volume goes inactive, which flushes it for the clones
	closed = true
	if err := b.Close(); err != nil {
		return Built{}, err
	}
	if err := d.Disks.Deactivate(thin); err != nil {
		return Built{}, err
	}
	dst := filepath.Join(d.Store.dir, version, size.Name)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return Built{}, err
	}
	if err := os.Rename(ready, dst); err != nil {
		return Built{}, err
	}
	kept = true
	if err := syncDir(filepath.Dir(dst)); err != nil {
		return Built{}, err
	}
	return built, d.Store.add(record{built, thin})
}

// prepare runs the guest steps of spec 4.3 and R14, answering the image's runner SHA-256
func prepare(ctx context.Context, a Agent) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, guestWait)
	defer cancel()
	if err := run(ctx, a, growArgv...); err != nil {
		return "", fmt.Errorf("templates: grow the root filesystem: %w", err)
	}
	if err := run(ctx, a, itableArgv...); err != nil {
		return "", fmt.Errorf("templates: stop the inode table zeroing: %w", err)
	}
	out, err := output(ctx, a, "sha256sum", runnerPath)
	if err != nil {
		return "", fmt.Errorf("templates: the image's runner: %w", err)
	}
	runner, _, _ := strings.Cut(string(out), " ")
	if !hexRE.MatchString(runner) {
		return "", errors.New("templates: sha256sum printed no SHA-256 of the runner")
	}
	// the last guest step, so nothing of the build lands in /tmp after it (R14)
	out, err = output(ctx, a, "sh", "-c", tmpCheck)
	if err != nil {
		return "", fmt.Errorf("templates: read /tmp: %w", err)
	}
	if string(out) != "1777\n" {
		return "", fmt.Errorf("templates: /tmp must be 1777 and empty, it reads %q", out)
	}
	return runner, nil
}

var hexRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

// sizeRE is a size's folder name, as host.toml names sizes
var sizeRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

// Retire removes a version's templates once no create maps them and its base once no VM reads it
func Retire(d Deps, version string) error {
	if err := d.check(); err != nil {
		return err
	}
	if !records.ValidImageVersion(version) {
		return fmt.Errorf("templates: version %q is not like 2026.12.1", version)
	}
	// no create takes the version from here, and Using counts every create that took it before
	if err := d.Store.retiring(version, true); err != nil {
		return err
	}
	defer func() { _ = d.Store.retiring(version, false) }()
	vms, creating := d.Builders.Using(version)
	if creating > 0 {
		return fmt.Errorf("templates: %d creates of %s are under way, retire once they end",
			creating, version)
	}
	if d.Cfg.Admission.ShareTemplate && vms > 0 {
		return fmt.Errorf("templates: %d VMs of %s map its templates, which stay until they end",
			vms, version)
	}
	recs, err := d.Store.read(version)
	if err != nil {
		return err
	}
	for _, r := range recs {
		d.Store.drop(key{version, r.Size})
		// the record goes first, so a crash leaves a volume no record names, which recovery deletes
		if err := removeRecord(filepath.Join(d.Store.dir, version, r.Size)); err != nil {
			return err
		}
		if err := d.Builders.DeleteVolume(r.ThinID); err != nil {
			// no record names the volume now, so the core's sweep deletes it, never a lost id
			return fmt.Errorf("templates: the volume %d of %s %s stays, the core deletes it on "+
				"its sweep, retire again then: %w", r.ThinID, version, r.Size, err)
		}
	}
	// every size folder's files go, a crashed retire's too, a folder of way C copies kept
	if err := removeVersion(filepath.Join(d.Store.dir, version)); err != nil {
		return err
	}
	if vms > 0 {
		// a block no VM wrote still reads from the base, so it stays (spec 4.4)
		return fmt.Errorf("templates: the templates of %s are gone, its base stays until its %d "+
			"VMs end, retire again then", version, vms)
	}
	_, base, err := images.Read(d.Images, version)
	if errors.Is(err, fs.ErrNotExist) {
		// nothing pulled, or a folder missing its record or base, which no volume reads
		return images.Remove(d.Images, version)
	}
	if err != nil {
		return err
	}
	if err := d.Disks.DetachOrigin(base); err != nil {
		return err
	}
	return images.Remove(d.Images, version)
}

// removeRecord removes a template's record, after which no start reads the folder as a template
func removeRecord(dir string) error {
	if err := os.Remove(filepath.Join(dir, RecordFile)); err != nil && !errors.Is(err,
		fs.ErrNotExist) {
		return err
	}
	return syncDir(dir)
}

// removeTemplate removes a template's files, a way C copy bound in a jail keeping its folder
func removeTemplate(dir string) error {
	for _, name := range []string{RecordFile, memory.MemFile, memory.StateFile} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err,
			fs.ErrNotExist) {
			return err
		}
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return removeIfEmpty(dir)
}

// removeVersion removes the template files of each size folder, then every folder left empty
func removeVersion(vdir string) error {
	es, err := os.ReadDir(vdir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range es {
		if e.IsDir() && sizeRE.MatchString(e.Name()) {
			if err := removeTemplate(filepath.Join(vdir, e.Name())); err != nil {
				return err
			}
		}
	}
	return removeIfEmpty(vdir)
}

// removeIfEmpty removes a folder that holds nothing, leaving one that still holds something
func removeIfEmpty(dir string) error {
	es, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil || len(es) > 0 {
		return err
	}
	return os.Remove(dir)
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writeRecord(path string, r record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(append(b, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// maxRecord bounds a template record
const maxRecord = 16 << 10

// readRecord reads a template folder's record strictly, its version and size those of the folder
func readRecord(dir, version, size string) (record, error) {
	f, err := os.Open(filepath.Join(dir, RecordFile))
	if err != nil {
		return record{}, err
	}
	defer func() { _ = f.Close() }()
	var r record
	dec := json.NewDecoder(io.LimitReader(f, maxRecord))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return record{}, fmt.Errorf("templates: %s: %w", dir, err)
	}
	switch {
	case r.Version != version || r.Size != size:
		return record{}, fmt.Errorf("templates: %s holds the record of %s %s", dir, r.Version,
			r.Size)
	case r.ThinID == 0 || r.ThinID > disk.MaxID:
		return record{}, fmt.Errorf("templates: %s names thin volume %d", dir, r.ThinID)
	case r.NonZeroBytes < 0 || r.MemBytes <= 0:
		return record{}, fmt.Errorf("templates: %s records %d of %d bytes", dir, r.NonZeroBytes,
			r.MemBytes)
	}
	for _, name := range []string{memory.MemFile, memory.StateFile} {
		fi, err := os.Lstat(filepath.Join(dir, name))
		if err != nil {
			return record{}, err
		}
		if !fi.Mode().IsRegular() {
			return record{}, fmt.Errorf("templates: %s/%s is not a regular file", dir, name)
		}
	}
	return r, nil
}

// key names one template, a version and a size
type key struct{ version, size string }

// Store is the templates folder on the root disk and the templates the core may restore from
type Store struct {
	dir     string
	preRead func(path string) error
	// fc is the Firecracker the core runs, a template taken by another never ready (spec 4.3)
	fc string

	mu     sync.Mutex
	ready  map[key]record
	builds map[key]uint32
	// retire names the versions a retire runs for, which no create may take meanwhile
	retire map[string]bool
}

// NewStore keeps the templates under dir for Firecracker fc, preRead reading each in (R5)
func NewStore(dir, fc string, preRead func(path string) error) *Store {
	return &Store{dir: dir, fc: fc, preRead: preRead, ready: map[key]record{},
		builds: map[key]uint32{}, retire: map[string]bool{}}
}

// current says whether r's snapshot loads on the core's Firecracker, never for an unread one
func (s *Store) current(r record) bool { return s.fc != "" && r.FCVersion == s.fc }

// Dir is the templates folder
func (s *Store) Dir() string { return s.dir }

// Ready says whether the version's template of size takes creates
func (s *Store) Ready(version, size string) bool {
	_, _, ok := s.Get(version, size)
	return ok
}

// NonZeroMiB is a ready template's recorded non-zero size, rounded up, 0 for none
func (s *Store) NonZeroMiB(version, size string) int64 {
	t, _, ok := s.Get(version, size)
	if !ok {
		return 0
	}
	return (t.NonZeroBytes + 1<<20 - 1) >> 20
}

// Get answers a ready template with its volume, never a path built from a malformed version
func (s *Store) Get(version, size string) (memory.Template, uint32, bool) {
	if !records.ValidImageVersion(version) || !sizeRE.MatchString(size) {
		return memory.Template{}, 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ready[key{version, size}]
	if !ok || s.retire[version] || !s.current(r) {
		return memory.Template{}, 0, false
	}
	return memory.Template{ID: version + "/" + size, Dir: filepath.Join(s.dir, version, size),
		NonZeroBytes: r.NonZeroBytes}, r.ThinID, true
}

// List is every ready template and every build under way, by version and size
func (s *Store) List() []Listed {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Listed
	for _, r := range s.ready {
		out = append(out, Listed{Built: r.Built, ThinID: r.ThinID,
			Ready: !s.retire[r.Version] && s.current(r)})
	}
	for k, thin := range s.builds {
		out = append(out, Listed{Built: Built{Version: k.version, Size: k.size}, ThinID: thin})
	}
	slices.SortFunc(out, func(a, b Listed) int {
		return strings.Compare(a.Version+"/"+a.Size, b.Version+"/"+b.Size)
	})
	return out
}

// begin holds a build of k, refusing one that exists, runs or whose version retires
func (s *Store) begin(k key) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, building := s.builds[k]
	switch {
	case building:
		return fmt.Errorf("templates: %s %s is being built", k.version, k.size)
	case s.retire[k.version]:
		return fmt.Errorf("templates: %s is being retired", k.version)
	}
	dir := filepath.Join(s.dir, k.version, k.size)
	switch _, err := os.Lstat(dir); {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("templates: %s %s does not read: %w", k.version, k.size, err)
	default:
		if r, rerr := readRecord(dir, k.version, k.size); rerr == nil && !s.current(r) {
			return fmt.Errorf("templates: %s %s exists from Firecracker %s, the host runs %s, "+
				"retire the version first", k.version, k.size, r.FCVersion, s.fc)
		}
		return fmt.Errorf("templates: %s %s exists, retire the version first", k.version, k.size)
	}
	s.builds[k] = 0
	return nil
}

// building notes the volume a build of k made, which Volumes names until the build ends
func (s *Store) building(k key, thin uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.builds[k] = thin
}

func (s *Store) done(k key) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.builds, k)
}

// retiring marks a version no create may take, refused while a build of it runs
func (s *Store) retiring(version string, on bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !on {
		delete(s.retire, version)
		return nil
	}
	for k := range s.builds {
		if k.version == version {
			return fmt.Errorf("templates: %s %s is being built", version, k.size)
		}
	}
	if s.retire[version] {
		return fmt.Errorf("templates: %s is being retired already", version)
	}
	s.retire[version] = true
	return nil
}

func (s *Store) drop(k key) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ready, k)
}

// add reads a stored template into the cache cgroup and lets creates take it
func (s *Store) add(r record) error {
	// one another Firecracker took is listed, never read in, since no create loads it
	if s.current(r) {
		if err := s.readIn(filepath.Join(s.dir, r.Version, r.Size)); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ready[key{r.Version, r.Size}] = r
	return nil
}

// readIn drops a template's pages and reads them again from the cache cgroup, its charge there
func (s *Store) readIn(dir string) error {
	if s.preRead == nil {
		return errors.New("templates: no pre-read, the first clone would hold the template's pages")
	}
	for _, name := range []string{memory.MemFile, memory.StateFile} {
		p := filepath.Join(dir, name)
		if err := images.DropCache(p); err != nil {
			return err
		}
		if err := s.preRead(p); err != nil {
			return err
		}
	}
	return nil
}

// scan reads every template folder on disk, an error when any folder or record does not read
func (s *Store) scan() ([]record, error) {
	es, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var out []record
	for _, e := range es {
		if strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if !e.IsDir() || !records.ValidImageVersion(e.Name()) {
			return nil, fmt.Errorf("templates: %s holds %s, which is no version folder", s.dir,
				e.Name())
		}
		rs, err := s.read(e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, rs...)
	}
	return out, nil
}

// read reads the templates of one version, a folder of way C copies alone holding none
func (s *Store) read(version string) ([]record, error) {
	vdir := filepath.Join(s.dir, version)
	es, err := os.ReadDir(vdir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []record
	for _, e := range es {
		dir := filepath.Join(vdir, e.Name())
		if !e.IsDir() || !sizeRE.MatchString(e.Name()) {
			return nil, fmt.Errorf("templates: %s is no size folder", dir)
		}
		// a folder with no record holds way C copies or what a crashed retire left, no template
		if _, err := os.Lstat(filepath.Join(dir, RecordFile)); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		r, err := readRecord(dir, version, e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// Volumes names the thin volume of every template on disk and of each build under way
func (s *Store) Volumes() ([]uint32, error) {
	rs, err := s.scan()
	if err != nil {
		return nil, err
	}
	var out []uint32
	for _, r := range rs {
		out = append(out, r.ThinID)
	}
	s.mu.Lock()
	for _, thin := range s.builds {
		if thin != 0 {
			out = append(out, thin)
		}
	}
	s.mu.Unlock()
	slices.Sort(out)
	return slices.Compact(out), nil
}

// Reload removes what crashed builds left, then reads every template back and lets creates take it
func (s *Store) Reload() error {
	es, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range es {
		n := e.Name()
		if strings.HasPrefix(n, ".build-") || strings.HasPrefix(n, ".ready-") {
			errs = append(errs, os.RemoveAll(filepath.Join(s.dir, n)))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	rs, err := s.scan()
	if err != nil {
		return err
	}
	for _, r := range rs {
		if err := s.add(r); err != nil {
			return err
		}
	}
	return nil
}
