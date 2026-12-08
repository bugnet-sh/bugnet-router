package admit

import (
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// production is the settings file ship-host.sh installs as /etc/bugnet-host/host.toml
const production = "../../../deploy/host/host.toml"

// t0 is Monday 7 December 2026 at 16 hours UTC
var t0 = time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)

func admission(t *testing.T) hostcfg.Admission {
	t.Helper()
	c, err := hostcfg.Load(production)
	if err != nil {
		t.Fatal(err)
	}
	return c.Admission
}

// server reads the production server with used MiB in VMs, room to spare and no CPU pressure
func server(used int64) Reading {
	return Reading{
		At: t0, TotalMiB: 15958, UsedMiB: used, MemAvailableMiB: 12000, TemplatesMiB: 1280,
	}
}

func TestBudget(t *testing.T) {
	if got := Budget(15958, 2048, 1280); got != 12630 {
		t.Fatalf("Budget(15958, 2048, 1280) = %d, want 12630", got)
	}
	if got := StartLine(12630, 85); got != 10735 {
		t.Fatalf("StartLine(12630, 85) = %d, want 10735", got)
	}
}

func TestChargeByWay(t *testing.T) {
	a := admission(t)
	if !a.ShareTemplate || a.StartChargeMiB != 128 {
		t.Fatalf("host.toml share_template %v, start_charge_mib %d, want true and 128 (12.2 c)",
			a.ShareTemplate, a.StartChargeMiB)
	}
	if got := Charge(a, 100); got != 128 {
		t.Fatalf("Charge with share_template true and a 100 MiB template = %d, want 128", got)
	}
	// a template larger than the start charge is the least a shared VM counts until it settles
	if got := Charge(a, 200); got != 200 {
		t.Fatalf("Charge with share_template true and a 200 MiB template = %d, want 200", got)
	}
	a.ShareTemplate = false
	if got := Charge(a, 200); got != 328 {
		t.Fatalf("Charge with share_template false and a 200 MiB template = %d, want 328", got)
	}
}

func TestAdmitStartLine(t *testing.T) {
	g := NewGate(admission(t))
	if g.Admit(server(10671), 64) {
		t.Fatal("used 10671 plus charge 64 reaches the start line 10735 and was admitted")
	}
	if !g.Admit(server(10670), 64) {
		t.Fatal("used 10670 plus charge 64 stays under the start line 10735 and was refused")
	}
	r := server(10670)
	r.InFlightMiB = 1
	if g.Admit(r, 64) {
		t.Fatal("1 MiB in flight on top of used 10670 plus charge 64 was admitted")
	}
	r = server(10670)
	r.TemplatesMiB = 1281
	if g.Admit(r, 64) {
		t.Fatal("templates of 1281 MiB lower the start line to 10734 and the create was admitted")
	}
}

func TestAdmitMemAvailableFloor(t *testing.T) {
	g := NewGate(admission(t))
	cases := []struct {
		avail, inFlight int64
		want            bool
	}{
		// MemAvailable counts the 1280 MiB of templates memory.min keeps as free (R26)
		{avail: 1280 + 2048 + 64 - 1, want: false},
		{avail: 1280 + 2048 + 64, want: false},
		{avail: 1280 + 2048 + 64 + 1, want: true},
		{avail: 1280 + 2048 + 64 + 1, inFlight: 1, want: false},
		{avail: 2048 + 64 + 1, want: false},
	}
	for _, c := range cases {
		r := server(1000)
		r.MemAvailableMiB, r.InFlightMiB = c.avail, c.inFlight
		if got := g.Admit(r, 64); got != c.want {
			t.Errorf("MemAvailable %d, in flight %d, charge 64, floor 2048: Admit = %v, want %v",
				c.avail, c.inFlight, got, c.want)
		}
	}
}

func TestFreeLeavesOutProtectedTemplates(t *testing.T) {
	a := admission(t)
	r := server(0)
	r.MemAvailableMiB = 5000
	if got := Free(r, a); got != 5000-1280 {
		t.Errorf("Free with 1280 MiB of templates = %d, want %d", got, 5000-1280)
	}
	// memory.min protects the budget at most, so templates past it count as free
	r.TemplatesMiB = 2000
	if got := Free(r, a); got != 5000-a.TemplateBudgetMiB {
		t.Errorf("Free with 2000 MiB of templates over a %d budget = %d, want %d",
			a.TemplateBudgetMiB, got, 5000-a.TemplateBudgetMiB)
	}
	r.TemplatesMiB = 100
	if got := Free(r, a); got != 4900 {
		t.Errorf("Free with 100 MiB of templates = %d, want 4900", got)
	}
}

func TestInFlightChargesHoldTheLine(t *testing.T) {
	g := NewGate(admission(t))
	start := server(10735 - 3*64 - 10)
	floor := server(0)
	floor.MemAvailableMiB = 1280 + 2048 + 3*64 + 10
	for name, r := range map[string]Reading{"start line": start, "floor": floor} {
		admitted := 0
		for range 10 {
			if g.Admit(r, 64) {
				admitted++
				r.InFlightMiB += 64
			}
		}
		if admitted != 3 {
			t.Errorf("%s with room for 3 charges admitted %d of 10", name, admitted)
		}
	}
}

func TestCPUHysteresis(t *testing.T) {
	g := NewGate(admission(t))
	r := server(0)
	step := func(after time.Duration, avg10 float64) {
		t.Helper()
		r.At, r.CPUSomeAvg10 = t0.Add(after), avg10
		g.Observe(r)
	}
	want := func(held bool, what string) {
		t.Helper()
		if g.CPUHeld() != held || g.Admit(r, 64) == held {
			t.Fatalf("%s: CPUHeld %v and Admit %v, want held %v", what, g.CPUHeld(),
				g.Admit(r, 64), held)
		}
		// a create already sent reads memory alone, the hold or not
		if !g.Fits(r, 64) {
			t.Fatalf("%s: Fits is false on a server with room", what)
		}
	}
	want(false, "no reading yet")
	step(0, 45)
	step(29*time.Second, 45)
	want(false, "avg10 45 for 29 s")
	step(30*time.Second, 45)
	want(true, "avg10 45 for 30 s")
	step(31*time.Second, 30)
	want(true, "avg10 30 after a hold")
	step(32*time.Second, 25)
	want(true, "avg10 25 after a hold")
	step(33*time.Second, 24)
	want(false, "avg10 24 after a hold")

	step(40*time.Second, 45)
	step(55*time.Second, 30)
	step(70*time.Second, 45)
	step(99*time.Second, 45)
	want(false, "a dip to 30 restarts the 30 s, 29 s after it")
	step(100*time.Second, 45)
	want(true, "a dip to 30 restarts the 30 s, 30 s after it")
	step(101*time.Second, 10)
	want(false, "avg10 10")

	step(110*time.Second, 40)
	step(150*time.Second, 40)
	want(false, "avg10 at 40 for 40 s is not over 40")
}

func TestObserveIgnoresOlderReading(t *testing.T) {
	g := NewGate(admission(t))
	r := server(0)
	r.CPUSomeAvg10 = 45
	r.At = t0
	g.Observe(r)
	r.At = t0.Add(30 * time.Second)
	g.Observe(r)
	r.At, r.CPUSomeAvg10 = t0.Add(10*time.Second), 5
	g.Observe(r)
	if !g.CPUHeld() {
		t.Fatal("a reading older than the newest observed one released the hold")
	}
}

// TestGateConcurrentUse runs under -race, readings and admissions from many goroutines at once
func TestGateConcurrentUse(t *testing.T) {
	g := NewGate(admission(t))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			r := server(0)
			for j := range 100 {
				r.At, r.CPUSomeAvg10 = t0.Add(time.Duration(i*100+j)*time.Second), float64(j%60)
				g.Observe(r)
				_ = g.Admit(r, 64)
			}
		})
	}
	wg.Wait()
}

func TestZeroReadingRefuses(t *testing.T) {
	g := NewGate(admission(t))
	if g.Admit(Reading{}, 64) {
		t.Fatal("a zero reading was admitted")
	}
	r := server(100)
	r.UsedMiB = -1
	if g.Admit(r, 64) || g.Admit(server(100), -64) {
		t.Fatal("a negative use or charge was admitted")
	}
}

func TestReclaimOrder(t *testing.T) {
	v := func(id, dep string, minutes int) Victim {
		at := t0.Add(time.Duration(minutes) * time.Minute)
		return Victim{ID: id, Deployment: dep, CreatedAt: at}
	}
	in := []Victim{
		v("main-old", "main", 0), v("dev-old", "dev", 1), v("lab-old", "lab", 2),
		v("main-new", "main", 30), v("dev-new", "dev", 31), v("lab-new", "lab", 32),
		v("main-mid", "main", 15), v("other", "x", 40),
	}
	orig := slices.Clone(in)
	var got []string
	for _, x := range ReclaimOrder(in) {
		got = append(got, x.ID)
	}
	want := []string{"lab-new", "lab-old", "dev-new", "dev-old", "other", "main-new",
		"main-mid", "main-old"}
	if !slices.Equal(got, want) {
		t.Fatalf("ReclaimOrder = %v, want %v", got, want)
	}
	if !slices.Equal(in, orig) {
		t.Fatal("ReclaimOrder changed its input")
	}
}

func TestFitsDrainMondaySixteen(t *testing.T) {
	drain := time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC)
	if t0.Weekday() != time.Monday || drain.Weekday() != time.Tuesday {
		t.Fatalf("now is a %v and drain_by a %v", t0.Weekday(), drain.Weekday())
	}
	cases := []struct {
		life time.Duration
		want bool
	}{
		{11*time.Hour + 50*time.Minute, true},
		{11*time.Hour + 55*time.Minute, true},
		{12 * time.Hour, true},
		{12*time.Hour + time.Second, false},
		{12*time.Hour + 5*time.Minute, false},
	}
	for _, c := range cases {
		if got := FitsDrain(t0, drain, c.life); got != c.want {
			t.Errorf("FitsDrain(Monday 16:00, Tuesday 04:00, %v) = %v, want %v", c.life, got,
				c.want)
		}
	}
}

func TestPastDrainIgnored(t *testing.T) {
	life := 24*time.Hour + 7*time.Minute
	for _, drain := range []time.Time{{}, t0.Add(-time.Hour), t0} {
		if !FitsDrain(t0, drain, life) {
			t.Errorf("drain_by %v at now %v refused a 24h7m lifetime", drain, t0)
		}
	}
}

// cgroupDir writes a fake cgroup with memory.current and the four memory.stat lines R5 reads
func cgroupDir(t *testing.T, current, active, inactive, dirty, writeback int64) string {
	t.Helper()
	dir := t.TempDir()
	stat := strings.Join([]string{
		"anon 104857600", "file " + strconv.FormatInt(active+inactive, 10),
		"file_dirty " + strconv.FormatInt(dirty, 10),
		"file_writeback " + strconv.FormatInt(writeback, 10),
		"inactive_anon 0", "active_anon 104857600",
		"inactive_file " + strconv.FormatInt(inactive, 10),
		"active_file " + strconv.FormatInt(active, 10), "unevictable 0", "",
	}, "\n")
	files := map[string]string{
		"memory.current": strconv.FormatInt(current, 10) + "\n", "memory.stat": stat,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const mb = int64(1) << 20

func TestCgroupUseLeavesOutCleanPageCache(t *testing.T) {
	dir := cgroupDir(t, 1024*mb, 300*mb, 200*mb, 10*mb, 6*mb)
	got, err := CgroupUse(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := 540 * mb; got != want {
		t.Fatalf("CgroupUse = %d MiB, want 1024 less 500 of file pages plus 16 dirty: 540", got/mb)
	}
	odd := cgroupDir(t, 10*mb, 300*mb, 0, 0, 0)
	if got, err := CgroupUse(odd); err != nil || got != 0 {
		t.Fatalf("file pages over memory.current read %d, %v, want 0 and no error", got, err)
	}
}

func TestUsedMiB(t *testing.T) {
	a := cgroupDir(t, 1024*mb, 300*mb, 200*mb, 10*mb, 6*mb)
	b := cgroupDir(t, 100*mb+1, 0, 0, 0, 0)
	gone := filepath.Join(t.TempDir(), "vm-ended")
	got, err := UsedMiB([]string{a, b, gone})
	if err != nil {
		t.Fatal(err)
	}
	if got != 641 {
		t.Fatalf("UsedMiB = %d, want 540 plus 100 MiB and a byte, rounded up: 641", got)
	}
	if got, err := UsedMiB(nil); err != nil || got != 0 {
		t.Fatalf("UsedMiB of no cgroups = %d, %v", got, err)
	}
}

func TestUsedMiBRefusesBadFiles(t *testing.T) {
	noMemory := t.TempDir()
	garbage := cgroupDir(t, 0, 0, 0, 0, 0)
	if err := os.WriteFile(filepath.Join(garbage, "memory.current"), []byte("max\n"),
		0o600); err != nil {
		t.Fatal(err)
	}
	short := cgroupDir(t, mb, 0, 0, 0, 0)
	if err := os.WriteFile(filepath.Join(short, "memory.stat"), []byte("anon 0\nfile 0\n"),
		0o600); err != nil {
		t.Fatal(err)
	}
	for name, dir := range map[string]string{
		"no memory.current": noMemory, "memory.current max": garbage,
		"memory.stat without file lines": short,
	} {
		if got, err := UsedMiB([]string{dir}); err == nil {
			t.Errorf("%s read %d MiB and no error", name, got)
		}
	}
}

func TestTemplatesMiBCountsDataNotHoles(t *testing.T) {
	dir := t.TempDir()
	sparse := func(rel string, logical int64, offsets ...int64) {
		t.Helper()
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		if err := f.Truncate(logical); err != nil {
			t.Fatal(err)
		}
		for _, off := range offsets {
			if _, err := f.WriteAt(slices.Repeat([]byte{0xa5}, int(mb)), off); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	sparse("2026.12.1/2x2/mem", 2048*mb, 0, 1024*mb)
	sparse("2026.12.2/2x2/mem", 2048*mb, 0, 1024*mb)
	sparse("2026.12.2/2x2/vmstate", 64*1024)
	// a way C copy is its VM's, a build's stage and a pull's are no template yet (R32)
	sparse("2026.12.2/2x2/.copy-0123456789abcdef", 2048*mb, 0, 512*mb, 1024*mb)
	sparse(".build-0a1b2c/mem", 2048*mb, 0, 1024*mb)
	sparse(".ready-xyz/mem", 2048*mb, 0, 1024*mb)
	if err := os.Symlink(filepath.Join(dir, "2026.12.1/2x2/mem"),
		filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	got, err := TemplatesMiB(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got < 4 || got > 5 {
		t.Fatalf("TemplatesMiB = %d over 4 GiB of files that hold 4 MiB of data, want 4 or 5", got)
	}
	if _, err := TemplatesMiB(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing templates folder read without an error")
	}
	// A root that is a link or a file is no templates folder, and reads fail closed (R26)
	link := filepath.Join(t.TempDir(), "root")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if got, err := TemplatesMiB(link); err == nil {
		t.Fatalf("a linked templates root read %d MiB and no error", got)
	}
	if got, err := TemplatesMiB(filepath.Join(dir, "2026.12.1/2x2/mem")); err == nil {
		t.Fatalf("a file as the templates root read %d MiB and no error", got)
	}
}

func TestCgroupUseReadsENODEVAsGone(t *testing.T) {
	dir := cgroupDir(t, 1024*mb, 0, 0, 0, 0)
	old := readFile
	t.Cleanup(func() { readFile = old })
	readFile = func(string) ([]byte, error) {
		return nil, &fs.PathError{Op: "read", Path: dir, Err: syscall.ENODEV}
	}
	if got, err := CgroupUse(dir); err != nil || got != 0 {
		t.Fatalf("a cgroup that went between open and read gives %d, %v, want 0 and nil", got,
			err)
	}
	readFile = func(string) ([]byte, error) {
		return nil, &fs.PathError{Op: "read", Path: dir, Err: syscall.EIO}
	}
	if _, err := CgroupUse(dir); err == nil {
		t.Fatal("an I/O error reads as no use")
	}
}

const meminfo = `MemTotal:       16341260 kB
MemFree:         1234567 kB
MemAvailable:   12345678 kB
Buffers:          123456 kB
`

const pressure = `some avg10=45.12 avg60=30.00 avg300=10.00 total=123456789
full avg10=0.00 avg60=0.00 avg300=0.00 total=0
`

func TestReadHostParses(t *testing.T) {
	r, err := readHost([]byte(meminfo), []byte(pressure), t0)
	if err != nil {
		t.Fatal(err)
	}
	want := Reading{At: t0, TotalMiB: 15958, MemAvailableMiB: 12056, CPUSomeAvg10: 45.12}
	if r != want {
		t.Fatalf("readHost = %+v, want %+v", r, want)
	}
}

func TestReadHostRefusesBadFiles(t *testing.T) {
	cases := map[string][2]string{
		"no MemAvailable": {strings.Replace(meminfo, "MemAvailable", "MemAvail", 1), pressure},
		"no MemTotal":     {strings.Replace(meminfo, "MemTotal", "Total", 1), pressure},
		"bytes":           {strings.Replace(meminfo, "12345678 kB", "12345678 B", 1), pressure},
		"no some line":    {meminfo, strings.Replace(pressure, "some", "full", 1)},
		"NaN":             {meminfo, strings.Replace(pressure, "45.12", "NaN", 1)},
		"negative":        {meminfo, strings.Replace(pressure, "45.12", "-1", 1)},
		"over 100":        {meminfo, strings.Replace(pressure, "45.12", "100.01", 1)},
		"no avg10":        {meminfo, strings.Replace(pressure, "some avg10", "some avg11", 1)},
	}
	for name, c := range cases {
		if r, err := readHost([]byte(c[0]), []byte(c[1]), t0); err == nil {
			t.Errorf("%s read %+v and no error", name, r)
		}
	}
}

// TestReadHostLive reads the server's own files, through scripts/host-test.sh
func TestReadHostLive(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" || runtime.GOOS != "linux" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	before := time.Now()
	r, err := ReadHost()
	if err != nil {
		t.Fatal(err)
	}
	if r.At.Before(before) || r.TotalMiB <= 0 || r.MemAvailableMiB <= 0 ||
		r.MemAvailableMiB > r.TotalMiB || r.CPUSomeAvg10 < 0 || r.CPUSomeAvg10 > 100 {
		t.Fatalf("ReadHost = %+v", r)
	}
	if r.UsedMiB != 0 || r.InFlightMiB != 0 || r.TemplatesMiB != 0 {
		t.Fatalf("ReadHost filled the core's fields: %+v", r)
	}
	t.Logf("MemTotal %d MiB, MemAvailable %d MiB, cpu some avg10 %.2f", r.TotalMiB,
		r.MemAvailableMiB, r.CPUSomeAvg10)
	const slice = "/sys/fs/cgroup/system.slice"
	used, err := UsedMiB([]string{slice})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(slice, "memory.current"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if used <= 0 || used > (current+mb-1)/mb {
		t.Fatalf("system.slice real use %d MiB against memory.current %d MiB", used,
			current/mb)
	}
	t.Logf("system.slice memory.current %d MiB, real use %d MiB", current/mb, used)
}
