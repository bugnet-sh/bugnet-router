package relay

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The backstop on the memory the relay uses, beside the budget that counts what requests hold
const (
	// memoryMargin is how far under its cgroup's memory.max the relay refuses new requests
	memoryMargin = 48 << 20
	// memoryEvery bounds how often the relay reads its memory
	memoryEvery = 20 * time.Millisecond
	// memoryLogEvery bounds the backstop's lines in the journal
	memoryLogEvery = time.Minute
	// memoryFreeEvery bounds how often a relay past its line hands its freed memory back
	memoryFreeEvery = time.Second
	// cgroupRoot is where the cgroup v2 tree is mounted
	cgroupRoot = "/sys/fs/cgroup"
	// selfCgroup names the relay's own cgroup
	selfCgroup = "/proc/self/cgroup"
)

// errMemoryFull refuses a request while the relay's memory is near what its unit allows
var errMemoryFull = errors.New("the relay is short of memory")

// memorySource reads the relay's memory from its cgroup, or from Go's own count where it has none
type memorySource struct {
	// dir is the relay's cgroup folder, empty where no cgroup v2 is named
	dir string
}

func newMemorySource(procFile, root string) memorySource {
	dir, _ := cgroupDir(procFile, root)
	return memorySource{dir: dir}
}

// cgroupDir answers the folder of the cgroup v2 a file like /proc/self/cgroup names
func cgroupDir(procFile, root string) (string, error) {
	b, err := os.ReadFile(procFile)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if p, ok := strings.CutPrefix(line, "0::"); ok && strings.HasPrefix(p, "/") {
			return filepath.Join(root, p), nil
		}
	}
	return "", fmt.Errorf("%s names no cgroup v2", procFile)
}

// read answers the memory used, the line past which new requests get 503 and where both came from
func (m memorySource) read() (used, line int64, from string) {
	if m.dir != "" {
		cur, err := readCount(filepath.Join(m.dir, "memory.current"))
		limit, lerr := readCount(filepath.Join(m.dir, "memory.max"))
		if err == nil && lerr == nil {
			return cur, limit - memoryMargin, filepath.Join(m.dir, "memory.current")
		}
	}
	// the collector keeps this count under MemoryLimit while it can, so past it memory is short
	return goMemory(), MemoryLimit, "Go's own count"
}

// readCount reads one number from a cgroup file, where memory.max of max is no number
func readCount(path string) (int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
}

// goMemory is the memory Go holds from the system, the count its memory limit applies to
func goMemory() int64 {
	s := []metrics.Sample{{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64() - s[1].Value.Uint64())
}

// backstop refuses new charges while the memory last read is past its line
type backstop struct {
	read func() (used, line int64, from string)
	now  func() time.Time
	// free hands memory the collector freed back to the system, so a reading falls once load ends
	free func()
	mu   sync.Mutex
	at   time.Time
	used int64
	line int64
	// since is what charges took after the last reading, which the next one will show
	since   int64
	logged  time.Time
	refused int
	freed   time.Time
}

func newBackstop(read func() (int64, int64, string), now func() time.Time,
	free func()) *backstop {
	return &backstop{read: read, now: now, free: free}
}

// full refuses while the memory read in the last 20 ms and what was charged since pass the line
func (b *backstop) full(n int64) error {
	line, err := b.check(n)
	if line != "" {
		logf("%s", line)
	}
	return err
}

// check is full for a caller under its own lock, which writes the line it answers once let go
func (b *backstop) check(n int64) (string, error) {
	if b == nil {
		return "", nil
	}
	b.mu.Lock()
	now := b.now()
	if b.at.IsZero() || now.Sub(b.at) >= memoryEvery {
		b.at = now
		b.used, b.line, _ = b.read()
		b.since = 0
	}
	if b.used+b.since+n <= b.line {
		b.since += n
		b.mu.Unlock()
		return "", nil
	}
	b.refused++
	line := ""
	if b.logged.IsZero() || now.Sub(b.logged) >= memoryLogEvery {
		line = fmt.Sprintf("relay: memory would reach %d MiB, past %d MiB, %d charges refused "+
			"since the last line", (b.used+b.since+n)>>20, b.line>>20, b.refused)
		b.logged, b.refused = now, 0
	}
	free := b.freed.IsZero() || now.Sub(b.freed) >= memoryFreeEvery
	if free {
		b.freed = now
	}
	b.mu.Unlock()
	if free && b.free != nil {
		go b.free()
	}
	return line, errMemoryFull
}
