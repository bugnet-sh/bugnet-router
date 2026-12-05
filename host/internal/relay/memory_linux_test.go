//go:build linux

package relay

import (
	"path/filepath"
	"testing"
)

func TestMemorySourceReadsTheRealCgroup(t *testing.T) {
	dir, err := cgroupDir(selfCgroup, cgroupRoot)
	if err != nil {
		t.Skipf("no cgroup v2 here: %v", err)
	}
	cur, err := readCount(filepath.Join(dir, "memory.current"))
	if err != nil {
		t.Skipf("the cgroup names no memory.current: %v", err)
	}
	used, line, from := newMemorySource(selfCgroup, cgroupRoot).read()
	limit, err := readCount(filepath.Join(dir, "memory.max"))
	if err != nil {
		// a cgroup with no limit leaves Go's own count
		if from != "Go's own count" || line != MemoryLimit {
			t.Errorf("with no memory.max the source read %d past %d from %q", used, line, from)
		}
		return
	}
	if from != filepath.Join(dir, "memory.current") || line != limit-memoryMargin {
		t.Errorf("the source read %d past %d from %q, want %s past %d", used, line, from,
			filepath.Join(dir, "memory.current"), limit-memoryMargin)
	}
	// both reads are of one cgroup, which grows little between them
	if used < cur/2 || used > 2*cur {
		t.Errorf("the source read %d bytes where the file held %d", used, cur)
	}
	t.Logf("%s holds %d MiB of %d MiB, new requests get 503 past %d MiB", from, used>>20,
		limit>>20, line>>20)
}
