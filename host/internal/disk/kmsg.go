package disk

import (
	"slices"
	"strings"
	"sync"
)

// ioErrorWords start the kernel's block error lines that mean a disk failed (R25)
var ioErrorWords = []string{"I/O error, dev ", "critical medium error, dev "}

// KernelIOError says whether a kernel log line names a block I/O error on one of the devices
func KernelIOError(line string, names []string) bool {
	for _, w := range ioErrorWords {
		i := strings.Index(line, w)
		if i < 0 || (i > 0 && line[i-1] != ' ') {
			continue
		}
		dev, _, ok := strings.Cut(line[i+len(w):], ",")
		if ok && slices.Contains(names, dev) {
			return true
		}
	}
	return false
}

// KmsgWatcher keeps the first kernel line naming an I/O error on the pool's disks (R25)
type KmsgWatcher struct {
	names []string

	mu    sync.Mutex
	first string
}

// NewKmsgWatcher watches for errors on the named block devices, such as sdb and sdb2
func NewKmsgWatcher(names []string) *KmsgWatcher {
	return &KmsgWatcher{names: slices.Clone(names)}
}

// Feed reads one /dev/kmsg record, its text after the first semicolon
func (w *KmsgWatcher) Feed(record string) {
	_, text, ok := strings.Cut(record, ";")
	if !ok {
		return
	}
	text, _, _ = strings.Cut(text, "\n")
	if !KernelIOError(text, w.names) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.first == "" {
		w.first = text
	}
}

// Seen answers the first error line fed, false while there is none
func (w *KmsgWatcher) Seen() (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.first, w.first != ""
}
