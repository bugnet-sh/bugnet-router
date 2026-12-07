package disk

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoopsSkipADetachedLoop(t *testing.T) {
	dir := t.TempDir()
	old := sysBlock
	t.Cleanup(func() { sysBlock = old })
	sysBlock = dir
	for name, files := range map[string]map[string]string{
		// loop0 lost its ro between the listing and the read, as a detach does
		"loop0": {"loop/backing_file": "/var/a.ext4\n"},
		"loop1": {"loop/backing_file": "/var/b.ext4\n", "ro": "1\n"},
		"sda":   {"ro": "0\n"},
	} {
		for rel, body := range files {
			p := filepath.Join(dir, name, rel)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	ls, err := loops()
	if err != nil {
		t.Fatalf("a loop detached mid-listing failed the listing: %v", err)
	}
	if len(ls) != 1 || ls["/dev/loop1"].file != "/var/b.ext4" || !ls["/dev/loop1"].ro {
		t.Errorf("loops %+v, want loop1 alone", ls)
	}
}
