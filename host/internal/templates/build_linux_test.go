package templates

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestDigKeepsDataAndPunchesZeros(t *testing.T) {
	p := filepath.Join(t.TempDir(), "mem")
	want := make([]byte, 64*page)
	copy(want[3*page:], bytes.Repeat([]byte{7}, page))
	copy(want[40*page+100:], []byte("guest data"))
	if err := os.WriteFile(p, want, 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := dig(p)
	if err != nil && os.Getenv("BUGNET_HOST_LIVE") == "1" {
		// the server's template folder is ext4, which punches holes (R5)
		t.Fatalf("dig on the server: %v", err)
	}
	if err != nil {
		t.Skipf("the filesystem punches no holes: %v", err)
	}
	got, err := os.ReadFile(p)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("digging changed the bytes: %v", err)
	}
	if held > 8*page {
		t.Errorf("the dug file holds %d bytes for 2 pages of data", held)
	}
}
