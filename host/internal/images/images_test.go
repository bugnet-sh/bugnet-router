package images

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func sum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// base is whole sectors of a disk image, as mke2fs makes it
func base(n int) []byte {
	b := bytes.Repeat([]byte("bugnet-base\x00"), n*512/12+1)
	return b[:n*512]
}

func recordOf(raw, blob []byte) Record {
	return Record{Version: "2026.12.1", Digest: "sha256:" + sum(blob), BaseSHA256: sum(raw),
		BlobSHA256: sum(blob), KernelSHA256: strings.Repeat("d", 64)}
}

// registry serves one blob behind GHCR's token challenge
type registry struct {
	blob   []byte
	tokens atomic.Int32
	gets   atomic.Int32
	// basic is what the token endpoint saw for credentials
	basic atomic.Value
}

func (r *registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path == "/token":
		r.tokens.Add(1)
		if _, p, ok := req.BasicAuth(); ok {
			r.basic.Store(p)
		}
		if req.URL.Query().Get("scope") != "repository:"+Repository+":pull" {
			http.Error(w, "scope", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "registry-token"})
	case strings.HasPrefix(req.URL.Path, "/v2/"+Repository+"/blobs/"):
		r.gets.Add(1)
		if req.Header.Get("Authorization") != "Bearer registry-token" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+req.Host+
				`/token",service="ghcr.io",scope="repository:`+Repository+`:pull"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if strings.TrimPrefix(req.URL.Path, "/v2/"+Repository+"/blobs/") != "sha256:"+sum(r.blob) {
			http.NotFound(w, req)
			return
		}
		_, _ = w.Write(r.blob)
	default:
		http.NotFound(w, req)
	}
}

// client sends every request for the registry to srv, as ghcr.io would answer it
func client(t *testing.T, srv *httptest.Server) *http.Client {
	t.Helper()
	c := srv.Client()
	inner := c.Transport
	c.Transport = rewrite{inner: inner, to: srv.URL}
	return c
}

type rewrite struct {
	inner http.RoundTripper
	to    string
}

func (r rewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	u, err := url.Parse(r.to)
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host = u.Scheme, u.Host
	return r.inner.RoundTrip(req)
}

func serve(t *testing.T, blob []byte) (*registry, *http.Client) {
	t.Helper()
	reg := &registry{blob: blob}
	srv := httptest.NewTLSServer(reg)
	t.Cleanup(srv.Close)
	return reg, client(t, srv)
}

// entries lists every name in dir with its type, so a test sees what a pull left
func entries(t *testing.T, dir string) map[string]fs.FileMode {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]fs.FileMode{}
	for _, e := range es {
		out[e.Name()] = e.Type()
	}
	return out
}

func TestPullChecksBothSums(t *testing.T) {
	raw := base(64)
	blob := gz(t, raw)
	reg, c := serve(t, blob)
	dst := filepath.Join(t.TempDir(), BaseFile)
	if err := Pull(context.Background(), recordOf(raw, blob), dst, c, "read-token"); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(dst)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("the pulled base differs: %v", err)
	}
	fi, err := os.Lstat(dst)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0o444 {
		t.Errorf("the base is %v, want a regular file of mode 0444: %v", fi.Mode(), err)
	}
	if reg.tokens.Load() != 1 || reg.basic.Load() != "read-token" {
		t.Errorf("token calls %d with %v, want one with the read token", reg.tokens.Load(),
			reg.basic.Load())
	}
}

func TestPullRefusesWrongSum(t *testing.T) {
	raw := base(64)
	blob := gz(t, raw)
	other := base(65)
	for name, rec := range map[string]Record{
		"base sum": func() Record {
			r := recordOf(raw, blob)
			r.BaseSHA256 = sum(other)
			return r
		}(),
		// the digest names the blob served, the recorded blob sum differs from it
		"blob sum": func() Record {
			r := recordOf(raw, blob)
			r.BlobSHA256 = sum(other)
			return r
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			_, c := serve(t, blob)
			dir := t.TempDir()
			err := Pull(context.Background(), rec, filepath.Join(dir, BaseFile), c, "")
			if err == nil {
				t.Fatal("a wrong sum pulled")
			}
			if n := len(entries(t, dir)); n != 0 {
				t.Errorf("the refused pull left %d files: %v", n, entries(t, dir))
			}
		})
	}
	// a blob the registry changed under its digest fails its own sum
	_, c := serve(t, gz(t, other))
	rec := recordOf(raw, blob)
	dir := t.TempDir()
	if err := Pull(context.Background(), rec, filepath.Join(dir, BaseFile), c, ""); err == nil {
		t.Error("a blob that is not its digest pulled")
	}
	if n := len(entries(t, dir)); n != 0 {
		t.Errorf("the refused pull left %d files", n)
	}
}

func TestPullNeverUnpacksLayers(t *testing.T) {
	// a layer as an image registry holds it, a tar with a link out and a file through it
	var layer bytes.Buffer
	tw := tar.NewWriter(&layer)
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, h := range []*tar.Header{
		{Name: "etc", Typeflag: tar.TypeSymlink, Linkname: outside},
		{Name: "etc/passwd", Typeflag: tar.TypeReg, Size: 4, Mode: 0o644},
	} {
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte("root"))
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := append(layer.Bytes(), make([]byte, 512-layer.Len()%512)...)
	if len(raw)%512 != 0 {
		raw = raw[:len(raw)-len(raw)%512]
	}
	blob := gz(t, raw)
	_, c := serve(t, blob)
	images := filepath.Join(dir, "images")
	if err := os.Mkdir(images, 0o755); err != nil {
		t.Fatal(err)
	}
	// a link where the base goes is replaced, never written through
	target := filepath.Join(outside, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(images, BaseFile)
	if err := os.Symlink(target, dst); err != nil {
		t.Fatal(err)
	}
	if err := Pull(context.Background(), recordOf(raw, blob), dst, c, ""); err == nil {
		t.Fatal("a pull wrote where a link stood")
	}
	if b, _ := os.ReadFile(target); string(b) != "keep" {
		t.Errorf("the pull wrote through the link: %q", b)
	}
	if err := os.Remove(dst); err != nil {
		t.Fatal(err)
	}
	if err := Pull(context.Background(), recordOf(raw, blob), dst, c, ""); err != nil {
		t.Fatal(err)
	}
	got := entries(t, images)
	if len(got) != 1 || got[BaseFile] != 0 {
		t.Errorf("the pull left %v, want one regular file", got)
	}
	if es := entries(t, outside); len(es) != 1 {
		t.Errorf("the pull reached the link's target folder: %v", es)
	}
	if b, err := os.ReadFile(dst); err != nil || !bytes.Equal(b, raw) {
		t.Errorf("the base is not the layer's bytes as they came: %v", err)
	}
}

func TestPullRefusesWhatIsNotABase(t *testing.T) {
	raw := base(4)
	for name, tc := range map[string]struct {
		raw, blob []byte
	}{
		"not whole sectors": {raw[:1000], gz(t, raw[:1000])},
		"empty":             {nil, gz(t, nil)},
		"two gzip members":  {raw, append(gz(t, raw), gz(t, raw)...)},
		"trailing bytes":    {raw, append(gz(t, raw), 'x')},
	} {
		t.Run(name, func(t *testing.T) {
			_, c := serve(t, tc.blob)
			dir := t.TempDir()
			err := Pull(context.Background(), recordOf(tc.raw, tc.blob),
				filepath.Join(dir, BaseFile), c, "")
			if err == nil {
				t.Fatal("it pulled")
			}
			if n := len(entries(t, dir)); n != 0 {
				t.Errorf("the refused pull left %d files", n)
			}
		})
	}
}

func TestPullCapsTheBlob(t *testing.T) {
	old := maxBlobBytes
	t.Cleanup(func() { maxBlobBytes = old })
	raw := base(64)
	blob := gz(t, raw)
	maxBlobBytes = int64(len(blob) - 1)
	_, c := serve(t, blob)
	dir := t.TempDir()
	err := Pull(context.Background(), recordOf(raw, blob), filepath.Join(dir, BaseFile), c, "")
	if err == nil || !strings.Contains(err.Error(), "over") {
		t.Fatalf("a blob over the cap gave %v", err)
	}
	maxBlobBytes = old
	oldBase := maxBaseBytes
	t.Cleanup(func() { maxBaseBytes = oldBase })
	maxBaseBytes = int64(len(raw) - 512)
	err = Pull(context.Background(), recordOf(raw, blob), filepath.Join(dir, BaseFile), c, "")
	if err == nil || !strings.Contains(err.Error(), "over") {
		t.Fatalf("a base over the cap gave %v", err)
	}
	if n := len(entries(t, dir)); n != 0 {
		t.Errorf("the refused pull left %d files", n)
	}
}

func TestRecordCheck(t *testing.T) {
	good := recordOf(base(1), gz(t, base(1)))
	if err := good.Check(); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]func(r *Record){
		"version path":    func(r *Record) { r.Version = "../2026.12.1" },
		"short version":   func(r *Record) { r.Version = "2026.12" },
		"digest of other": func(r *Record) { r.Digest = "sha256:" + strings.Repeat("e", 64) },
		"digest form":     func(r *Record) { r.Digest = r.BlobSHA256 },
		"upper base":      func(r *Record) { r.BaseSHA256 = strings.ToUpper(r.BaseSHA256) },
		"short kernel":    func(r *Record) { r.KernelSHA256 = "dd" },
	} {
		r := good
		bad(&r)
		if err := r.Check(); err == nil {
			t.Errorf("%s: the record passed", name)
		}
	}
}

func TestInstallKeepsTheBaseRootsAndRead(t *testing.T) {
	raw := base(8)
	rec := recordOf(raw, gz(t, raw))
	images := t.TempDir()
	stage := filepath.Join(images, ".pull-test")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(stage, BaseFile)
	if err := os.WriteFile(staged, raw, 0o444); err != nil {
		t.Fatal(err)
	}
	path, err := Install(staged, images, rec, os.Getuid())
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(images, rec.Version, BaseFile) {
		t.Errorf("installed at %s", path)
	}
	got, gotPath, err := Read(images, rec.Version)
	if err != nil || got != rec || gotPath != path {
		t.Fatalf("Read gave %+v %s %v", got, gotPath, err)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o444 {
		t.Errorf("the base is %v: %v", fi.Mode(), err)
	}
	// a second install of the version never replaces the base a loop device may hold
	restage := func(b []byte) {
		t.Helper()
		if err := os.Remove(staged); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		if err := os.WriteFile(staged, b, 0o444); err != nil {
			t.Fatal(err)
		}
	}
	restage(raw)
	if _, err := Install(staged, images, rec, os.Getuid()); err == nil ||
		!strings.Contains(err.Error(), "is pulled already") ||
		strings.Contains(err.Error(), "<nil>") {
		t.Errorf("a second install of 2026.12.1 gave %v", err)
	}
	// a staged file whose bytes changed after the pull is refused
	other := recordOf(base(9), gz(t, base(9)))
	other.Version = "2026.12.2"
	if _, err := Install(staged, images, other, os.Getuid()); err == nil {
		t.Error("a staged file with the wrong sum installed")
	}
	if _, err := os.Stat(filepath.Join(images, "2026.12.2")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused install left its folder: %v", err)
	}
	// a staged file the pull user does not own is refused
	restage(raw)
	third := rec
	third.Version = "2026.12.3"
	if _, err := Install(staged, images, third, os.Getuid()+1); err == nil {
		t.Error("a staged file of another owner installed")
	}
	if err := Remove(images, rec.Version); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Read(images, rec.Version); err == nil {
		t.Error("a removed version reads")
	}
}

// TestPullSaysItCannotReadItsTarget names a stage the pull user cannot reach as unread, not taken
func TestPullSaysItCannotReadItsTarget(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads through any folder mode")
	}
	raw := base(64)
	blob := gz(t, raw)
	reg, c := serve(t, blob)
	state := filepath.Join(t.TempDir(), "state")
	stage := filepath.Join(state, "images", ".pull-x")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	// as /var/lib/bugnet-host is to a pull with none of bnimage's groups
	if err := os.Chmod(state, 0o640); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(state, 0o755) })
	err := Pull(context.Background(), recordOf(raw, blob), filepath.Join(stage, BaseFile), c, "")
	if err == nil || !strings.Contains(err.Error(), "cannot read") ||
		strings.Contains(err.Error(), "exists already") {
		t.Errorf("a pull behind a folder it cannot enter gave %v", err)
	}
	if reg.gets.Load() != 0 {
		t.Errorf("the pull asked the registry %d times first", reg.gets.Load())
	}
}

// stageBase writes raw as a pull leaves it and answers its path
func stageBase(t *testing.T, images string, raw []byte) string {
	t.Helper()
	stage := filepath.Join(images, ".pull-test")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(stage, BaseFile)
	if err := os.WriteFile(staged, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return staged
}

// TestInstallCopiesWhatItHashed keeps the installed base whole while a pull process still writes
func TestInstallCopiesWhatItHashed(t *testing.T) {
	raw := base(8)
	rec := recordOf(raw, gz(t, raw))
	images := t.TempDir()
	staged := stageBase(t, images, raw)
	// a descriptor a second pull of the same user opened before the install
	w, err := os.OpenFile(staged, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	path, err := Install(staged, images, rec, os.Getuid())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteAt(bytes.Repeat([]byte{0xee}, 512), 0); err != nil {
		t.Fatal(err)
	}
	// and a name swapped after the install
	if err := os.Remove(staged); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staged, base(9), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if sum(got) != rec.BaseSHA256 {
		t.Error("a write to the staged file reached the installed base")
	}
	var st unixStat
	if err := statOf(path, &st); err != nil {
		t.Fatal(err)
	}
	if st.nlink != 1 {
		t.Errorf("the installed base has %d names, the staged file one of them", st.nlink)
	}
}

// TestInstallLeavesHolesForZeros copies a mostly empty disk sparse, its bytes and size kept
func TestInstallLeavesHolesForZeros(t *testing.T) {
	raw := make([]byte, 8<<20)
	copy(raw[3<<20:], base(16))
	copy(raw[len(raw)-512:], base(1))
	rec := recordOf(raw, gz(t, raw))
	images := t.TempDir()
	path, err := Install(stageBase(t, images, raw), images, rec, os.Getuid())
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("the installed base differs from the staged one, %d of %d bytes", len(got),
			len(raw))
	}
	var st unixStat
	if err := statOf(path, &st); err != nil {
		t.Fatal(err)
	}
	switch held := st.blocks * 512; {
	case runtime.GOOS != "linux":
		t.Logf("off Linux the base holds %d bytes on disk, ext4's holes are checked on Linux", held)
	case held >= int64(len(raw)):
		t.Errorf("the base holds %d bytes on disk for %d of data in %d", held, 2*copyChunk,
			len(raw))
	}
}

// TestInstallIsWholeOrAbsent never leaves a version folder half made, and a start clears both dots
func TestInstallIsWholeOrAbsent(t *testing.T) {
	raw := base(8)
	images := t.TempDir()
	bad := recordOf(raw, gz(t, raw))
	bad.BaseSHA256 = sum([]byte("another base"))
	if _, err := Install(stageBase(t, images, raw), images, bad, os.Getuid()); err == nil {
		t.Fatal("a base of another sum installed")
	}
	for name := range entries(t, images) {
		if name != ".pull-test" {
			t.Errorf("the refused install left %s", name)
		}
	}
	// a FIFO at the staged name is refused at once, never waited on
	fifo := filepath.Join(images, ".pull-fifo")
	if err := os.Mkdir(fifo, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := mkfifo(filepath.Join(fifo, BaseFile)); err != nil {
		t.Fatal(err)
	}
	if _, err := Install(filepath.Join(fifo, BaseFile), images, recordOf(raw, gz(t, raw)),
		os.Getuid()); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("a FIFO at the staged name gave %v", err)
	}
	// what a crash in a pull or an install left goes at the next start, a pulled version stays
	if _, err := Install(stageBase(t, images, raw), images, recordOf(raw, gz(t, raw)),
		os.Getuid()); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(images, installPrefix+"crashed", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ClearStages(images); err != nil {
		t.Fatal(err)
	}
	if got := entries(t, images); len(got) != 1 || got["2026.12.1"] != fs.ModeDir {
		t.Errorf("after ClearStages the images folder holds %v", got)
	}
	if _, _, err := Read(images, "2026.12.1"); err != nil {
		t.Errorf("the pulled version no longer reads: %v", err)
	}
}
