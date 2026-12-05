// Package images pulls an image version's self base disk by its digest and keeps it read-only
// The pull runs as bnimage and writes one file, Install hands it to root (spec 4.2, R32)
package images

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// Where CI's self-base job pushes each base, one gzip blob per version and channel
const (
	Registry   = "https://ghcr.io"
	Repository = "bugnet-sh/bugnet-self-base"
)

// The files of one version's folder, the base disk and the record it was pulled by
const (
	BaseFile   = "base.ext4"
	RecordFile = "record.json"
)

// Dir holds a folder per pulled version, on the root disk beside the templates
const Dir = "/var/lib/bugnet-host/images"

// TokenEnv names the read-only registry token in host.env, empty for a public package
const TokenEnv = "BUGNET_IMAGE_TOKEN"

// Caps of one pull, a base disk being a few GiB
var (
	maxBlobBytes int64 = 16 << 30
	maxBaseBytes int64 = 64 << 30
)

// tokenWait bounds the registry's token answer, maxTokenBytes its size
const (
	tokenWait     = 30 * time.Second
	maxTokenBytes = 64 << 10
	sector        = 512
)

// Record is what CI's build record says of a version's self base (spec 4.2)
type Record struct {
	Version      string `json:"version"`
	Digest       string `json:"digest"`
	BaseSHA256   string `json:"base_sha256"`
	BlobSHA256   string `json:"blob_sha256"`
	KernelSHA256 string `json:"kernel_sha256"`
}

var (
	hexRE    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	digestRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// Check refuses a record with a malformed field, or whose digest is not its blob's
func (r Record) Check() error {
	switch {
	case !records.ValidImageVersion(r.Version):
		return fmt.Errorf("images: version %q is not like 2026.12.1", r.Version)
	case !digestRE.MatchString(r.Digest):
		return fmt.Errorf("images: digest %q is not sha256: and 64 hex", r.Digest)
	case !hexRE.MatchString(r.BaseSHA256) || !hexRE.MatchString(r.BlobSHA256) ||
		!hexRE.MatchString(r.KernelSHA256):
		return errors.New("images: a SHA-256 of the record is not 64 lowercase hex")
	case r.Digest != "sha256:"+r.BlobSHA256:
		return errors.New("images: the digest is not the blob's SHA-256")
	}
	return nil
}

// Pull runs as bnimage, fetches the blob by digest, gunzips it, checks both SHA-256, stores it
// read-only
func Pull(ctx context.Context, rec Record, dst string, c *http.Client, token string) error {
	if err := rec.Check(); err != nil {
		return err
	}
	if !filepath.IsAbs(dst) || filepath.Clean(dst) != dst {
		return fmt.Errorf("images: %q is not a clean absolute path", dst)
	}
	if _, err := os.Lstat(dst); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("images: %s exists already, a base is pulled once: %v", dst, err)
	}
	body, err := fetch(ctx, c, rec.Digest, token)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	f, err := tempBeside(dst)
	if err != nil {
		return err
	}
	err = unpack(body, f, rec)
	if err == nil {
		err = f.Chmod(0o444)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		// a rename over nothing, so a link planted at dst after the check is never followed
		err = noReplace(f.Name(), dst)
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return err
	}
	return syncDir(filepath.Dir(dst))
}

// unpack gunzips one gzip member into f, both sums and both caps checked
func unpack(body io.Reader, f *os.File, rec Record) error {
	blobSum, baseSum := sha256.New(), sha256.New()
	// gzip reads ahead from a reader of its own, so this one is its and is read on after it
	blob := bufio.NewReader(&capped{r: io.TeeReader(body, blobSum), left: maxBlobBytes,
		what: "the blob"})
	zr, err := gzip.NewReader(blob)
	if err != nil {
		return fmt.Errorf("images: the blob is not gzip: %w", err)
	}
	zr.Multistream(false)
	base := &capped{r: zr, left: maxBaseBytes, what: "the base"}
	n, err := io.Copy(io.MultiWriter(f, baseSum), base)
	if err != nil {
		return fmt.Errorf("images: unpack: %w", err)
	}
	// one member and nothing after it, the blob read to its end for its own sum
	if rest, err := io.Copy(io.Discard, blob); err != nil || rest != 0 {
		return fmt.Errorf("images: %d bytes follow the gzip member: %v", rest, err)
	}
	switch {
	case n == 0 || n%sector != 0:
		return fmt.Errorf("images: the base holds %d bytes, not whole sectors", n)
	case hexOf(blobSum) != rec.BlobSHA256:
		return fmt.Errorf("images: the blob is %s, the record %s", hexOf(blobSum), rec.BlobSHA256)
	case hexOf(baseSum) != rec.BaseSHA256:
		return fmt.Errorf("images: the base is %s, the record %s", hexOf(baseSum), rec.BaseSHA256)
	}
	return nil
}

func hexOf(h hash.Hash) string { return hex.EncodeToString(h.Sum(nil)) }

// capped reads at most left bytes and fails past them
type capped struct {
	r    io.Reader
	left int64
	what string
}

func (c *capped) Read(p []byte) (int, error) {
	if int64(len(p)) > c.left+1 {
		p = p[:c.left+1]
	}
	n, err := c.r.Read(p)
	c.left -= int64(n)
	if c.left < 0 {
		return n, fmt.Errorf("images: %s is over its cap", c.what)
	}
	return n, err
}

// fetch GETs the blob, answering the registry's bearer challenge once
func fetch(ctx context.Context, c *http.Client, digest, token string) (io.ReadCloser, error) {
	u := Registry + "/v2/" + Repository + "/blobs/" + digest
	resp, err := get(ctx, c, u, "")
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		challenge := resp.Header.Get("WWW-Authenticate")
		_ = resp.Body.Close()
		bearer, err := registryToken(ctx, c, challenge, token)
		if err != nil {
			return nil, err
		}
		if resp, err = get(ctx, c, u, bearer); err != nil {
			return nil, err
		}
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("images: GET the blob %s answered %s", digest, resp.Status)
	}
	return resp.Body, nil
}

func get(ctx context.Context, c *http.Client, u, bearer string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, fmt.Errorf("images: GET %s: %w", u, err)
	}
	return resp, nil
}

// registryToken trades the challenge for a pull token, with the read token as its password
func registryToken(ctx context.Context, c *http.Client, challenge, token string) (string,
	error) {
	params, err := bearerParams(challenge)
	if err != nil {
		return "", err
	}
	realm, err := url.Parse(params["realm"])
	if err != nil || realm.Scheme != "https" {
		return "", fmt.Errorf("images: the token realm %q is not https", params["realm"])
	}
	q := realm.Query()
	q.Set("scope", "repository:"+Repository+":pull")
	if params["service"] != "" {
		q.Set("service", params["service"])
	}
	realm.RawQuery = q.Encode()
	ctx, cancel := context.WithTimeout(ctx, tokenWait)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, realm.String(), nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.SetBasicAuth("bugnet", token)
	}
	resp, err := c.Do(req)
	if err != nil {
		return "", fmt.Errorf("images: the registry token: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("images: the registry token answered %s", resp.Status)
	}
	var t struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxTokenBytes)).Decode(&t); err != nil {
		return "", fmt.Errorf("images: the registry token: %w", err)
	}
	if t.Token == "" {
		t.Token = t.AccessToken
	}
	if t.Token == "" {
		return "", errors.New("images: the registry gave no token")
	}
	return t.Token, nil
}

// bearerParams reads a Bearer challenge's realm, service and scope
func bearerParams(challenge string) (map[string]string, error) {
	scheme, rest, ok := strings.Cut(challenge, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return nil, fmt.Errorf("images: the registry asks for %q, not a bearer token", scheme)
	}
	// the parameters read as a media type's, quoted values and commas alike
	_, params, err := mime.ParseMediaType("x/y; " + strings.ReplaceAll(rest, ",", ";"))
	if err != nil || params["realm"] == "" {
		return nil, fmt.Errorf("images: the challenge %q names no realm", challenge)
	}
	return params, nil
}

// tempBeside makes an empty file of its own beside path, never through a link
func tempBeside(path string) (*os.File, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return nil, err
	}
	p := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+"-"+hex.EncodeToString(b))
	return os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL|noFollow, 0o600)
}

// Install hands a staged base the pull user made to root, checked again, 0444, in its folder
func Install(staged, dir string, rec Record, owner int) (string, error) {
	if err := rec.Check(); err != nil {
		return "", err
	}
	f, err := os.OpenFile(staged, os.O_RDONLY|noFollow, 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	if err := ownedBy(f, owner); err != nil {
		return "", err
	}
	// root's from here, so the pull user can no longer write what is checked next
	if err := takeFile(f); err != nil {
		return "", err
	}
	sum := sha256.New()
	n, err := io.Copy(sum, f)
	if err != nil {
		return "", err
	}
	if n == 0 || n%sector != 0 || hexOf(sum) != rec.BaseSHA256 {
		return "", fmt.Errorf("images: the staged base is %s of %d bytes, the record %s",
			hexOf(sum), n, rec.BaseSHA256)
	}
	vdir := filepath.Join(dir, rec.Version)
	if err := os.Mkdir(vdir, 0o755); err != nil {
		return "", fmt.Errorf("images: %s is pulled already or its folder fails: %w", rec.Version,
			err)
	}
	base := filepath.Join(vdir, BaseFile)
	err = writeRecord(filepath.Join(vdir, RecordFile), rec)
	if err == nil {
		err = noReplace(staged, base)
	}
	if err == nil {
		err = syncDir(vdir)
	}
	if err != nil {
		return "", errors.Join(err, os.RemoveAll(vdir))
	}
	// the core read the base to check it, so its pages leave before the cache group reads it
	return base, errors.Join(syncDir(dir), DropCache(base))
}

func writeRecord(path string, rec Record) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|noFollow, 0o444)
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

// Read reads a pulled version's record and names its base, refusing a record of another version
func Read(dir, version string) (Record, string, error) {
	if !records.ValidImageVersion(version) {
		return Record{}, "", fmt.Errorf("images: version %q is not like 2026.12.1", version)
	}
	vdir := filepath.Join(dir, version)
	f, err := os.OpenFile(filepath.Join(vdir, RecordFile), os.O_RDONLY|noFollow, 0)
	if err != nil {
		return Record{}, "", fmt.Errorf("images: %s is not pulled: %w", version, err)
	}
	defer func() { _ = f.Close() }()
	var rec Record
	dec := json.NewDecoder(io.LimitReader(f, maxTokenBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return Record{}, "", fmt.Errorf("images: the record of %s: %w", version, err)
	}
	if err := rec.Check(); err != nil {
		return Record{}, "", err
	}
	if rec.Version != version {
		return Record{}, "", fmt.Errorf("images: the folder %s holds the record of %s", version,
			rec.Version)
	}
	base := filepath.Join(vdir, BaseFile)
	fi, err := os.Lstat(base)
	if err != nil {
		return Record{}, "", err
	}
	if !fi.Mode().IsRegular() {
		return Record{}, "", fmt.Errorf("images: %s is not a regular file", base)
	}
	return rec, base, nil
}

// Remove deletes a version's base and record, which no volume may read through any more
func Remove(dir, version string) error {
	if !records.ValidImageVersion(version) {
		return fmt.Errorf("images: version %q is not like 2026.12.1", version)
	}
	if err := os.RemoveAll(filepath.Join(dir, version)); err != nil {
		return err
	}
	return syncDir(dir)
}

// Stage makes a fresh folder in dir owned by uid, where the pull as that uid writes its file
func Stage(dir string, uid, gid int) (string, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", err
	}
	p := filepath.Join(dir, ".pull-"+hex.EncodeToString(b))
	if err := os.Mkdir(p, 0o700); err != nil {
		return "", err
	}
	if err := os.Chown(p, uid, gid); err != nil {
		return "", errors.Join(err, os.Remove(p))
	}
	return p, nil
}

// ClearStages removes the stage folders a pull left, none of which a live pull holds at start
func ClearStages(dir string) error {
	es, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range es {
		if strings.HasPrefix(e.Name(), ".pull-") {
			errs = append(errs, os.RemoveAll(filepath.Join(dir, e.Name())))
		}
	}
	return errors.Join(errs...)
}

func syncDir(dir string) error {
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

// noFollow opens a file only when its last step is no link
const noFollow = unix.O_NOFOLLOW

// noReplace moves src to dst only while nothing is at dst, a link there never followed
func noReplace(src, dst string) error {
	if err := os.Link(src, dst); err != nil {
		return fmt.Errorf("images: %w", err)
	}
	return os.Remove(src)
}

// ownedBy refuses a file that is not a regular file of owner with one name
func ownedBy(f *os.File, owner int) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		return fmt.Errorf("images: %s is not a regular file", f.Name())
	case int(st.Uid) != owner:
		return fmt.Errorf("images: %s is uid %d's, the pull ran as %d", f.Name(), st.Uid, owner)
	case st.Nlink != 1:
		return fmt.Errorf("images: %s has %d names", f.Name(), st.Nlink)
	}
	return nil
}

// takeFile makes the file the core's own and read-only, root's in production
func takeFile(f *os.File) error {
	if err := f.Chown(os.Geteuid(), os.Getegid()); err != nil {
		return err
	}
	return f.Chmod(0o444)
}
