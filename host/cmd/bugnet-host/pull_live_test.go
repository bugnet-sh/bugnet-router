//go:build linux

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
)

// pullStubFile names the registry stub beside a test binary the live pull test starts as bnimage
const pullStubFile = "pull-stub.json"

// pullStub is where the stub registry listens and the CA its certificate for ghcr.io chains to
type pullStub struct {
	Addr string `json:"addr"`
	CA   []byte `json:"ca"`
}

// init runs this binary as the pull kind with its registry the stub, when the live test starts it
func init() {
	if len(os.Args) < 2 || os.Args[1] != pullKind {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		os.Exit(1)
	}
	b, err := os.ReadFile(filepath.Join(filepath.Dir(exe), pullStubFile))
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var stub pullStub
	if err := json.Unmarshal(b, &stub); err != nil {
		os.Exit(1)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(stub.CA)
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots},
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, stub.Addr)
		}}
	os.Exit(pullMain(context.Background(), os.Args[2:], os.Stderr, &http.Client{Transport: tr}))
}

// stubRegistry serves one blob as ghcr.io does, behind its bearer challenge
func stubRegistry(t *testing.T, blob []byte) (pullStub, func() int) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ghcr"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"ghcr.io"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(blob)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	var gets atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "stub-token"})
	})
	mux.HandleFunc("/v2/"+images.Repository+"/blobs/"+digest, func(w http.ResponseWriter,
		r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer stub-token" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="https://ghcr.io/token",`+
				`service="ghcr.io",scope="repository:`+images.Repository+`:pull"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		gets.Add(1)
		_, _ = w.Write(blob)
	})
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der},
			PrivateKey: key}}}}
	go func() { _ = srv.ServeTLS(ln, "", "") }()
	t.Cleanup(func() { _ = srv.Close() })
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return pullStub{Addr: ln.Addr().String(), CA: ca}, func() int { return int(gets.Load()) }
}

// TestPullAsTheUserReachesTheStateFolder pulls as bnimage through the production folder modes
func TestPullAsTheUserReachesTheStateFolder(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" || os.Geteuid() != 0 {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	cred, err := pullIDs()
	if err != nil {
		t.Fatal(err)
	}
	grp, err := user.LookupGroup("bugnet-host")
	if err != nil {
		t.Fatal(err)
	}
	hostGID, _ := strconv.Atoi(grp.Gid)
	if !slices.Contains(cred.groups, uint32(hostGID)) {
		t.Fatalf("%s's groups %v lack bugnet-host %d", pullUser, cred.groups, hostGID)
	}
	if err := os.MkdirAll("/var/tmp/bugnet-host-test", 0o755); err != nil {
		t.Fatal(err)
	}
	work, err := os.MkdirTemp("/var/tmp/bugnet-host-test", "pull-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(work) })
	if err := os.Chmod(work, 0o755); err != nil {
		t.Fatal(err)
	}
	// the pull user runs a copy of this binary, the stub's address and CA beside it
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(work, "bugnet-host")
	if err := copyExe(self, exe); err != nil {
		t.Fatal(err)
	}
	raw := bytes.Repeat([]byte("bugnet-base-sector\x00"), (1<<20)/19+1)[:1<<20]
	var blob bytes.Buffer
	zw := gzip.NewWriter(&blob)
	if _, err := zw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	stub, gets := stubRegistry(t, blob.Bytes())
	b, err := json.Marshal(stub)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, pullStubFile), b, 0o644); err != nil {
		t.Fatal(err)
	}
	rawSum, blobSum := sha256.Sum256(raw), sha256.Sum256(blob.Bytes())
	rec := images.Record{Version: "0000.00.2", BaseSHA256: hex.EncodeToString(rawSum[:]),
		BlobSHA256: hex.EncodeToString(blobSum[:]), KernelSHA256: strings.Repeat("ab", 32)}
	rec.Digest = "sha256:" + rec.BlobSHA256
	// the state folder and its images folder as setup-host.sh and the core make them
	state := filepath.Join(work, "state")
	imagesDir := filepath.Join(state, "images")
	if err := os.Mkdir(state, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(state, 0, hostGID); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(imagesDir, 0o711); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(imagesDir, 0o711); err != nil {
		t.Fatal(err)
	}
	b8 := make([]byte, 4)
	_, _ = io.ReadFull(rand.Reader, b8)
	parent := cgroup.Root + "/bugnet-host-pull-t" + hex.EncodeToString(b8)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = (&cgroup.Group{Path: parent}).Remove() })
	stage, err := images.Stage(imagesDir, cred.uid, cred.gid)
	if err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(stage, images.BaseFile)
	ctx := context.Background()

	// with none of its groups the pull cannot enter the state folder, as before the fix
	bare := pullCred{uid: cred.uid, gid: cred.gid}
	err = pullAs(ctx, exe, parent, rec, staged, bare)
	t.Logf("the pull with no groups: %v", err)
	if err == nil || !strings.Contains(err.Error(), "cannot read") {
		t.Errorf("a pull with no groups gave %v, want it unable to read its stage", err)
	}
	if gets() != 0 {
		t.Errorf("the refused pull fetched the blob %d times", gets())
	}
	// with its own groups it writes its file, which the core copies as root's
	start := time.Now()
	if err := pullAs(ctx, exe, parent, rec, staged, cred); err != nil {
		t.Fatalf("the pull as %s: %v", pullUser, err)
	}
	t.Logf("pulled %d bytes as %s in %v", len(raw), pullUser, time.Since(start).Round(
		time.Millisecond))
	fi, err := os.Lstat(staged)
	if err != nil {
		t.Fatal(err)
	}
	if st := fi.Sys().(*syscall.Stat_t); int(st.Uid) != cred.uid || fi.Mode().Perm() != 0o444 {
		t.Errorf("the staged base is uid %d mode %v", st.Uid, fi.Mode())
	}
	base, err := images.Install(staged, imagesDir, rec, cred.uid)
	if err != nil {
		t.Fatal(err)
	}
	fi, err = os.Lstat(base)
	if err != nil {
		t.Fatal(err)
	}
	if st := fi.Sys().(*syscall.Stat_t); st.Uid != 0 || fi.Mode().Perm() != 0o444 {
		t.Errorf("the installed base is uid %d mode %v", st.Uid, fi.Mode())
	}
	if got, _, err := images.Read(imagesDir, rec.Version); err != nil || got != rec {
		t.Errorf("the installed version reads %+v %v", got, err)
	}
	// each pull's group is gone, none of its processes left
	es, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if e.IsDir() {
			t.Errorf("the pull left its group %s", e.Name())
		}
	}
}

// copyExe copies the test binary where the pull user may run it
func copyExe(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
