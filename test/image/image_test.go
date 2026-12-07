// Package image_test builds the Bugnet base image in Docker, CP 19.15.2
package image_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/image"
)

// platform is the one build.sh builds for and the payload runner runs on
const platform = "linux/amd64"

// base2204 is the Ubuntu 22.04 image of 2026-10-20, no newer than APT_SNAPSHOT as apt needs
const base2204 = "ubuntu:22.04@sha256:" +
	"076e7bf82319619f28dd0aa9c02ab34b055ad37100395b4f49a2ffba04fb5e11"

func eq[T comparable](t *testing.T, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func needDocker(t *testing.T) {
	t.Helper()
	if os.Getenv("BUGNET_TEST_DOCKER") != "1" {
		t.Skip("set BUGNET_TEST_DOCKER=1 to build the image")
	}
}

// testCA writes a throwaway CA certificate named as a build expects and returns its path and
// its SHA-256, which the build takes from the environment
func testCA(t *testing.T, extra string) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "bugnet test ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	b := append([]byte(extra), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	path := filepath.Join(t.TempDir(), "bugnet-egress-v1.crt")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return path, hex.EncodeToString(sum[:])
}

// hostCABundle returns the build host's CA bundle, which build.sh lends apt as apt-ca.pem
func hostCABundle(t *testing.T) string {
	t.Helper()
	for _, p := range []string{"/etc/ssl/certs/ca-certificates.crt", "/etc/ssl/cert.pem"} {
		if fi, err := os.Stat(p); err == nil && fi.Size() > 0 {
			return p
		}
	}
	t.Fatal("this host has no CA bundle to lend apt")
	return ""
}

// pin returns the value of key in deploy/image/pins.conf
func pin(t *testing.T, key string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy/image/pins.conf"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, key+"="); ok && v != "" {
			return v
		}
	}
	t.Fatalf("pins.conf has no %s", key)
	return ""
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// localTag is a tag of this build alone, removed when the test ends, so runs at once never share
func localTag(t *testing.T) string {
	t.Helper()
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	tag := "bugnet-base-test:" + hex.EncodeToString(b)
	t.Cleanup(func() { _ = exec.Command("docker", "image", "rm", tag).Run() })
	return tag
}

// build runs build.sh with --no-push and returns the local tag and the combined output
func build(t *testing.T, extra string, env ...string) (string, string, error) {
	t.Helper()
	ca, sum := testCA(t, extra)
	cmd := exec.Command(filepath.Join(repoRoot(t), "deploy/image/build.sh"),
		"--channel", "dev", "--ca", ca, "--no-push")
	cmd.Dir = repoRoot(t)
	own := []string{"CA_SHA256_DEV_V1=" + sum, "BUGNET_LOCAL_TAG=" + localTag(t)}
	cmd.Env = append(os.Environ(), append(own, env...)...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	return lines[len(lines)-1], out.String(), err
}

func buildImage(t *testing.T, env ...string) string {
	t.Helper()
	tag, out, err := build(t, "", env...)
	if err != nil {
		t.Fatalf("build.sh: %v\n%s", err, out)
	}
	return tag
}

func run(t *testing.T, tag, script string) string {
	t.Helper()
	var stderr bytes.Buffer
	cmd := exec.Command("docker", "run", "--rm", "--platform", platform, "--network", "none",
		"--entrypoint", "sh", tag, "-c", script)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v\n%s%s", script, err, out, stderr.Bytes())
	}
	return strings.TrimSpace(string(out))
}

// nftNoNetlink is the error of nft under an emulator that refuses it the netfilter netlink socket
const nftNoNetlink = "Netlink socket: Protocol not supported"

// nftCheck returns a shell check of nft, or of its libraries where nft has no netlink socket
func nftCheck(t *testing.T, tag string) string {
	t.Helper()
	out, err := exec.Command("docker", "run", "--rm", "--platform", platform, "--network", "none",
		"--entrypoint", "nft", tag, "--version").CombinedOutput()
	if err == nil {
		return "nft --version >/dev/null"
	}
	if !strings.Contains(string(out), nftNoNetlink) {
		t.Fatalf("nft --version: %v\n%s", err, out)
	}
	t.Logf("nft cannot open its netlink socket here, so only its libraries are checked\n%s", out)
	return `n="$(command -v nft)" && ldd "$n" >/dev/null && ! ldd "$n" | grep -q 'not found'`
}

func manifestIn(t *testing.T, tag string) image.Manifest {
	t.Helper()
	m, err := image.Parse([]byte(run(t, tag, "cat "+image.ManifestPath)))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// checkSBXServer checks the sbx-server hf's baked mode runs, root's alone and the pinned build
func checkSBXServer(t *testing.T, tag string, m image.Manifest) {
	t.Helper()
	sum := pin(t, "SBX_SERVER_SHA256_AMD64")
	eq(t, run(t, tag, "stat -c '%a %U %G' "+image.SBXServerPath), "755 root root")
	eq(t, run(t, tag, "sha256sum "+image.SBXServerPath), sum+"  "+image.SBXServerPath)
	eq(t, run(t, tag, "echo '"+sum+"  "+image.SBXServerPath+"' | sha256sum -c -"),
		image.SBXServerPath+": OK")
	eq(t, len(m.SBXServerSHA256), 1)
	eq(t, m.SBXServerSHA256["amd64"], sum)
}

func TestImageBuildsAndPassesItsScan(t *testing.T) {
	needDocker(t)
	tag := buildImage(t)
	m := manifestIn(t, tag)
	eq(t, m.OS, "ubuntu-24.04")
	eq(t, m.Tools["python3"], "3.12")
	eq(t, run(t, tag, "locale -a | grep -x C.utf8"), "C.utf8")
	eq(t, run(t, tag, "ls /etc/ssh/ssh_host_* 2>/dev/null | wc -l"), "0")
	eq(t, run(t, tag, "printf 'é\\n' | column -t >/dev/null && echo ok"), "ok")
	// The OCI image leaves ssh disabled, not masked, since finish masks it after E2B's provisioning
	eq(t, run(t, tag, "ls /etc/systemd/system/ssh.service /etc/systemd/system/ssh.socket "+
		"/etc/systemd/system/multi-user.target.wants/ssh.service "+
		"/etc/systemd/system/sockets.target.wants/ssh.socket 2>/dev/null | wc -l"), "0")
	eq(t, run(t, tag, nftCheck(t, tag)+" && hf version >/dev/null && "+
		"pnpm --version >/dev/null && python3 --version >/dev/null && echo ok"), "ok")
	// The base image ships /root/.bashrc and /root/.profile, which the build leaves as they are
	eq(t, run(t, tag, "find /root /tmp -type f ! -path /root/.bashrc ! -path /root/.profile"), "")
	dotfiles := "sha256sum /root/.bashrc /root/.profile"
	eq(t, run(t, tag, dotfiles), run(t, pin(t, "BASE_IMAGE"), dotfiles))
	eq(t, run(t, tag, "ls /var/lib/apt/lists | wc -l"), "0")
	eq(t, run(t, tag, `. /etc/bugnet/image.env; export LANG LC_ALL; `+
		`printf 'é\n' | column -t >/dev/null && echo ok`), "ok")
	checkSBXServer(t, tag, m)
	// The same inputs give the same tools
	eq(t, manifestIn(t, buildImage(t)).Tools["node"], m.Tools["node"])
	again := manifestIn(t, buildImage(t))
	for tool, v := range m.Tools {
		eq(t, again.Tools[tool], v)
	}
}

func TestUbuntu2204BaseKeepsPython312(t *testing.T) {
	needDocker(t)
	tag := buildImage(t, "BUGNET_BASE_IMAGE="+base2204)
	m := manifestIn(t, tag)
	eq(t, m.OS, "ubuntu-22.04")
	eq(t, m.Tools["python3"], "3.12")
}

func TestPlantedTokenFailsThePayloadScanWithoutItsValue(t *testing.T) {
	needDocker(t)
	value := "ghp_" + strings.Repeat("Xy7", 10)
	_, out, err := build(t, "# "+value+"\n")
	if err == nil {
		t.Fatal("the build passed with a token in its payload")
	}
	if strings.Contains(out, value) {
		t.Fatal("the build printed the planted value")
	}
	eq(t, strings.Count(out, "shape github"), 1)
}

func TestBoatTargetKeepsTheSSHUnits(t *testing.T) {
	needDocker(t)
	root := repoRoot(t)
	ca, sum := testCA(t, "")
	// A Boat snapshot holds the same sbx-server as the OCI image, recorded in its manifest
	sbx := pin(t, "SBX_SERVER_SHA256_AMD64")
	script := `set -e; mkdir /p; cp /payload/* /p/; echo CA_SHA256_DEV_V1=` + sum +
		` >> /p/pins.conf; /p/setup-image.sh build --target boat --channel dev --inputs ` +
		strings.Repeat("0", 64) + `; test ! -L /etc/systemd/system/ssh.service; ` +
		`test "$(stat -c '%a %U %G' ` + image.SBXServerPath + `)" = "755 root root"; ` +
		`echo '` + sbx + `  ` + image.SBXServerPath + `' | sha256sum -c - >/dev/null; ` +
		`test "$(jq -r .sbx_server_sha256.amd64 ` + image.ManifestPath + `)" = ` + sbx +
		`; echo kept`
	payload := t.TempDir()
	runner := filepath.Join(root, "..", "run", "dist", "bugnet-run-linux-amd64")
	for src, dst := range map[string]string{
		filepath.Join(root, "deploy/image/setup-image.sh"): "setup-image.sh",
		filepath.Join(root, "deploy/image/pins.conf"):      "pins.conf",
		filepath.Join(root, "deploy/image/VERSION"):        "VERSION",
		runner:          "bugnet-run-linux-amd64",
		ca:              "bugnet-egress-v1.crt",
		hostCABundle(t): "apt-ca.pem",
	} {
		b, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(payload, dst), b, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	out, err := exec.Command("docker", "run", "--rm", "--platform", platform,
		"-v", payload+":/payload:ro", pin(t, "BASE_IMAGE"), "bash", "-c", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.HasSuffix(strings.TrimSpace(string(out)), "kept") {
		t.Fatalf("output %s", out)
	}
}

// TestFinishTargetSelf finishes the image for the self provider with no network, as CI does
func TestFinishTargetSelf(t *testing.T) {
	needDocker(t)
	tag := buildImage(t)
	resolvers := strings.Fields(strings.Trim(pin(t, "SELF_RESOLVERS"), `"`))
	eq(t, len(resolvers), 2)
	// one container finishes and reads, since a container mounts its own resolver, name and hosts
	script := `set -e
/usr/local/lib/bugnet/setup-image.sh finish --target self >/dev/null
echo "resolv=$(grep '^nameserver ' /etc/resolv.conf | cut -d' ' -f2 | tr '\n' ' ')"
echo "init=$(readlink /sbin/bugnet-init)"
echo "init_runs=$(test -x /sbin/bugnet-init && echo yes)"
echo "host_keys=$(ls /etc/ssh/ssh_host_* 2>/dev/null | wc -l)"
echo "seed=$(test -e /var/lib/systemd/random-seed && echo left || echo gone)"
echo "machine_id=$(stat -c '%s %a' /etc/machine-id)"
echo "hostname=$(cat /etc/hostname)"
echo "hosts=$(grep -cx '127.0.1.1 bugnet' /etc/hosts)"
echo "tmp=$(stat -c '%a' /tmp) $(find /tmp -mindepth 1 | wc -l)"
echo "target=$(jq -r .target /etc/bugnet/image.json)"
cat /etc/bugnet/image.json >/tmp/manifest.json
echo "manifest=$(jq -c . /tmp/manifest.json)"
rm /tmp/manifest.json`
	var stderr bytes.Buffer
	cmd := exec.Command("docker", "run", "--rm", "--platform", platform, "--network", "none",
		"--entrypoint", "bash", tag, "-c", script)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("finish --target self: %v\n%s%s", err, out, stderr.Bytes())
	}
	got := map[string]string{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		k, v, _ := strings.Cut(line, "=")
		got[k] = v
	}
	eq(t, got["resolv"], strings.Join(resolvers, " ")+" ")
	eq(t, got["init"], image.RunnerPath)
	eq(t, got["init_runs"], "yes")
	eq(t, got["host_keys"], "0")
	eq(t, got["seed"], "gone")
	eq(t, got["machine_id"], "0 444")
	eq(t, got["hostname"], "bugnet")
	eq(t, got["hosts"], "1")
	eq(t, got["tmp"], "1777 0")
	eq(t, got["target"], "self")
	m, err := image.Parse([]byte(got["manifest"]))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, m.Target, "self")
	eq(t, m.Version, strings.TrimSpace(readFile(t, filepath.Join(repoRoot(t),
		"deploy/image/VERSION"))))
	// The tool probe ran with no network, so it measured what the image holds
	eq(t, m.Tools["python3"], "3.12")
	checkSBXServer(t, tag, m)
}

// TestSelfEtcNeverFollowsALink writes the three files over links of an exported tree in place
func TestSelfEtcNeverFollowsALink(t *testing.T) {
	needDocker(t)
	root := repoRoot(t)
	script := `set -e
mkdir -p /tree/etc /outside
echo keep >/outside/resolv.conf
ln -s /outside/resolv.conf /tree/etc/resolv.conf
ln -s /outside/hostname /tree/etc/hostname
bash /image/setup-image.sh self-etc --root /tree
echo "outside=$(cat /outside/resolv.conf) $(ls /outside | wc -l)"
echo "links=$(find /tree/etc -type l | wc -l)"
echo "hostname=$(cat /tree/etc/hostname)"
echo "resolv=$(grep -c '^nameserver ' /tree/etc/resolv.conf)"`
	out, err := exec.Command("docker", "run", "--rm", "--network", "none",
		"-v", filepath.Join(root, "deploy/image")+":/image:ro", pin(t, "BASE_IMAGE"),
		"bash", "-c", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{"outside=keep 1", "links=0", "hostname=bugnet", "resolv=2"} {
		if !strings.Contains(string(out), want+"\n") && !strings.HasSuffix(string(out), want) {
			t.Errorf("self-etc gave\n%s\nwant %s", out, want)
		}
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
