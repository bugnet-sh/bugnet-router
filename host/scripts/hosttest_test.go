package scripts

import (
	"bufio"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
)

const (
	pinsFile     = "../../deploy/host/pins.conf"
	kernelBuilds = "../../deploy/kernel/builds"
	// fcVersion is what the live test expects firecracker --version to name
	fcVersion = "v1.18.0"
)

// readPins reads pins.conf as host-test.sh does, KEY=value lines and nothing run
func readPins(t *testing.T, path string) map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	pins := map[string]string{}
	line := regexp.MustCompile(`^([A-Z0-9_]+)=(.*)$`)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if m := line.FindStringSubmatch(sc.Text()); m != nil {
			pins[m[1]] = strings.Trim(m[2], `"`)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return pins
}

// dryRun runs host-test.sh --dry-run with a cache and SSH target of the test's own
func dryRun(t *testing.T, script string, args ...string) (string, error) {
	t.Helper()
	return dryRunWith(t, nil, script, args...)
}

// dryRunWith is dryRun with env added after the test's own settings
func dryRunWith(t *testing.T, env []string, script string, args ...string) (string, error) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is not installed")
	}
	cmd := exec.Command(bash, append([]string{script, "--dry-run"}, args...)...)
	cmd.Env = append(os.Environ(), "BUGNET_HOST_TEST_CACHE="+t.TempDir(),
		"BUGNET_HOST_SSH=-o BatchMode=yes tester@192.0.2.10", "BUGNET_HOST_TEST_TIMEOUT=",
		"BUGNET_HOST_LONG=")
	cmd.Env = append(cmd.Env, env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestPinsMatchKernelRecord(t *testing.T) {
	pins := readPins(t, pinsFile)
	hex64 := regexp.MustCompile(`^[0-9a-f]{64}$`)
	for _, k := range []string{"FC_TGZ_SHA256", "FIRECRACKER_SHA256", "JAILER_SHA256",
		"KERNEL_SHA256"} {
		if !hex64.MatchString(pins[k]) {
			t.Errorf("%s is %q, not 64 hex", k, pins[k])
		}
	}
	if pins["FC_VERSION"] != fcVersion || !strings.Contains(pins["FC_URL"],
		"/releases/download/"+fcVersion+"/firecracker-"+fcVersion+"-x86_64.tgz") {
		t.Errorf("FC_VERSION %q and FC_URL %q disagree with %s", pins["FC_VERSION"],
			pins["FC_URL"], fcVersion)
	}
	b, err := os.ReadFile(filepath.Join(kernelBuilds, pins["KERNEL_TAG"]+".json"))
	if err != nil {
		t.Fatalf("no record for KERNEL_TAG: %v", err)
	}
	var rec struct {
		VmlinuxSHA256 string `json:"vmlinux_sha256"`
	}
	if err := json.Unmarshal(b, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.VmlinuxSHA256 != pins["KERNEL_SHA256"] {
		t.Errorf("KERNEL_SHA256 %s, the record of %s says %s", pins["KERNEL_SHA256"],
			pins["KERNEL_TAG"], rec.VmlinuxSHA256)
	}
}

func TestHostTestDryRunOrder(t *testing.T) {
	out, err := dryRun(t, "host-test.sh", "./internal/records", "Put|All")
	if err != nil {
		t.Fatalf("dry run: %v\n%s", err, out)
	}
	pins := readPins(t, pinsFile)
	steps := []string{
		"+ curl -fsSL --proto =https -o <.fc>/fc.tgz " + pins["FC_URL"],
		"+ check <.fc>/fc.tgz " + pins["FC_TGZ_SHA256"],
		"firecracker-" + fcVersion + "-x86_64 " + pins["FIRECRACKER_SHA256"],
		"jailer-" + fcVersion + "-x86_64 " + pins["JAILER_SHA256"],
		"+ gh release download " + pins["KERNEL_TAG"] + " -R " + pins["KERNEL_REPO"] + " -p " +
			pins["KERNEL_ASSET"],
		"+ check <.kernel>/" + pins["KERNEL_ASSET"] + " " + pins["KERNEL_SHA256"],
		"+ env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c -o " +
			"<bugnet-host-test>/pkg.test ./internal/records",
		"+ env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -C <run> -trimpath " +
			"-o <bugnet-host-test>/bugnet-run ./cmd/bugnet-run",
		"+ cp -R <dir> <bugnet-host-test>/pkg",
		"/../../deploy/host <bugnet-host-test>/deploy-host",
		"| ssh -o BatchMode=yes tester@192.0.2.10 host-test.sh --remote",
		"+ lock /run/lock/bugnet-host-test.lock",
		"+ sudo -n install -d -m 0755 -o root -g root /var/tmp/bugnet-host-test " +
			"/var/tmp/bugnet-host-test/bin",
		"+ sudo -n install -m 0755 -o root -g root <host stage>/firecracker <host stage>/jailer " +
			"/var/tmp/bugnet-host-test/bin/",
		"+ sudo -n install -m 0644 -o root -g root <host stage>/vmlinux",
		"+ cd /var/tmp/bugnet-host-test/bin",
		"+ sha256sum --strict --quiet -c <host stage>/SHA256SUMS",
		"+ sudo -n install -m 0755 -o root -g root <host stage>/bugnet-run " +
			"/var/tmp/bugnet-host-test/bin/",
		"+ cd <host stage>/pkg",
		"+ sudo -n env BUGNET_HOST_LIVE=1 BUGNET_HOST_LONG=0 " +
			"BUGNET_HOST_BIN=/var/tmp/bugnet-host-test/bin ../pkg.test -test.run Put|All " +
			"-test.timeout 30m -test.v",
		"+ sudo -n rm -rf -- /var/tmp/bugnet-host-test/bin",
	}
	at := 0
	for _, s := range steps {
		i := strings.Index(out[at:], s)
		if i < 0 {
			t.Fatalf("no %q after byte %d, or out of order:\n%s", s, at, out)
		}
		at += i + len(s)
	}
}

func TestHostTestLong(t *testing.T) {
	out, err := dryRunWith(t, []string{"BUGNET_HOST_LONG=1"}, "host-test.sh",
		"./internal/core", "Fifty")
	if err != nil || !strings.Contains(out, "env BUGNET_HOST_LIVE=1 BUGNET_HOST_LONG=1 ") {
		t.Errorf("BUGNET_HOST_LONG=1 did not reach the test binary: %v\n%s", err, out)
	}
	out, err = dryRunWith(t, []string{"BUGNET_HOST_LONG=yes"}, "host-test.sh",
		"./internal/core", "Fifty")
	if err == nil || !strings.Contains(out, "BUGNET_HOST_LONG must be 0 or 1") {
		t.Errorf("BUGNET_HOST_LONG=yes ran: %v\n%s", err, out)
	}
}

func TestHostTestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"./internal/records"}, {"", "Put"}} {
		out, err := dryRun(t, "host-test.sh", args...)
		if err == nil || !strings.Contains(out, "usage: host-test.sh") {
			t.Errorf("%q: %v\n%s", args, err, out)
		}
	}
}

// TestHostTestRefusesKernelPinOffRecord runs a copy of the script beside a pin off its record
func TestHostTestRefusesKernelPinOffRecord(t *testing.T) {
	root := t.TempDir()
	script := filepath.Join(root, "host", "scripts", "host-test.sh")
	pins := readPins(t, pinsFile)
	record := pins["KERNEL_TAG"] + ".json"
	files := map[string]string{
		script: mustRead(t, "host-test.sh"),
		filepath.Join(root, "deploy", "host", "pins.conf"): strings.ReplaceAll(
			mustRead(t, pinsFile), pins["KERNEL_SHA256"], strings.Repeat("0", 64)),
		filepath.Join(root, "deploy", "kernel", "builds", record): mustRead(t,
			filepath.Join(kernelBuilds, record)),
	}
	for p, body := range files {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	out, err := dryRun(t, script, "./internal/records", "Put")
	want := "KERNEL_SHA256 in pins.conf is not the vmlinux_sha256"
	if err == nil || !strings.Contains(out, want) {
		t.Fatalf("a pin off its record passes: %v\n%s", err, out)
	}
	if strings.Contains(out, "+ gh release download") {
		t.Errorf("the kernel is fetched before the pin is checked:\n%s", out)
	}
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestLiveBinaries runs on the host under host-test.sh and checks what it installed
func TestLiveBinaries(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("set BUGNET_HOST_LIVE=1 and run it through host-test.sh on the self host")
	}
	dir := os.Getenv("BUGNET_HOST_BIN")
	if dir == "" {
		t.Fatal("BUGNET_HOST_BIN is not set")
	}
	for name, want := range map[string]string{"firecracker": "Firecracker " + fcVersion,
		"jailer": "Jailer " + fcVersion} {
		out, err := exec.Command(filepath.Join(dir, name), "--version").CombinedOutput()
		if err != nil || !strings.HasPrefix(string(out), want) {
			t.Errorf("%s --version: %v\n%s", name, err, out)
		}
	}
	for name, mode := range map[string]os.FileMode{"firecracker": 0o755, "jailer": 0o755,
		"vmlinux": 0o644} {
		fi, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		st := fi.Sys().(*syscall.Stat_t)
		if fi.Mode().Perm() != mode || st.Uid != 0 || st.Gid != 0 {
			t.Errorf("%s is %v %d:%d, want %v root:root", name, fi.Mode().Perm(), st.Uid,
				st.Gid, mode)
		}
	}
	k, err := elf.Open(filepath.Join(dir, "vmlinux"))
	if err != nil {
		t.Fatalf("vmlinux is not ELF: %v", err)
	}
	defer func() { _ = k.Close() }()
	if k.Machine != elf.EM_X86_64 {
		t.Errorf("vmlinux is for %v", k.Machine)
	}
	sums, err := os.ReadFile("../SHA256SUMS")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"firecracker", "jailer", "vmlinux"} {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf("%s  %s\n", hex.EncodeToString(h.Sum(nil)), name)
		if !strings.Contains(string(sums), line) {
			t.Errorf("%s does not match the stage's sums:\n%s", name, sums)
		}
	}
}
