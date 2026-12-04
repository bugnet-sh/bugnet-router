package kernel

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// required are the options the guest needs built in, spec 4.1
var required = []string{
	"NF_TABLES", "NF_TABLES_INET", "NFT_CT", "NFT_REJECT", "NFT_REJECT_INET", "TUN", "FUSE_FS",
	"VMGENID", "VIRTIO_BALLOON", "IP_PNP", "VIRTIO_VSOCKETS",
}

// forbidden are the options the guest must not have, so no module loads and no guest dials port 52
var forbidden = []string{"VSOCKETS_LOOPBACK", "MODULES"}

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// pins reads pins.conf as build.sh sources it, one KEY=VALUE a line
func pins(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, line := range strings.Split(read(t, "pins.conf"), "\n") {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("pins.conf line %q has no =", line)
		}
		out[k] = strings.Trim(v, `"`)
	}
	return out
}

// check runs build.sh --check on config and returns its exit code and output
func check(t *testing.T, config string) (int, string) {
	t.Helper()
	cmd := exec.Command("./build.sh", "--check")
	cmd.Env = append(os.Environ(), "BUGNET_KERNEL_CONFIG="+config)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out)
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode(), string(out)
	}
	t.Fatalf("build.sh --check did not run: %v", err)
	return 0, ""
}

// variant writes the pinned config with each line edited by edit, a nil result dropping it
func variant(t *testing.T, edit func(string) *string, extra ...string) string {
	t.Helper()
	var lines []string
	for _, l := range strings.Split(strings.TrimSuffix(read(t, "config-6.1-bugnet"), "\n"), "\n") {
		if e := edit(l); e != nil {
			lines = append(lines, *e)
		}
	}
	lines = append(lines, extra...)
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func keep(l string) *string { return &l }

func TestCheckPassesOnThePinnedConfig(t *testing.T) {
	code, out := check(t, "config-6.1-bugnet")
	if code != 0 {
		t.Fatalf("build.sh --check exited %d:\n%s", code, out)
	}
	for _, o := range required {
		if !strings.Contains(out, "ok CONFIG_"+o+"=y\n") {
			t.Errorf("no ok line for CONFIG_%s=y:\n%s", o, out)
		}
	}
	if strings.Contains(out, "fail") {
		t.Errorf("a fail line on a passing check:\n%s", out)
	}
}

func TestCheckFailsWithoutAConfig(t *testing.T) {
	code, out := check(t, filepath.Join(t.TempDir(), "absent"))
	if code == 0 || !strings.Contains(out, "fail config missing") {
		t.Fatalf("exit %d, want a config missing failure:\n%s", code, out)
	}
}

func TestCheckNeedsEachOption(t *testing.T) {
	for _, o := range required {
		t.Run(o, func(t *testing.T) {
			path := variant(t, func(l string) *string {
				if l == "CONFIG_"+o+"=y" {
					return keep("# CONFIG_" + o + " is not set")
				}
				return &l
			})
			code, out := check(t, path)
			if code == 0 || !strings.Contains(out, "fail CONFIG_"+o+"=y missing\n") {
				t.Fatalf("exit %d, want CONFIG_%s=y missing:\n%s", code, o, out)
			}
		})
	}
}

func TestCheckRefusesForbiddenOptions(t *testing.T) {
	for _, o := range forbidden {
		for _, v := range []string{"y", "m"} {
			t.Run(o+"="+v, func(t *testing.T) {
				path := variant(t, func(l string) *string {
					if l == "# CONFIG_"+o+" is not set" {
						return nil
					}
					return &l
				}, "CONFIG_"+o+"="+v)
				code, out := check(t, path)
				if code == 0 || !strings.Contains(out, "fail CONFIG_"+o+" is set\n") {
					t.Fatalf("exit %d, want CONFIG_%s is set:\n%s", code, o, out)
				}
			})
		}
	}
}

func TestCheckNeedsTheConfigPin(t *testing.T) {
	// A config with every option right but one more line no longer matches CONFIG_SHA256
	path := variant(t, keep, "CONFIG_CMDLINE_BOOL=y")
	code, out := check(t, path)
	if code == 0 || !strings.Contains(out, "fail config sha256") {
		t.Fatalf("exit %d, want a config sha256 failure:\n%s", code, out)
	}
	for _, o := range required {
		if !strings.Contains(out, "ok CONFIG_"+o+"=y\n") {
			t.Errorf("no ok line for CONFIG_%s=y:\n%s", o, out)
		}
	}
}

func TestPinsNameTheSourceAndContainer(t *testing.T) {
	p := pins(t)
	v := p["KERNEL_VERSION"]
	if !regexp.MustCompile(`^6\.1\.[0-9]+$`).MatchString(v) {
		t.Fatalf("KERNEL_VERSION %q is not a 6.1 release", v)
	}
	want := "https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-" + v + ".tar.xz"
	if p["SOURCE_URL"] != want {
		t.Errorf("SOURCE_URL is %q, want %q", p["SOURCE_URL"], want)
	}
	for _, k := range []string{"SOURCE_SHA256", "CONFIG_SHA256", "BASE_CONFIG_SHA256"} {
		if !hex64.MatchString(p[k]) {
			t.Errorf("%s %q is not a SHA-256", k, p[k])
		}
	}
	if !regexp.MustCompile(`^https://raw\.githubusercontent\.com/firecracker-microvm/firecracker/` +
		`[0-9a-f]{40}/resources/guest_configs/microvm-kernel-ci-x86_64-6\.1\.config$`).
		MatchString(p["BASE_CONFIG_URL"]) {
		t.Errorf("BASE_CONFIG_URL %q is not Firecracker's 6.1 config at a commit",
			p["BASE_CONFIG_URL"])
	}
	if !regexp.MustCompile(`^[a-z0-9.:/-]+@sha256:[0-9a-f]{64}$`).MatchString(p["BUILD_IMAGE"]) {
		t.Errorf("BUILD_IMAGE %q is not pinned by digest", p["BUILD_IMAGE"])
	}
	if !regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z$`).MatchString(p["APT_SNAPSHOT"]) {
		t.Errorf("APT_SNAPSHOT %q is not a snapshot id", p["APT_SNAPSHOT"])
	}
}

func TestRecordsHoldTheFourHashes(t *testing.T) {
	paths, err := filepath.Glob("builds/*.json")
	if err != nil {
		t.Fatal(err)
	}
	named := regexp.MustCompile(`^kernel-6\.1\.[0-9]+-[0-9]+\.json$`)
	for _, path := range paths {
		if !named.MatchString(filepath.Base(path)) {
			t.Errorf("%s is not named for a kernel-<version>-<n> tag", path)
		}
		var rec map[string]string
		if err := json.Unmarshal([]byte(read(t, path)), &rec); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if len(rec) != 4 {
			t.Errorf("%s holds %d fields, want 4: %v", path, len(rec), rec)
		}
		for _, k := range []string{"source_sha256", "config_sha256", "vmlinux_sha256"} {
			if !hex64.MatchString(rec[k]) {
				t.Errorf("%s %s %q is not a SHA-256", path, k, rec[k])
			}
		}
		if _, err := time.Parse(time.RFC3339, rec["built_at"]); err != nil {
			t.Errorf("%s built_at: %v", path, err)
		}
	}
}

func TestKernelJobRunsOnlyOnKernelTags(t *testing.T) {
	src := read(t, "../../.github/workflows/image.yml")
	for _, want := range []string{
		`- "kernel-*"`,
		"if: startsWith(github.ref, 'refs/tags/kernel-')",
		"if: github.event_name == 'workflow_dispatch' || " +
			"startsWith(github.ref, 'refs/tags/image-')",
		`deploy/kernel/build.sh --tag "$TAG"`,
		"go-version-file: router/go.mod",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("image.yml lacks %q", want)
		}
	}
}
