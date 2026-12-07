package kernel

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// required are the options the guest needs built in, spec 4.1, and the entropy device's driver
var required = []string{
	"NF_TABLES", "NF_TABLES_INET", "NFT_CT", "NFT_REJECT", "NFT_REJECT_INET", "TUN", "FUSE_FS",
	"VMGENID", "VIRTIO_BALLOON", "IP_PNP", "VIRTIO_VSOCKETS", "HW_RANDOM_VIRTIO",
}

// forbidden are the options the guest must not have, so no module loads and no guest dials port 52
var forbidden = []string{"VSOCKETS_LOOPBACK", "MODULES"}

// powerOffPatch turns power-off and halt into the reboot reset, so either ends the microVM
const powerOffPatch = "0001-power-off-and-halt-reset.patch"

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func sha(t *testing.T, path string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(read(t, path)))
	return hex.EncodeToString(sum[:])
}

// pinsAt reads pins.conf in dir as build.sh sources it, one KEY=VALUE a line
func pinsAt(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, line := range strings.Split(read(t, filepath.Join(dir, "pins.conf")), "\n") {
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

func pins(t *testing.T) map[string]string { return pinsAt(t, ".") }

// patchFiles lists patches/ in dir in name order, the order build.sh applies them in
func patchFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "patches"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	st, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte(read(t, src)), st.Mode().Perm()); err != nil {
		t.Fatal(err)
	}
}

// copyKernel copies the build's inputs into a temp folder, so a test changes a copy and never git
func copyKernel(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"build.sh", "pins.conf", "config-6.1-bugnet"} {
		copyFile(t, name, filepath.Join(dir, name))
	}
	for _, sub := range []string{"patches", "builds"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(sub)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			copyFile(t, filepath.Join(sub, e.Name()), filepath.Join(dir, sub, e.Name()))
		}
	}
	return dir
}

// fakeDocker answers info as an amd64 host and plays the container of a run from its mounts
const fakeDocker = `#!/usr/bin/env bash
set -euo pipefail
printf 'docker %s\n' "$*" >>"$FAKE_LOG"
case $1 in
info) echo x86_64 ;;
run)
	out="" config=""
	while (($#)); do
		if [[ $1 == -v ]]; then
			case $2 in
			*:/out) out=${2%:/out} ;;
			*:/in/config:ro) config=${2%:/in/config:ro} ;;
			esac
			shift
		fi
		shift
	done
	printf 'fake vmlinux\n' >"$out/vmlinux-6.1-bugnet"
	cp "$config" "$out/config"
	;;
*) exit 1 ;;
esac
`

// fakeCurl fails every download, so a test that reaches the network shows in the log
const fakeCurl = `#!/usr/bin/env bash
printf 'curl %s\n' "$*" >>"$FAKE_LOG"
exit 22
`

// run runs dir's build.sh with the fakes first on PATH and returns its exit, output and fake calls
func run(t *testing.T, dir string, env []string, args ...string) (int, string, string) {
	t.Helper()
	bin := t.TempDir()
	write(t, filepath.Join(bin, "docker"), fakeDocker)
	write(t, filepath.Join(bin, "curl"), fakeCurl)
	for _, f := range []string{"docker", "curl"} {
		if err := os.Chmod(filepath.Join(bin, f), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	log := filepath.Join(bin, "log")
	cmd := exec.Command(filepath.Join(dir, "build.sh"), args...)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "FAKE_LOG="+log)
	cmd.Env = append(cmd.Env, env...)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(log)
	if err == nil {
		return 0, string(out), string(calls)
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode(), string(out), string(calls)
	}
	t.Fatalf("build.sh did not run: %v", err)
	return 0, "", ""
}

// check runs build.sh --check in dir and returns its exit code and output
func check(t *testing.T, dir string) (int, string) {
	t.Helper()
	code, out, calls := run(t, dir, nil, "--check")
	if calls != "" {
		t.Errorf("--check called out:\n%s", calls)
	}
	return code, out
}

// variant copies the build with each config line edited by edit, a nil result dropping it
func variant(t *testing.T, edit func(string) *string, extra ...string) string {
	t.Helper()
	dir := copyKernel(t)
	path := filepath.Join(dir, "config-6.1-bugnet")
	var lines []string
	for _, l := range strings.Split(strings.TrimSuffix(read(t, path), "\n"), "\n") {
		if e := edit(l); e != nil {
			lines = append(lines, *e)
		}
	}
	lines = append(lines, extra...)
	write(t, path, strings.Join(lines, "\n")+"\n")
	return dir
}

func keep(l string) *string { return &l }

func TestCheckPassesOnThePinnedConfig(t *testing.T) {
	code, out := check(t, copyKernel(t))
	if code != 0 {
		t.Fatalf("build.sh --check exited %d:\n%s", code, out)
	}
	for _, o := range required {
		if !strings.Contains(out, "ok CONFIG_"+o+"=y\n") {
			t.Errorf("no ok line for CONFIG_%s=y:\n%s", o, out)
		}
	}
	names := patchFiles(t, ".")
	if !slices.Contains(names, powerOffPatch) {
		t.Errorf("patches/ lacks %s", powerOffPatch)
	}
	for _, p := range names {
		if !strings.Contains(out, "ok patch "+p+"\n") {
			t.Errorf("no ok line for patch %s:\n%s", p, out)
		}
	}
	if strings.Contains(out, "fail") {
		t.Errorf("a fail line on a passing check:\n%s", out)
	}
}

func TestCheckFailsWithoutAConfig(t *testing.T) {
	dir := copyKernel(t)
	if err := os.Remove(filepath.Join(dir, "config-6.1-bugnet")); err != nil {
		t.Fatal(err)
	}
	code, out := check(t, dir)
	if code == 0 || !strings.Contains(out, "fail config missing") {
		t.Fatalf("exit %d, want a config missing failure:\n%s", code, out)
	}
}

func TestCheckNeedsEachOption(t *testing.T) {
	for _, o := range required {
		t.Run(o, func(t *testing.T) {
			dir := variant(t, func(l string) *string {
				if l == "CONFIG_"+o+"=y" {
					return keep("# CONFIG_" + o + " is not set")
				}
				return &l
			})
			code, out := check(t, dir)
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
				dir := variant(t, func(l string) *string {
					if l == "# CONFIG_"+o+" is not set" {
						return nil
					}
					return &l
				}, "CONFIG_"+o+"="+v)
				code, out := check(t, dir)
				if code == 0 || !strings.Contains(out, "fail CONFIG_"+o+" is set\n") {
					t.Fatalf("exit %d, want CONFIG_%s is set:\n%s", code, o, out)
				}
			})
		}
	}
}

func TestCheckNeedsTheConfigPin(t *testing.T) {
	// A config with every option right but one more line no longer matches CONFIG_SHA256
	code, out := check(t, variant(t, keep, "CONFIG_CMDLINE_BOOL=y"))
	if code == 0 || !strings.Contains(out, "fail config sha256") {
		t.Fatalf("exit %d, want a config sha256 failure:\n%s", code, out)
	}
	for _, o := range required {
		if !strings.Contains(out, "ok CONFIG_"+o+"=y\n") {
			t.Errorf("no ok line for CONFIG_%s=y:\n%s", o, out)
		}
	}
}

func TestCheckNeedsThePatchPins(t *testing.T) {
	cases := []struct {
		name, want string
		change     func(t *testing.T, patches string)
	}{
		{"edited", "fail patch " + powerOffPatch + " sha256 is ", func(t *testing.T, p string) {
			path := filepath.Join(p, powerOffPatch)
			write(t, path, read(t, path)+"\n")
		}},
		{"unpinned", "fail patch 9999-extra.patch has no pin in PATCHES_SHA256\n",
			func(t *testing.T, p string) { write(t, filepath.Join(p, "9999-extra.patch"), "x\n") }},
		{"removed", "fail PATCHES_SHA256 pin 1 has no patch in patches/\n",
			func(t *testing.T, p string) {
				if err := os.Remove(filepath.Join(p, powerOffPatch)); err != nil {
					t.Fatal(err)
				}
			}},
		{"misnamed", "fail patches/README is not named NNNN-<name>.patch\n",
			func(t *testing.T, p string) { write(t, filepath.Join(p, "README"), "x\n") }},
		{"hidden", "fail patches/.0002-hidden.patch is not named NNNN-<name>.patch\n",
			func(t *testing.T, p string) {
				write(t, filepath.Join(p, ".0002-hidden.patch"), "x\n")
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := copyKernel(t)
			c.change(t, filepath.Join(dir, "patches"))
			code, out := check(t, dir)
			if code == 0 || !strings.Contains(out, c.want) {
				t.Fatalf("exit %d, want %q:\n%s", code, c.want, out)
			}
		})
	}
}

func TestPowerOffPatchResets(t *testing.T) {
	p := read(t, filepath.Join("patches", powerOffPatch))
	for _, want := range []string{
		"--- a/arch/x86/kernel/reboot.c\n",
		"+++ b/arch/x86/kernel/reboot.c\n",
		" static void native_machine_halt(void)\n",
		" static void native_machine_power_off(void)\n",
	} {
		if !strings.Contains(p, want) {
			t.Errorf("the patch lacks %q", want)
		}
	}
	// Each of the two bodies ends in the restart path, which reboot=k turns into the reset
	if n := strings.Count(p, "\n+\tnative_machine_restart(NULL);\n"); n != 2 {
		t.Errorf("the patch calls native_machine_restart %d times, want 2", n)
	}
}

// fakeSource puts a stand-in tarball in dir's dist and pins it, so a build test needs no network
func fakeSource(t *testing.T, dir string) string {
	t.Helper()
	p := pinsAt(t, dir)
	if err := os.MkdirAll(filepath.Join(dir, "dist"), 0o755); err != nil {
		t.Fatal(err)
	}
	tarball := filepath.Join(dir, "dist", "linux-"+p["KERNEL_VERSION"]+".tar.xz")
	write(t, tarball, "a stand-in for the source\n")
	conf := filepath.Join(dir, "pins.conf")
	write(t, conf, strings.Replace(read(t, conf), "SOURCE_SHA256="+p["SOURCE_SHA256"],
		"SOURCE_SHA256="+sha(t, tarball), 1))
	return tarball
}

func TestBuildChecksTheFilesItMounts(t *testing.T) {
	t.Run("config", func(t *testing.T) {
		dir := copyKernel(t)
		fakeSource(t, dir)
		good := filepath.Join(t.TempDir(), "config")
		copyFile(t, filepath.Join(dir, "config-6.1-bugnet"), good)
		conf := filepath.Join(dir, "config-6.1-bugnet")
		write(t, conf, read(t, conf)+"CONFIG_CMDLINE_BOOL=y\n")
		code, out, calls := run(t, dir, []string{"BUGNET_KERNEL_CONFIG=" + good})
		if code == 0 || !strings.Contains(out, "fail config sha256") {
			t.Errorf("exit %d, want the edited config to fail its pin:\n%s", code, out)
		}
		if calls != "" {
			t.Errorf("the build went on past a failed check:\n%s", calls)
		}
	})
	t.Run("patch", func(t *testing.T) {
		dir := copyKernel(t)
		fakeSource(t, dir)
		path := filepath.Join(dir, "patches", powerOffPatch)
		write(t, path, read(t, path)+"\n")
		code, out, calls := run(t, dir, nil)
		if code == 0 || !strings.Contains(out, "fail patch "+powerOffPatch+" sha256 is ") {
			t.Errorf("exit %d, want the edited patch to fail its pin:\n%s", code, out)
		}
		if calls != "" {
			t.Errorf("the build went on past a failed check:\n%s", calls)
		}
	})
}

func TestBuildRecordsWhatItMounts(t *testing.T) {
	dir := copyKernel(t)
	tarball := fakeSource(t, dir)
	tag := "kernel-" + pins(t)["KERNEL_VERSION"] + "-99"
	code, out, calls := run(t, dir, nil, "--tag", tag)
	if code != 0 {
		t.Fatalf("build.sh --tag %s exited %d:\n%s\n%s", tag, code, out, calls)
	}
	// The container gets the staged copies the check read, never the files beside build.sh
	for _, m := range []string{"/dist/in/config:/in/config:ro", "/dist/in/patches:/in/patches:ro",
		"/dist/linux-" + pins(t)["KERNEL_VERSION"] + ".tar.xz:/in/linux.tar.xz:ro"} {
		if !strings.Contains(calls, m+" ") {
			t.Errorf("docker run lacks the mount %s:\n%s", m, calls)
		}
	}
	staged := filepath.Join(dir, "dist", "in")
	same := func(a, b string) bool { return read(t, a) == read(t, b) }
	if !same(filepath.Join(staged, "config"), filepath.Join(dir, "config-6.1-bugnet")) {
		t.Errorf("the staged config is not the config")
	}
	var wantPatches []string
	for _, p := range patchFiles(t, dir) {
		if !same(filepath.Join(staged, "patches", p), filepath.Join(dir, "patches", p)) {
			t.Errorf("the staged %s is not the patch", p)
		}
		wantPatches = append(wantPatches, sha(t, filepath.Join(dir, "patches", p)))
	}
	recs, err := readRecords(filepath.Join(dir, "builds"))
	if err != nil {
		t.Fatal(err)
	}
	got := recs[len(recs)-1]
	if got.tag != tag {
		t.Fatalf("the newest record is %s, want %s", got.tag, tag)
	}
	if got.Source != sha(t, tarball) {
		t.Errorf("source_sha256 %s is not the tarball's", got.Source)
	}
	if got.Config != sha(t, filepath.Join(staged, "config")) {
		t.Errorf("config_sha256 %s is not the mounted config's", got.Config)
	}
	if got.Patches == nil || !slices.Equal(*got.Patches, wantPatches) {
		t.Errorf("patches_sha256 %v, want %v", got.Patches, wantPatches)
	}
	if got.Vmlinux != sha(t, filepath.Join(dir, "dist", "out", "vmlinux-6.1-bugnet")) {
		t.Errorf("vmlinux_sha256 %s is not the built file's", got.Vmlinux)
	}
}

func TestTagArguments(t *testing.T) {
	v := pins(t)["KERNEL_VERSION"]
	existing := filepath.Base(strings.TrimSuffix(newestRecordPath(t), ".json"))
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"--tag", "kernel-" + v}, "is not kernel-" + v + "-<n>"},
		{[]string{"--tag", "kernel-" + v + "-x"}, "is not kernel-" + v + "-<n>"},
		{[]string{"--tag", "kernel-6.1.1-1"}, "is not kernel-" + v + "-<n>"},
		{[]string{"--tag", "kernel-" + strings.ReplaceAll(v, ".", "x") + "-1"}, "is not kernel-"},
		{[]string{"--tag", existing}, "exists, a tag is built once"},
		{[]string{"--tag"}, "usage: build.sh"},
		{[]string{"--tag", ""}, "usage: build.sh"},
		{[]string{"--check", "extra"}, "usage: build.sh"},
		{[]string{"--nope"}, "usage: build.sh"},
	} {
		t.Run(strings.Join(c.args, " "), func(t *testing.T) {
			dir := copyKernel(t)
			fakeSource(t, dir)
			code, out, calls := run(t, dir, nil, c.args...)
			if code != 1 || !strings.Contains(out, c.want) {
				t.Errorf("exit %d, want 1 and %q:\n%s", code, c.want, out)
			}
			if calls != "" {
				t.Errorf("a refused build called out:\n%s", calls)
			}
		})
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
	if _, ok := p["PATCHES_SHA256"]; !ok {
		t.Errorf("pins.conf has no PATCHES_SHA256")
	}
	for _, h := range strings.Fields(p["PATCHES_SHA256"]) {
		if !hex64.MatchString(h) {
			t.Errorf("PATCHES_SHA256 holds %q, which is not a SHA-256", h)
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

// record is one builds/<tag>.json, the hashes of what CI built for a kernel-* tag
type record struct {
	Source  string    `json:"source_sha256"`
	Config  string    `json:"config_sha256"`
	Patches *[]string `json:"patches_sha256"`
	Vmlinux string    `json:"vmlinux_sha256"`
	BuiltAt string    `json:"built_at"`
	tag     string
	release int
	n       int
}

var recordName = regexp.MustCompile(`^kernel-6\.1\.([0-9]+)-([0-9]+)\.json$`)

// readRecords reads every record in dir, oldest tag first, and fails on none or a malformed one
func readRecords(dir string) ([]record, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no records in %s", dir)
	}
	var recs []record
	for _, path := range paths {
		m := recordName.FindStringSubmatch(filepath.Base(path))
		if m == nil {
			return nil, fmt.Errorf("%s is not named for a kernel-6.1.<n>-<n> tag", path)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		var r record
		if err := dec.Decode(&r); err != nil {
			return nil, fmt.Errorf("%s: %v", path, err)
		}
		hashes := [][2]string{{"source_sha256", r.Source}, {"config_sha256", r.Config},
			{"vmlinux_sha256", r.Vmlinux}}
		if r.Patches != nil {
			for _, h := range *r.Patches {
				hashes = append(hashes, [2]string{"patches_sha256", h})
			}
		}
		for _, h := range hashes {
			if !hex64.MatchString(h[1]) {
				return nil, fmt.Errorf("%s %s %q is not a SHA-256", path, h[0], h[1])
			}
		}
		if _, err := time.Parse(time.RFC3339, r.BuiltAt); err != nil {
			return nil, fmt.Errorf("%s built_at: %v", path, err)
		}
		r.tag = strings.TrimSuffix(filepath.Base(path), ".json")
		r.release, _ = strconv.Atoi(m[1])
		r.n, _ = strconv.Atoi(m[2])
		recs = append(recs, r)
	}
	sort.Slice(recs, func(i, j int) bool {
		if recs[i].release != recs[j].release {
			return recs[i].release < recs[j].release
		}
		return recs[i].n < recs[j].n
	})
	return recs, nil
}

func newestRecordPath(t *testing.T) string {
	t.Helper()
	recs, err := readRecords("builds")
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join("builds", recs[len(recs)-1].tag+".json")
}

func TestRecordsNeedOne(t *testing.T) {
	_, err := readRecords(t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "no records") {
		t.Fatalf("an empty builds folder read %v, want a no records error", err)
	}
}

func TestRecordsHoldTheirHashes(t *testing.T) {
	if _, err := readRecords("builds"); err != nil {
		t.Fatal(err)
	}
	h := strings.Repeat("a", 64)
	good := fmt.Sprintf(`{"source_sha256":%q,"config_sha256":%q,"patches_sha256":[%q],`+
		`"vmlinux_sha256":%q,"built_at":"2026-12-04T03:50:41Z"}`, h, h, h, h)
	for name, c := range map[string]struct{ file, body string }{
		"misnamed":   {"kernel-6.1.193.json", good},
		"short hash": {"kernel-6.1.193-1.json", strings.Replace(good, h, "abc", 1)},
		"missing field": {"kernel-6.1.193-1.json",
			strings.Replace(good, fmt.Sprintf(`"source_sha256":%q,`, h), "", 1)},
		"unknown field": {"kernel-6.1.193-1.json", strings.Replace(good, "{", `{"x":"y",`, 1)},
		"bad patch":     {"kernel-6.1.193-1.json", strings.Replace(good, "["+`"`+h, `["XY`, 1)},
		"bad time":      {"kernel-6.1.193-1.json", strings.Replace(good, "03:50:41Z", "late", 1)},
		"not a list":    {"kernel-6.1.193-1.json", strings.Replace(good, "["+`"`+h+`"]`, `""`, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, filepath.Join(dir, c.file), c.body)
			if _, err := readRecords(dir); err == nil {
				t.Fatalf("%s read without an error:\n%s", c.file, c.body)
			}
		})
	}
	t.Run("good", func(t *testing.T) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "kernel-6.1.193-2.json"), good)
		if _, err := readRecords(dir); err != nil {
			t.Fatal(err)
		}
	})
}

func TestNewestRecordMatchesThePins(t *testing.T) {
	recs, err := readRecords("builds")
	if err != nil {
		t.Fatal(err)
	}
	newest := recs[len(recs)-1]
	p := pins(t)
	hint := fmt.Sprintf("the build moved past builds/%s.json, its newest record: tag the next "+
		"kernel-%s-<n>, let CI build it, then commit its record", newest.tag, p["KERNEL_VERSION"])
	if !strings.HasPrefix(newest.tag, "kernel-"+p["KERNEL_VERSION"]+"-") {
		t.Errorf("%s is not a record of KERNEL_VERSION %s; %s", newest.tag, p["KERNEL_VERSION"],
			hint)
	}
	if newest.Source != p["SOURCE_SHA256"] {
		t.Errorf("source_sha256 %s, SOURCE_SHA256 %s; %s", newest.Source, p["SOURCE_SHA256"], hint)
	}
	if c := sha(t, "config-6.1-bugnet"); newest.Config != p["CONFIG_SHA256"] || newest.Config != c {
		t.Errorf("config_sha256 %s, CONFIG_SHA256 %s, the config %s; %s", newest.Config,
			p["CONFIG_SHA256"], c, hint)
	}
	var files []string
	for _, name := range patchFiles(t, ".") {
		files = append(files, sha(t, filepath.Join("patches", name)))
	}
	pinned := strings.Fields(p["PATCHES_SHA256"])
	if newest.Patches == nil || !slices.Equal(*newest.Patches, pinned) ||
		!slices.Equal(pinned, files) {
		t.Errorf("patches_sha256 %v, PATCHES_SHA256 %v, the patches %v; %s", newest.Patches,
			pinned, files, hint)
	}
}

// job returns the text of one job of image.yml, from its key to the next job's
func job(t *testing.T, src, name string) string {
	t.Helper()
	_, rest, ok := strings.Cut(src, "\n  "+name+":\n")
	if !ok {
		t.Fatalf("image.yml has no %s job", name)
	}
	if i := regexp.MustCompile(`\n  [a-z][a-z-]*:\n`).FindStringIndex(rest); i != nil {
		rest = rest[:i[0]]
	}
	return rest
}

// The build job bakes the runner ship.sh builds, so bakedRunner skips the upload on every target
func TestImageBuildBakesTheReleaseRunner(t *testing.T) {
	build := job(t, read(t, "../../.github/workflows/image.yml"), "build")
	for _, want := range []string{
		"path: run\n          fetch-depth: 0\n",
		"GOTOOLCHAIN: go1.",
		"run: make -C ../run build",
	} {
		if !strings.Contains(build, want) {
			t.Errorf("the build job lacks %q", want)
		}
	}
}

// self-base.sh pushes with oras under sudo, so root holds a ghcr.io login of its own
func TestSelfBaseLogsInForRoot(t *testing.T) {
	selfBase := job(t, read(t, "../../.github/workflows/image.yml"), "self-base")
	for _, want := range []string{
		`| sudo oras login ghcr.io -u "$GITHUB_ACTOR" --password-stdin`,
		`sudo -E env "PATH=$PATH" deploy/image/self-base.sh`,
	} {
		if !strings.Contains(selfBase, want) {
			t.Errorf("the self-base job lacks %q", want)
		}
	}
	script := read(t, "../image/self-base.sh")
	for _, want := range []string{
		`chown --reference="$RECORD" "$tmp"`, `chmod --reference="$RECORD" "$tmp"`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("self-base.sh lacks %q, so root's record is unread by the next step", want)
		}
	}
}

func TestKernelJobRunsOnlyOnKernelTags(t *testing.T) {
	src := read(t, "../../.github/workflows/image.yml")
	for _, want := range []string{
		`- "kernel-*"`,
		"if: github.event_name == 'workflow_dispatch' || " +
			"startsWith(github.ref, 'refs/tags/image-')",
		"go-version-file: router/go.mod",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("image.yml lacks %q", want)
		}
	}
	build := job(t, src, "kernel")
	for _, want := range []string{
		"if: startsWith(github.ref, 'refs/tags/kernel-')",
		"permissions:\n      contents: read\n",
		`deploy/kernel/build.sh --tag "$TAG"`,
	} {
		if !strings.Contains(build, want) {
			t.Errorf("the kernel job lacks %q", want)
		}
	}
	// Only the job that publishes holds a token that writes, and it builds nothing
	release := job(t, src, "kernel-release")
	for _, want := range []string{
		"needs: kernel\n",
		"if: startsWith(github.ref, 'refs/tags/kernel-')",
		"permissions:\n      contents: write\n",
		"GH_TOKEN: ${{ github.token }}",
		`gh release create "$TAG"`,
		"--verify-tag",
		"--notes ",
		"vmlinux-6.1-bugnet",
		`builds/$TAG.json`,
		"sha256sum",
	} {
		if !strings.Contains(release, want) {
			t.Errorf("the kernel-release job lacks %q", want)
		}
	}
	if strings.Contains(release, "build.sh") || strings.Contains(release, "actions/checkout") {
		t.Errorf("the kernel-release job builds or checks out code:\n%s", release)
	}
}
