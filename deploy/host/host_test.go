package host

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// unitLines returns the key=value lines of a unit file without comments or section heads
func unitLines(t *testing.T, path string) []string {
	t.Helper()
	var out []string
	for _, line := range strings.Split(read(t, path), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "[") {
			out = append(out, line)
		}
	}
	return out
}

func has(lines []string, want string) bool {
	for _, l := range lines {
		if l == want {
			return true
		}
	}
	return false
}

func wantLines(t *testing.T, name string, lines []string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !has(lines, w) {
			t.Errorf("%s lacks %q", name, w)
		}
	}
}

// block returns the trimmed lines inside `<head> {` up to its closing brace in an nft file
func block(t *testing.T, src, head string) []string {
	t.Helper()
	lines := strings.Split(src, "\n")
	for i, l := range lines {
		if strings.TrimSpace(l) != head+" {" {
			continue
		}
		indent := l[:len(l)-len(strings.TrimLeft(l, "\t "))]
		var out []string
		for _, b := range lines[i+1:] {
			if b == indent+"}" {
				return out
			}
			if b = strings.TrimSpace(b); b != "" && !strings.HasPrefix(b, "#") {
				out = append(out, b)
			}
		}
		t.Fatalf("%q has no closing brace", head)
	}
	t.Fatalf("no %q block", head)
	return nil
}

// slotPeer is G(N), the odd address of the N-th /31 of 10.12.0.0/16
func slotPeer(n int) string {
	g := 2*n + 1
	return fmt.Sprintf("10.12.%d.%d", g/256, g%256)
}

func TestSysctlValues(t *testing.T) {
	got := map[string]string{}
	for _, line := range strings.Split(read(t, "sysctl.conf"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("sysctl.conf line %q has no =", line)
		}
		got[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	for k, v := range map[string]string{
		"kernel.panic":                    "10",
		"kernel.panic_on_oops":            "1",
		"net.ipv4.ip_forward":             "1",
		"net.ipv6.conf.all.forwarding":    "0",
		"net.netfilter.nf_conntrack_max":  "524288",
		"net.ipv4.conf.all.rp_filter":     "1",
		"net.ipv4.conf.default.rp_filter": "1",
		"net.ipv4.conf.*.rp_filter":       "1",
		"kernel.pid_max":                  "4194304",
		"kernel.threads-max":              "4194304",
		"vm.max_map_count":                "1048576",
		"fs.file-max":                     "8388608",
		"fs.nr_open":                      "8388608",
		"fs.inotify.max_user_instances":   "65535",
		"net.core.somaxconn":              "65535",
	} {
		if got[k] != v {
			t.Errorf("%s is %q, want %q", k, got[k], v)
		}
	}
	if len(got) != 15 {
		t.Errorf("sysctl.conf sets %d keys, want 15: %v", len(got), got)
	}
}

func TestHostTableShape(t *testing.T) {
	src := read(t, "bugnet_host.nft")
	if regexp.MustCompile(`(?i)ufw`).MatchString(src) {
		t.Error("the host table mentions ufw")
	}
	for _, l := range strings.Split(src, "\n") {
		if f := strings.Fields(l); len(f) > 0 && f[0] == "table" {
			if len(f) < 3 || f[1] != "inet" || f[2] != "bugnet_host" {
				t.Errorf("a table line other than inet bugnet_host: %q", l)
			}
		}
		if f := strings.Fields(l); len(f) > 1 && f[0] == "delete" && f[1] != "table" {
			t.Errorf("an unexpected delete: %q", l)
		}
	}
	if n := strings.Count(src, "table inet bugnet_host {"); n != 1 {
		t.Errorf("%d table bodies, want 1", n)
	}
	head := "table inet bugnet_host\ndelete table inet bugnet_host\n"
	if !strings.HasPrefix(stripComments(src), head) {
		t.Error("the file does not declare and delete the table first, so a reload is not atomic")
	}

	input := block(t, src, "chain input")
	wantLines(t, "input", input,
		"type filter hook input priority filter; policy drop;",
		"tcp dport 22 accept",
		"ip daddr 62.210.129.131 tcp dport { 443, 7443 } ip saddr 62.72.21.74 accept",
		"ip daddr 62.210.129.131 tcp dport { 443, 7443 } ip saddr @dev_sources accept",
		`iifname "vh*" counter drop`,
	)
	for _, r := range input {
		own := strings.HasPrefix(r, "ip daddr 62.210.129.131 tcp dport")
		if strings.Contains(r, "443") && !own {
			t.Errorf("input reaches 443 or 7443 another way: %q", r)
		}
	}
	if last := input[len(input)-1]; last != "counter drop" {
		t.Errorf("input ends with %q, want counter drop", last)
	}
	vh, ssh := index(input, `iifname "vh*" counter drop`), index(input, "tcp dport 22 accept")
	if vh < 0 || vh > ssh {
		t.Errorf("the vh* drop is rule %d and the TCP 22 accept rule %d, so a VM reaches host SSH",
			vh, ssh)
	}
	wantLines(t, "dev_sources", block(t, src, "set dev_sources"), "type ipv4_addr",
		"flags timeout", "timeout 24h")
	if strings.Contains(stripComments(src), "mining") {
		t.Error("the host table holds a mining set, which the slots carry instead (S4)")
	}

	forward := block(t, src, "chain forward")
	if forward[0] != "type filter hook forward priority filter; policy drop;" ||
		forward[1] != "meta nfproto ipv6 counter drop" {
		t.Errorf("forward does not start with policy drop and the IPv6 drop: %q", forward[:2])
	}
	wantLines(t, "forward", forward,
		`iifname "vh*" oifname "vh*" counter drop`,
		`iifname "vh*" iifname . ip saddr vmap @vh_src`,
		`iifname "vh*" counter drop`,
	)
	vmap := block(t, src, "map vh_src")
	if vmap[0] != "type ifname . ipv4_addr : verdict" || vmap[1] != "elements = {" {
		t.Fatalf("vh_src starts %q", vmap[:2])
	}
	if vmap[len(vmap)-1] != "}" {
		t.Fatalf("vh_src ends %q", vmap[len(vmap)-1])
	}
	elems := vmap[2 : len(vmap)-1]
	if len(elems) != 512 {
		t.Fatalf("vh_src has %d elements, want 512", len(elems))
	}
	for n, e := range elems {
		want := fmt.Sprintf(`"vh%d" . %s : jump vm_out,`, n, slotPeer(n))
		if n == 511 {
			want = strings.TrimSuffix(want, ",")
		}
		if e != want {
			t.Fatalf("vh_src element %d is %q, want %q", n, e, want)
		}
	}

	// what the host forwards to slot N counts in in_<N>, before the established accept passes it
	inMap := block(t, src, "map vh_in")
	if inMap[0] != "type ifname : counter" || len(inMap) != 512+3 {
		t.Fatalf("vh_in starts %q and holds %d lines", inMap[0], len(inMap))
	}
	ports := block(t, src, "map src_ports")
	if ports[0] != "type ipv4_addr : interval ipv4_addr . inet_service" || len(ports) != 512+4 {
		t.Fatalf("src_ports starts %q and holds %d lines", ports[0], len(ports))
	}
	for n := range 512 {
		sep := ","
		if n == 511 {
			sep = ""
		}
		if want := fmt.Sprintf(`"vh%d" : "in_%d"%s`, n, n, sep); inMap[n+2] != want {
			t.Fatalf("vh_in element %d is %q, want %q", n, inMap[n+2], want)
		}
		if !strings.Contains(src, fmt.Sprintf("\n\tcounter in_%d { }\n", n)) {
			t.Fatalf("no counter in_%d", n)
		}
		lo := 10000 + 108*n
		want := fmt.Sprintf("%s : 62.210.129.131 . %d-%d%s", slotPeer(n), lo, lo+107, sep)
		if ports[n+3] != want {
			t.Fatalf("src_ports element %d is %q, want %q", n, ports[n+3], want)
		}
	}
	count := index(forward, `iifname "eno1" oifname "vh*" counter name oifname map @vh_in`)
	est := index(forward, `iifname "eno1" oifname "vh*" ct state established,related accept`)
	if count < 0 || count > est {
		t.Errorf("forward counts inbound packets at rule %d, the established accept is %d", count,
			est)
	}

	out := block(t, src, "chain vm_out")
	wantLines(t, "vm_out", out,
		`oifname != "eno1" counter drop`,
		"limit rate over 60000/second burst 6000 packets counter drop",
		"limit rate over 37500000 bytes/second burst 3750000 bytes counter drop",
		"ip daddr @deny counter drop",
		"ip daddr { 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24 } counter drop",
		"tcp dport { 25, 465, 587 } counter reject with tcp reset",
	)
	deny := strings.Join(strings.Fields(strings.Join(block(t, src, "set deny"), " ")), " ")
	if deny != "type ipv4_addr flags interval elements = { 10.0.0.0/8, 100.64.0.0/10, "+
		"169.254.0.0/16, 172.16.0.0/12, 192.168.0.0/16, 62.210.129.131 }" {
		t.Errorf("the deny set is %q", deny)
	}
	if out[len(out)-1] != "accept" {
		t.Errorf("vm_out ends with %q, so a packet could fall back into forward", out[len(out)-1])
	}
	if i, j := index(out, "ct state established,related accept"),
		index(out, "limit rate over 60000/second burst 6000 packets counter drop"); i < j {
		t.Error("established VM traffic skips the 300 Mbit/s and 60,000 pps cap")
	}
	// each slot leaves eno1 from its own source ports, so a port in a complaint names the slot
	wantLines(t, "postrouting", block(t, src, "chain postrouting"),
		"type nat hook postrouting priority srcnat; policy accept;",
		`oifname "eno1" meta l4proto { tcp, udp } snat ip to ip saddr map @src_ports`,
		`oifname "eno1" ip saddr 10.12.0.0/16 snat ip to 62.210.129.131`)
}

func stripComments(src string) string {
	var out []string
	for _, l := range strings.Split(src, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "#") {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func index(lines []string, want string) int {
	for i, l := range lines {
		if l == want {
			return i
		}
	}
	return -1
}

func TestCoreUnitShape(t *testing.T) {
	wantLines(t, "bugnet-host.service", unitLines(t, "systemd/bugnet-host.service"),
		"Delegate=yes", "KillMode=process", "Requires=nftables.service",
		"OOMScoreAdjust=-900")
	after := false
	for _, l := range unitLines(t, "systemd/bugnet-host.service") {
		if v, ok := strings.CutPrefix(l, "After="); ok && has(strings.Fields(v),
			"nftables.service") {
			after = true
		}
	}
	if !after {
		t.Error("bugnet-host.service is not After=nftables.service")
	}
	// R47, a dial to a slot torn down meets the blackhole, never the default route out of eno1
	m := regexp.MustCompile(`(?m)^slot_prefix = "([0-9./]+)"$`).FindStringSubmatch(
		read(t, "host.toml"))
	if m == nil {
		t.Fatal("host.toml has no [network] slot_prefix")
	}
	wantLines(t, "bugnet-host.service", unitLines(t, "systemd/bugnet-host.service"),
		"ExecStartPre=/usr/sbin/ip route replace blackhole "+m[1])
}

func TestRelayUnitSandbox(t *testing.T) {
	for _, tc := range []struct{ unit, user, mem string }{
		{"bugnet-host-relay.service", "bnrelay", "256M"},
		{"bugnet-host-logs.service", "bnlogs", "128M"},
	} {
		lines := unitLines(t, "systemd/"+tc.unit)
		wantLines(t, tc.unit, lines, "User="+tc.user, "NoNewPrivileges=yes",
			"SystemCallFilter=@system-service", "ProtectSystem=strict", "ProtectHome=yes",
			"PrivateDevices=yes", "MemoryMax="+tc.mem, "CapabilityBoundingSet=")
		if tc.user == "bnlogs" {
			wantLines(t, tc.unit, lines, "ReadWritePaths=/var/lib/bugnet-host/logs")
		}
		if tc.user == "bnrelay" {
			relayUnitSeesItsFolderAlone(t, lines)
		}
		for _, l := range lines {
			if strings.HasPrefix(l, "CapabilityBoundingSet=") && l != "CapabilityBoundingSet=" {
				t.Errorf("%s grants capabilities: %q", tc.unit, l)
			}
			if strings.HasPrefix(l, "AmbientCapabilities=") && l != "AmbientCapabilities=" {
				t.Errorf("%s grants ambient capabilities: %q", tc.unit, l)
			}
		}
	}
	sock := unitLines(t, "systemd/bugnet-host-relay.socket")
	wantLines(t, "bugnet-host-relay.socket", sock, "ListenStream=62.210.129.131:443")
	for _, l := range sock {
		if strings.HasPrefix(l, "BindIPv6Only") {
			t.Errorf("the socket sets %q", l)
		}
		if strings.HasPrefix(l, "Listen") && l != "ListenStream=62.210.129.131:443" {
			t.Errorf("the socket also listens on %q", l)
		}
	}
}

// relayUnitSeesItsFolderAlone checks R37, of /var/lib/bugnet-host the relay sees its folder alone
func relayUnitSeesItsFolderAlone(t *testing.T, lines []string) {
	t.Helper()
	m := regexp.MustCompile(`(?m)^\[relay\]\ncert_dir = "([^"]+)"$`).
		FindStringSubmatch(read(t, "host.toml"))
	if m == nil {
		t.Fatal("host.toml has no [relay] cert_dir")
	}
	dir := m[1]
	wantLines(t, "bugnet-host-relay.service", lines,
		"TemporaryFileSystem=/var/lib/bugnet-host:ro", "BindReadOnlyPaths="+dir,
		"ExecStart=/opt/bugnet/host/current/bugnet-host relay -cert-dir "+dir)
	if filepath.Dir(dir) != "/var/lib/bugnet-host" {
		t.Errorf("the relay's folder %s is not in the folder the unit hides", dir)
	}
	for _, l := range lines {
		for _, key := range []string{"ReadWritePaths=", "ReadOnlyPaths=", "BindPaths=",
			"SupplementaryGroups=", "DynamicUser="} {
			if strings.HasPrefix(l, key) {
				t.Errorf("the relay unit sets %q", l)
			}
		}
		if v, ok := strings.CutPrefix(l, "BindReadOnlyPaths="); ok && v != dir {
			t.Errorf("the relay unit also binds %q", v)
		}
	}
}

func TestJailMount(t *testing.T) {
	unit := `run-bugnet\x2dhost-jail.mount`
	wantLines(t, unit, unitLines(t, "systemd/"+unit), "What=tmpfs", "Type=tmpfs",
		"Where=/run/bugnet-host/jail", "Options=nosuid,mode=0711,size=12G")
}

// stubs for a fresh host that has run nothing of setup-host.sh
var freshHost = map[string]string{
	"uname":      `[ "$1" = -r ] && echo 5.15.0-204-generic || echo Linux`,
	"dpkg-query": `exit 1`,
	"swapon":     `echo "/dev/sda3 partition 1024M 0B -2"`,
	"ufw":        `log; [ "$1" = status ] && echo "Status: active"; exit 0`,
	"systemctl": `log; case "$1" in is-enabled) echo disabled; exit 1;; ` +
		`is-active) echo inactive; exit 3;; esac; exit 0`,
	"nft":    `log; exit 1`,
	"ip":     `log; exit 1`,
	"sysctl": `log; exit 0`,
	"id":     `[ "$*" = "-nG bugnet" ] && echo "bugnet adm sudo kvm lxd" && exit 0; exit 1`,
	"getent": `exit 2`,
	"ps":     `exit 0`,
	"date":   `echo 2026-12-04T00:00:00Z`,
}

// commands a dry run must never start
var forbidden = []string{"apt-get", "swapoff", "useradd", "groupadd", "usermod", "gpasswd",
	"modprobe", "systemd-run", "systemd-tmpfiles", "install", "rm", "rmdir", "mv", "cp", "mkdir",
	"chmod", "chown", "ln", "tee", "touch", "mount", "umount", "logger", "bugnet-hostctl",
	"udevadm", "wipefs", "sgdisk", "partprobe", "go", "curl", "gh", "tar", "scp"}

// nftFake lists a table as the text loaded into it, the live one being the file $NFT_LIVE names
// A scratch netns lists what its nft -f loaded, with includes read under the fake root
var nftFake = map[string]string{
	"ip": `case "$1 $2" in
"netns add" | "netns del") exit 0 ;;
"netns exec") shift 3; export NFT_SCRATCH=1; exec "$@" ;;
esac
log; exit 1`,
	"nft": `scratch="$STUB_LOG.scratch"
expand() {
	if grep -q '^include ' "$1"; then
		sed -n 's/^include "\(.*\)"$/\1/p' "$1" | while read -r f; do
			cat "$BUGNET_HOST_ROOT$f"
		done
	else
		cat "$1"
	fi
}
case "$1" in
-f)
	if [ -n "$NFT_SCRATCH" ]; then
		[ -z "$NFT_LOADS" ] || echo "$2" >>"$NFT_LOADS"
		cat "$2" >"$scratch.in" && expand "$scratch.in" >"$scratch"; exit $?
	fi
	log; exit 0 ;;
list | -s)
	if [ -n "$NFT_SCRATCH" ]; then cat "$scratch"; else cat "$NFT_LIVE"; fi ;;
*) log; exit 1 ;;
esac`,
}

// with merges maps of stubs or fixture files, later maps winning
func with(maps ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

var (
	baseOnce  sync.Once
	baseStubs string
	baseErr   error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if baseStubs != "" {
		_ = os.RemoveAll(baseStubs)
	}
	os.Exit(code)
}

// writeStubs writes each stub as a shell script whose log call logs its name and arguments
func writeStubs(dir string, body map[string]string) error {
	for name, b := range body {
		sh := "#!/bin/sh\nargs=\"$*\"\n" +
			"log() { echo \"${0##*/} $args\" >> \"$STUB_LOG\"; }\n" + b + "\n"
		if err := os.WriteFile(filepath.Join(dir, name), []byte(sh), 0o755); err != nil {
			return err
		}
	}
	return nil
}

// stubPath puts a test's own stubs ahead of the shared fresh host ones and the system's tools
func stubPath(t *testing.T, over map[string]string) string {
	t.Helper()
	// The shared folder is written once, since macOS checks every new executable on first run
	baseOnce.Do(func() {
		if baseStubs, baseErr = os.MkdirTemp("", "host-stubs-"); baseErr != nil {
			return
		}
		body := map[string]string{}
		for k, v := range freshHost {
			body[k] = v
		}
		for _, k := range forbidden {
			body[k] = `echo "FORBIDDEN ${0##*/} $*" >> "$STUB_LOG"; exit 0`
		}
		baseErr = writeStubs(baseStubs, body)
	})
	if baseErr != nil {
		t.Fatal(baseErr)
	}
	own := map[string]string{}
	for k, v := range over {
		if !strings.HasPrefix(k, "env:") {
			own[k] = v
		}
	}
	dir := t.TempDir()
	if err := writeStubs(dir, own); err != nil {
		t.Fatal(err)
	}
	sep := string(os.PathListSeparator)
	return dir + sep + baseStubs + sep + "/usr/bin" + sep + "/bin"
}

// fixture writes files under a fake root, a trailing slash makes a directory
func fixture(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		p := filepath.Join(root, name)
		if strings.HasSuffix(name, "/") {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// script runs a script of this folder against stubs and a fake root
func script(t *testing.T, root string, over map[string]string, args ...string) (string, error) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is not installed")
	}
	pools := filepath.Join(t.TempDir(), "mining-pools.txt")
	if err := os.WriteFile(pools, []byte("# test list\n203.0.113.9/32\n198.51.100.0/24\n"),
		0o644); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(t.TempDir(), "stub.log")
	cmd := exec.Command(bash, args...)
	cmd.Env = append(os.Environ(), "PATH="+stubPath(t, over), "STUB_LOG="+logFile,
		"BUGNET_HOST_ROOT="+root, "BUGNET_MINING_POOLS="+pools)
	for k, v := range over {
		if strings.HasPrefix(k, "env:") {
			cmd.Env = append(cmd.Env, strings.TrimPrefix(k, "env:")+"="+v)
		}
	}
	b, err := cmd.CombinedOutput()
	log, _ := os.ReadFile(logFile)
	for _, l := range strings.Split(string(log), "\n") {
		if strings.HasPrefix(l, "FORBIDDEN ") {
			t.Errorf("%v started %q", args, strings.TrimPrefix(l, "FORBIDDEN "))
		}
		if f := strings.Fields(l); len(f) > 1 && writes(f) {
			t.Errorf("%v changed the host with %q", args, l)
		}
	}
	return string(b), err
}

// writes tells a reading call of a dual-use command from one that changes the host
func writes(f []string) bool {
	cmd, verb := f[0], f[1]
	switch cmd {
	case "systemctl":
		return verb != "is-enabled" && verb != "is-active" && verb != "show" && verb != "cat"
	case "nft":
		return verb != "list" && verb != "-s" && verb != "-t" && verb != "-j"
	case "ufw":
		return verb != "status"
	case "sysctl":
		return verb != "-n"
	case "ip":
		if verb == "route" {
			return len(f) < 3 || f[2] != "show"
		}
		return verb != "-br" && verb != "link" && verb != "addr"
	}
	return false
}

func dryRun(t *testing.T, root string, over map[string]string, args ...string) string {
	t.Helper()
	out, err := script(t, root, over, append([]string{"setup-host.sh", "--dry-run"}, args...)...)
	if err != nil {
		t.Fatalf("setup-host.sh --dry-run %v: %v\n%s", args, err, out)
	}
	return out
}

func lines(out string) []string {
	var ls []string
	for _, l := range strings.Split(out, "\n") {
		ls = append(ls, strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(l), "|")))
	}
	return ls
}

func TestSetupInstallsHWEKernel(t *testing.T) {
	root := fixture(t, map[string]string{"etc/fstab": "UUID=a / ext4 defaults 0 1\n" +
		"/dev/disk/by-uuid/b none swap sw 0 0\n"})
	out := dryRun(t, root, nil)
	if !has(lines(out), "+ apt-get install -y linux-generic-hwe-22.04") {
		t.Errorf("the dry run installs no HWE kernel:\n%s", out)
	}
	reboots := regexp.MustCompile(`(?m)^setup-host\.sh: reboot`).FindAllString(out, -1)
	if len(reboots) != 1 {
		t.Errorf("%d reboot lines, want 1:\n%s", len(reboots), out)
	}
	if !has(lines(out), "+ swapoff -a") || strings.Contains(afterWrite(out, "/etc/fstab"),
		"swap") {
		t.Errorf("swap stays on or in /etc/fstab:\n%s", out)
	}

	booted := map[string]string{
		"uname":      `[ "$1" = -r ] && echo 6.8.0-149-generic || echo Linux`,
		"dpkg-query": `echo "install ok installed"`,
	}
	out = dryRun(t, root, booted)
	if strings.Contains(out, "linux-generic-hwe-22.04") ||
		regexp.MustCompile(`(?m)^setup-host\.sh: reboot`).MatchString(out) {
		t.Errorf("a host on 6.8 installs or reboots again:\n%s", out)
	}
}

// afterWrite returns the content a dry run prints for one written file
func afterWrite(out, path string) string {
	var body []string
	in := false
	for _, l := range strings.Split(out, "\n") {
		switch {
		case strings.HasPrefix(l, "+ write "+path+" "):
			in = true
		case in && strings.HasPrefix(l, "  | "):
			body = append(body, strings.TrimPrefix(l, "  | "))
		case in:
			return strings.Join(body, "\n")
		}
	}
	return strings.Join(body, "\n")
}

func TestSetupLeavesPoolAndUnits(t *testing.T) {
	out := dryRun(t, fixture(t, nil), nil)
	if strings.Contains(out, "pool init") {
		t.Errorf("the plain dry run makes the pool:\n%s", out)
	}
	if m := regexp.MustCompile(`(?m)^\+ systemctl (enable|start|restart)\b.*bugnet-host.*$`).
		FindString(out); m != "" {
		t.Errorf("the plain dry run starts a daemon unit: %q", m)
	}
	for _, u := range []string{"bugnet-host.service", "bugnet-host-relay.socket",
		"bugnet-host-relay.service", "bugnet-host-logs.service"} {
		if !strings.Contains(out, "+ write /etc/systemd/system/"+u+" ") {
			t.Errorf("the dry run does not install %s", u)
		}
	}
	if !has(lines(out), `+ systemctl enable --now run-bugnet\x2dhost-jail.mount`) {
		t.Errorf("the dry run does not mount the jail tmpfs:\n%s", out)
	}
	// R37, the relay's folder is its group's alone, made once the user exists
	ls := lines(out)
	relay := "+ install -d -m 0750 -o root -g bnrelay /var/lib/bugnet-host/relay"
	if !has(ls, relay) || index(ls, relay) < index(ls, "+ useradd --system --user-group "+
		"--no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin bnrelay") {
		t.Errorf("the dry run does not make the relay's folder after its user:\n%s", out)
	}

	if out, err := script(t, fixture(t, nil), nil, "setup-host.sh", "--dry-run", "--pool"); err ==
		nil || !strings.Contains(out, "/opt/bugnet/host/current/bugnet-hostctl") {
		t.Errorf("--pool without the daemon passed (%v):\n%s", err, out)
	}
	hostctl := "opt/bugnet/host/current/bugnet-hostctl"
	made := fixture(t, map[string]string{hostctl: "#!/bin/sh\n",
		"var/lib/bugnet-host/thin.json": "{}\n"})
	if out = dryRun(t, made, nil, "--pool"); strings.Contains(out, "pool init") {
		t.Errorf("--pool makes the pool again:\n%s", out)
	}
}

func TestTemplatesOnRootDisk(t *testing.T) {
	old := `run-bugnet\x2dhost-templates.mount`
	if _, err := os.Stat("systemd/" + old); err == nil {
		t.Errorf("systemd/%s still ships a templates tmpfs (ruling R5)", old)
	}
	for _, l := range unitLines(t, "systemd/bugnet-host.service") {
		if strings.Contains(l, "/run/bugnet-host/templates") {
			t.Errorf("bugnet-host.service still needs the templates tmpfs: %q", l)
		}
	}
	out := dryRun(t, fixture(t, nil), nil)
	if !has(lines(out), "+ install -d -m 0700 -o root -g root /var/lib/bugnet-host/templates") {
		t.Errorf("the dry run makes no templates directory on the root disk:\n%s", out)
	}
	if strings.Contains(out, old) {
		t.Errorf("a fresh host gets the templates tmpfs:\n%s", out)
	}

	mounted := fixture(t, map[string]string{"etc/systemd/system/" + old: "[Mount]\n",
		"run/bugnet-host/templates/": ""})
	ls := lines(dryRun(t, mounted, nil))
	for _, want := range []string{"+ systemctl disable --now " + old,
		"+ rm -f /etc/systemd/system/" + old, "+ systemctl daemon-reload",
		"+ rmdir --ignore-fail-on-non-empty /run/bugnet-host/templates"} {
		if !has(ls, want) {
			t.Errorf("a host with the templates tmpfs does not %q:\n%s", want,
				strings.Join(ls, "\n"))
		}
	}
	if index(ls, "+ systemctl disable --now "+old) > index(ls, "+ rm -f /etc/systemd/system/"+old) {
		t.Error("the unit file goes before the tmpfs is unmounted")
	}

	for _, tc := range []struct {
		stat, mounted, want string
		pass                bool
	}{
		{"700 root:root", "", "ok templates-dir", true},
		{"755 root:root", "", "fail templates-dir: ", false},
		{"700 root:root", "tmpfs", "fail templates-dir: ", false},
	} {
		over := map[string]string{
			"stat": `echo "` + tc.stat + `"`,
			"findmnt": `case "$*" in *--mountpoint*) [ -n "` + tc.mounted + `" ] && ` +
				`echo "` + tc.mounted + `" && exit 0; exit 1 ;; esac; echo "/ /dev/sda4 ext4"`,
		}
		out, err := checkHost(t, fixture(t, nil), over, "templates-dir")
		if (err == nil) != tc.pass || !strings.Contains(out, tc.want) {
			t.Errorf("stat %q, mounted %q: passed %v, want %v and %q:\n%s", tc.stat, tc.mounted,
				err == nil, tc.pass, tc.want, out)
		}
	}
}

func TestMiningPoolsFile(t *testing.T) {
	list := "# test list\n203.0.113.9/32\n198.51.100.0/24\n"
	out := dryRun(t, fixture(t, nil), nil)
	if got := afterWrite(out, "/etc/bugnet-host/mining-pools.txt"); got+"\n" != list {
		t.Errorf("mining-pools.txt is not the list as shipped:\n%s", got)
	}
	if strings.Contains(out, "+ write /etc/bugnet-host/nftables/mining.nft") {
		t.Errorf("the dry run still writes a mining set for the host table:\n%s", out)
	}
	if conf := afterWrite(out, "/etc/nftables.conf"); strings.Contains(conf, "mining") {
		t.Errorf("/etc/nftables.conf still includes a mining set:\n%s", conf)
	}
	left := fixture(t, map[string]string{"etc/bugnet-host/nftables/mining.nft": "add element\n"})
	if out = dryRun(t, left, nil); !has(lines(out),
		"+ rm -f /etc/bugnet-host/nftables/mining.nft") {
		t.Errorf("an installed mining.nft stays:\n%s", out)
	}

	dir := t.TempDir()
	bad := filepath.Join(dir, "pools.txt")
	if err := os.WriteFile(bad, []byte("203.0.113.9/32\nexample.com\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := script(t, fixture(t, nil), map[string]string{"env:BUGNET_MINING_POOLS": bad},
		"setup-host.sh", "--dry-run")
	if err == nil || !strings.Contains(out, "example.com") {
		t.Errorf("a list with a host name passed (%v):\n%s", err, out)
	}
	var big strings.Builder
	for i := 0; i <= 10000; i++ {
		fmt.Fprintf(&big, "10.%d.%d.0/24\n", i/256, i%256)
	}
	many := filepath.Join(dir, "many.txt")
	if err := os.WriteFile(many, []byte(big.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err = script(t, fixture(t, nil), map[string]string{"env:BUGNET_MINING_POOLS": many},
		"setup-host.sh", "--dry-run")
	if err == nil || !strings.Contains(out, "10001") {
		t.Errorf("a list of 10,001 ranges passed (%v):\n%s", err, out)
	}

	shipped := read(t, "../vps/config/mining-pools.txt")
	for _, tc := range []struct {
		installed, want string
		pass            bool
	}{
		{shipped, "ok mining-pools", true},
		{shipped + "192.0.2.1/32\n", "fail mining-pools: ", false},
	} {
		root := fixture(t, map[string]string{"etc/bugnet-host/mining-pools.txt": tc.installed})
		out, err := checkHost(t, root, nil, "mining-pools")
		if (err == nil) != tc.pass || !strings.Contains(out, tc.want) {
			t.Errorf("check-host mining-pools passed %v, want %v and %q:\n%s", err == nil,
				tc.pass, tc.want, out)
		}
	}
}

func TestUdevKeepsOffThinDevices(t *testing.T) {
	rule := read(t, "56-bugnet-thin.rules")
	joined := strings.ReplaceAll(rule, "\\\n", "")
	for _, want := range []string{`ENV{DM_NAME}=="bugnet-thin*"`,
		`ENV{DM_UDEV_DISABLE_DISK_RULES_FLAG}="1"`, `ENV{DM_UDEV_DISABLE_OTHER_RULES_FLAG}="1"`,
		`OPTIONS:="nowatch"`} {
		if !strings.Contains(joined, want) {
			t.Errorf("56-bugnet-thin.rules lacks %s", want)
		}
	}
	// The pool's partitions are never probed and keep a link of their own (R36, Task 11)
	// The other rules flag keeps 69-bcache.rules from probing and registering the data partition
	var part string
	for _, l := range strings.Split(joined, "\n") {
		if strings.Contains(l, `ENV{PARTNAME}`) {
			part = l
		}
	}
	for _, want := range []string{`ENV{DEVTYPE}=="partition"`,
		`ENV{PARTNAME}=="bugnet-thin-meta|bugnet-thin-data"`,
		`ENV{UDEV_DISABLE_PERSISTENT_STORAGE_RULES_FLAG}="1"`,
		`ENV{DM_UDEV_DISABLE_OTHER_RULES_FLAG}="1"`, `OPTIONS:="nowatch"`,
		`SYMLINK+="disk/by-id/$env{PARTNAME}"`} {
		if !strings.Contains(part, want) {
			t.Errorf("the rule for the pool's partitions lacks %s:\n%s", want, part)
		}
	}
	const path = "/etc/udev/rules.d/56-bugnet-thin.rules"
	out := dryRun(t, fixture(t, nil), nil)
	if got := afterWrite(out, path); got+"\n" != rule {
		t.Errorf("the dry run does not install the rule as shipped:\n%s", got)
	}
	ls := lines(out)
	if !has(ls, "+ udevadm control --reload") || index(ls, "+ udevadm control --reload") <
		index(ls, "+ write "+path+" (0644 root:root)") {
		t.Errorf("the dry run does not reload udev after the rule:\n%s", out)
	}
	same := fixture(t, map[string]string{strings.TrimPrefix(path, "/"): rule})
	if out := dryRun(t, same, nil); strings.Contains(out, path) ||
		strings.Contains(out, "udevadm") {
		t.Errorf("an installed rule is written or reloaded again:\n%s", out)
	}

	for _, tc := range []struct {
		files map[string]string
		want  string
		pass  bool
	}{
		{map[string]string{strings.TrimPrefix(path, "/"): rule}, "ok udev-thin", true},
		{map[string]string{strings.TrimPrefix(path, "/"): rule + "# edited\n"},
			"fail udev-thin: ", false},
		{nil, "fail udev-thin: " + path + " is missing", false},
	} {
		out, err := checkHost(t, fixture(t, tc.files), nil, "udev-thin")
		if (err == nil) != tc.pass || !strings.Contains(out, tc.want) {
			t.Errorf("check-host udev-thin passed %v, want %v and %q:\n%s", err == nil, tc.pass,
				tc.want, out)
		}
	}
}

// setupFiles returns the rule files setup-host.sh installs, lab rules and marker when open
func setupFiles(t *testing.T, open bool) map[string]string {
	t.Helper()
	table := read(t, "bugnet_host.nft")
	files := map[string]string{"etc/bugnet-host/nftables/bugnet_host.nft": table}
	var args []string
	if open {
		args = []string{"--lab"}
	}
	out := dryRun(t, fixture(t, files), nil, args...)
	files["etc/nftables.conf"] = afterWrite(out, "/etc/nftables.conf") + "\n"
	if open {
		files["etc/bugnet-host/nftables/lab.nft"] = afterWrite(out,
			"/etc/bugnet-host/nftables/lab.nft") + "\n"
		files["var/lib/bugnet-host/lab-open"] = afterWrite(out, "/var/lib/bugnet-host/lab-open") +
			"\n"
	}
	return files
}

// liveTable writes the text a live host table lists as under nftFake
func liveTable(t *testing.T, parts ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "live.nft")
	if err := os.WriteFile(p, []byte(strings.Join(parts, "")), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// armed returns the dry run's change lines up to the revert timer, and fails without one
func armed(t *testing.T, name, out string) []string {
	t.Helper()
	var before []string
	for _, l := range strings.Split(out, "\n") {
		if !strings.HasPrefix(l, "+ ") {
			continue
		}
		if strings.HasPrefix(l, "+ systemd-run --unit=bugnet-host-nft-revert --collect "+
			"--on-active=300 --timer-property=AccuracySec=1s /bin/bash "+
			"/var/lib/bugnet-host/nft-revert/revert.sh") {
			return before
		}
		before = append(before, l)
	}
	t.Errorf("%s changes the host rules with no revert armed:\n%s", name, out)
	return nil
}

func TestRevertArmedFirst(t *testing.T) {
	closed := setupFiles(t, false)
	open := setupFiles(t, true)
	quiet := map[string]string{"ufw": `log; [ "$1" = status ] && echo "Status: inactive"; exit 0`}
	for _, tc := range []struct {
		name  string
		files map[string]string
		over  map[string]string
		args  []string
		after string
	}{
		{"the plain run", nil, nil, nil, "+ write /etc/bugnet-host/nftables/bugnet_host.nft "},
		{"--lab", with(closed), quiet, []string{"--lab"},
			"+ write /etc/bugnet-host/nftables/lab.nft "},
		{"--after-lab", with(open, map[string]string{"opt/lab/bin/": ""}), quiet,
			[]string{"--after-lab"}, "+ rm -f /etc/bugnet-host/nftables/lab.nft"},
		{"ufw_off", with(closed), with(nftFake, map[string]string{
			"env:NFT_LIVE": liveTable(t, read(t, "bugnet_host.nft"))}), nil,
			"+ ufw --force disable"},
	} {
		out := dryRun(t, fixture(t, tc.files), tc.over, tc.args...)
		for _, l := range armed(t, tc.name, out) {
			saving := strings.Contains(l, " /var/lib/bugnet-host/nft-revert")
			nftPkg := l == "+ apt-get update -q" || l == "+ apt-get install -y nftables"
			if !saving && !nftPkg {
				t.Errorf("%s changes the host before the revert is armed: %q", tc.name, l)
			}
		}
		if !strings.Contains(out, tc.after) {
			t.Errorf("%s does not %q:\n%s", tc.name, tc.after, out)
		}
		if n := strings.Count(out, "+ systemd-run "); n != 1 {
			t.Errorf("%s arms %d revert timers, want 1", tc.name, n)
		}
	}

	busy := map[string]string{"systemctl": `log; case "$*" in ` +
		`*bugnet-host-nft-revert.timer*) exit 0 ;; esac; ` +
		`case "$1" in is-enabled) exit 1 ;; is-active) exit 3 ;; esac; exit 0`}
	for _, args := range [][]string{nil, {"--lab"}, {"--after-lab"}} {
		files := with(closed)
		if len(args) > 0 && args[0] == "--after-lab" {
			files = with(open)
		}
		out, err := script(t, fixture(t, files), busy,
			append([]string{"setup-host.sh", "--dry-run"}, args...)...)
		if err == nil || !strings.Contains(out, "earlier run is armed") {
			t.Errorf("%v ran with an earlier revert armed (%v):\n%s", args, err, out)
		}
		if m := regexp.MustCompile(`(?m)^\+ .*$`).FindString(out); m != "" {
			t.Errorf("%v refused only after %q", args, m)
		}
	}
}

func TestRevertRestoresFiles(t *testing.T) {
	files := with(setupFiles(t, true),
		map[string]string{"etc/bugnet-host/nftables/mining.nft": "x\n"})
	out := dryRun(t, fixture(t, files), with(nftFake, map[string]string{
		"env:NFT_LIVE": liveTable(t, "table inet bugnet_host {\n}\n")}), "--after-lab")
	saved := "/var/lib/bugnet-host/nft-revert/"
	for _, f := range []string{"/etc/nftables.conf", "/etc/bugnet-host/nftables/bugnet_host.nft",
		"/etc/bugnet-host/nftables/mining.nft", "/etc/bugnet-host/nftables/lab.nft",
		"/var/lib/bugnet-host/lab-open"} {
		if want := "+ cp -p " + f + " " + saved + filepath.Base(f); !has(lines(out), want) {
			t.Errorf("--after-lab does not save %s before it changes:\n%s", f, out)
		}
	}
	if afterWrite(out, saved+"ruleset.nft") != "table inet bugnet_host {\n}" {
		t.Errorf("the live ruleset is not saved:\n%s", out)
	}
	revert := afterWrite(out, saved+"revert.sh")
	if !strings.HasPrefix(revert, "#!/bin/bash\n") {
		t.Fatalf("no revert script:\n%s", out)
	}

	// The revert runs against stubs with a save holding all but lab.nft and the marker
	save := t.TempDir()
	for name, body := range map[string]string{"nftables.conf": "conf\n",
		"bugnet_host.nft": "table\n", "mining.nft": "mining\n", "ruleset.nft": "rules\n",
		"ufw-active": "ufw was active\n"} {
		if err := os.WriteFile(filepath.Join(save, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	re := regexp.MustCompile(`(?m)^save=/var/lib/bugnet-host/nft-revert$`)
	if !re.MatchString(revert) {
		t.Fatalf("the revert script names no save folder:\n%s", revert)
	}
	revert = re.ReplaceAllString(revert, "save="+save)
	path := filepath.Join(t.TempDir(), "revert.sh")
	if err := os.WriteFile(path, []byte(revert+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	stubs := t.TempDir()
	body := map[string]string{}
	for _, c := range []string{"mkdir", "cp", "rm", "nft", "ufw", "logger"} {
		body[c] = "log"
	}
	if err := writeStubs(stubs, body); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(t.TempDir(), "revert.log")
	cmd := exec.Command("bash", path)
	cmd.Env = append(os.Environ(), "PATH="+stubs, "STUB_LOG="+logFile)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the revert script failed: %v\n%s", err, b)
	}
	calls := lines(read(t, logFile))
	order := []string{
		"cp -p " + save + "/nftables.conf /etc/nftables.conf",
		"cp -p " + save + "/bugnet_host.nft /etc/bugnet-host/nftables/bugnet_host.nft",
		"cp -p " + save + "/mining.nft /etc/bugnet-host/nftables/mining.nft",
		"rm -f /etc/bugnet-host/nftables/lab.nft",
		"rm -f /var/lib/bugnet-host/lab-open",
		"nft delete table inet bugnet_host",
		"nft -f " + save + "/ruleset.nft",
		"ufw --force enable",
	}
	last := -1
	for _, want := range order {
		i := index(calls, want)
		if i < 0 || i < last {
			t.Errorf("the revert does not %q in order:\n%s", want, strings.Join(calls, "\n"))
		}
		last = i
	}
}

func TestLabRulesComeAndGo(t *testing.T) {
	table := read(t, "bugnet_host.nft")
	installed := map[string]string{"etc/bugnet-host/nftables/bugnet_host.nft": table}
	out := dryRun(t, fixture(t, installed), nil, "--lab")
	lab := afterWrite(out, "/etc/bugnet-host/nftables/lab.nft")
	for _, chain := range []string{"input", "forward", "postrouting"} {
		re := regexp.MustCompile(`(?m)^insert rule inet bugnet_host ` + chain +
			` .*"labtap\*".*$`)
		if !re.MatchString(lab) {
			t.Errorf("--lab inserts no %s rule for the lab taps:\n%s", chain, lab)
		}
		block(t, table, "chain "+chain)
	}
	if !strings.Contains(lab, "masquerade") {
		t.Errorf("--lab gives the lab taps no SNAT:\n%s", lab)
	}
	conf := afterWrite(out, "/etc/nftables.conf")
	if !strings.Contains(conf, `include "/etc/bugnet-host/nftables/lab.nft"`) {
		t.Errorf("--lab leaves the lab rules out of /etc/nftables.conf:\n%s", conf)
	}
	if !regexp.MustCompile(`(?m)^\+ systemctl (start|reload) nftables\.service$`).
		MatchString(out) || !strings.Contains(out, "+ write /var/lib/bugnet-host/lab-open ") {
		t.Errorf("--lab loads nothing or leaves no marker:\n%s", out)
	}

	open := map[string]string{
		"etc/bugnet-host/nftables/bugnet_host.nft": table,
		"etc/bugnet-host/nftables/lab.nft":         lab + "\n",
		"etc/nftables.conf":                        conf + "\n",
		"etc/sysctl.d/90-lab.conf":                 "vm.max_map_count = 4194304\n",
		"var/lib/bugnet-host/lab-open":             "open\n",
		"opt/lab/bin/":                             "",
		"opt/lab/dl/firecracker/":                  "",
		"opt/lab/img/":                             "",
		"opt/lab/results/":                         "",
	}
	out = dryRun(t, fixture(t, open), nil, "--after-lab")
	for _, want := range []string{"+ rm -f /etc/bugnet-host/nftables/lab.nft",
		"+ rm -rf /opt/lab/bin", "+ rm -rf /opt/lab/dl/firecracker",
		"+ rm -f /etc/sysctl.d/90-lab.conf", "+ systemctl restart systemd-sysctl.service",
		"+ gpasswd -d bugnet kvm", "+ gpasswd -d bugnet lxd",
		"+ rm -f /var/lib/bugnet-host/lab-open"} {
		if !has(lines(out), want) {
			t.Errorf("--after-lab does not %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "/opt/lab/img") || strings.Contains(out, "/opt/lab/results") {
		t.Errorf("--after-lab touches the lab's images or results:\n%s", out)
	}
	ls := lines(out)
	if index(ls, "+ rm -f /etc/sysctl.d/90-lab.conf") >
		index(ls, "+ systemctl restart systemd-sysctl.service") {
		t.Error("the sysctls are applied again before 90-lab.conf goes")
	}
	conf = afterWrite(out, "/etc/nftables.conf")
	if !strings.Contains(conf, `include "/etc/bugnet-host/nftables/bugnet_host.nft"`) ||
		strings.Contains(conf, "lab") {
		t.Errorf("--after-lab loads\n%s", conf)
	}
	if !regexp.MustCompile(`(?m)^\+ systemctl (start|reload) nftables\.service$`).
		MatchString(out) {
		t.Errorf("--after-lab does not reload the table as shipped:\n%s", out)
	}

	stray := map[string]string{"ps": `echo "77 firecracker 0::/user.slice/user-1000.slice"`}
	out, err := script(t, fixture(t, open), stray, "setup-host.sh", "--dry-run", "--after-lab")
	if err == nil || !strings.Contains(out, "77") {
		t.Errorf("--after-lab passed with a lab VM still running (%v):\n%s", err, out)
	}
}

func TestLabRerunIdempotent(t *testing.T) {
	open := setupFiles(t, true)
	table := read(t, "bugnet_host.nft")
	lab := open["etc/bugnet-host/nftables/lab.nft"]
	for _, tc := range []struct {
		name, live string
		load       bool
	}{
		{"a second --lab", table + lab, false},
		{"--lab after a boot that lost the lab rules", table, true},
	} {
		out := dryRun(t, fixture(t, open), with(nftFake, map[string]string{
			"env:NFT_LIVE": liveTable(t, tc.live)}), "--lab")
		changes := regexp.MustCompile(`(?m)^\+ .*$`).FindAllString(out, -1)
		if !tc.load && len(changes) > 0 {
			t.Errorf("%s changes the host:\n%s", tc.name, out)
		}
		if !tc.load {
			continue
		}
		armed(t, tc.name, out)
		if !regexp.MustCompile(`(?m)^\+ systemctl (start|reload) nftables\.service$`).
			MatchString(out) {
			t.Errorf("%s does not load the rules again:\n%s", tc.name, out)
		}
		if strings.Contains(out, "+ write /etc/") || strings.Contains(out, "+ rm ") {
			t.Errorf("%s rewrites rule files that are right:\n%s", tc.name, out)
		}
	}
}

func checkHost(t *testing.T, root string, over map[string]string, items ...string) (string,
	error) {
	t.Helper()
	return script(t, root, over, append([]string{"check-host.sh"}, items...)...)
}

func TestCheckHostFailsOnStrayFirecracker(t *testing.T) {
	for _, tc := range []struct {
		ps, want string
		pass     bool
	}{
		{"1 systemd 0::/init.scope\n" +
			"4242 firecracker 0::/user.slice/user-1000.slice/session-3.scope",
			"fail firecracker-outside-core: ", false},
		{"4243 firecracker 0::/bugnet.slice/bugnet-vms.slice.evil/bugnet-vm-s7.scope/vmm",
			"fail ", false},
		{"4244 firecracker 0::/bugnet.slice/bugnet-vms.slice", "fail ", false},
		// R7 moved every VM out of the core's unit, so a VMM left there is a stray
		{"4247 firecracker 0::/system.slice/bugnet-host.service/vms/vm-0123/fc", "fail ", false},
		{"4248 firecracker 0::/bugnet.slice/bugnet-vms.slice/other.scope/vmm", "fail ", false},
		{"4245 firecracker 0::/bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope/vmm\n" +
			"4246 sshd 0::/system.slice/ssh.service", "ok firecracker-outside-core", true},
	} {
		ps := "cat <<'EOF'\n" + tc.ps + "\nEOF"
		out, err := checkHost(t, fixture(t, nil), map[string]string{"ps": ps},
			"firecracker-outside-core")
		if (err == nil) != tc.pass || !strings.Contains(out, tc.want) {
			t.Errorf("ps %q: passed %v, want %v and %q:\n%s", tc.ps, err == nil, tc.pass,
				tc.want, out)
		}
		if !tc.pass && !regexp.MustCompile(`fail firecracker-outside-core: .*42`).MatchString(out) {
			t.Errorf("the fail line does not name the pid:\n%s", out)
		}
	}
}

func TestCheckHostSkips(t *testing.T) {
	items := []string{"pool", "units", "lab-removed", "bugnet-groups", "host-table"}
	lab := fixture(t, map[string]string{"var/lib/bugnet-host/lab-open": "open\n",
		"opt/lab/bin/": ""})
	out, err := checkHost(t, lab, nil, items...)
	if err != nil {
		t.Errorf("skips failed the check: %v\n%s", err, out)
	}
	for _, it := range items {
		if !regexp.MustCompile(`(?m)^skip ` + it + `: `).MatchString(out) {
			t.Errorf("%s does not read skip:\n%s", it, out)
		}
	}

	shipped := fixture(t, map[string]string{"var/lib/bugnet-host/lab-open": "open\n",
		"opt/lab/bin/": "", "opt/bugnet/host/current/": ""})
	out, err = checkHost(t, shipped, nil, "lab-removed", "bugnet-groups", "host-table")
	for _, it := range []string{"lab-removed", "bugnet-groups", "host-table"} {
		if err == nil || !strings.Contains(out, "fail "+it+": ") {
			t.Errorf("%s still skips for an open lab once the daemon is shipped:\n%s", it, out)
		}
	}

	for _, left := range []string{"opt/lab/bin/", "opt/lab/dl/firecracker/",
		"etc/sysctl.d/90-lab.conf", "etc/bugnet-host/nftables/lab.nft"} {
		out, err = checkHost(t, fixture(t, map[string]string{left: ""}), nil, "lab-removed")
		if err == nil || !strings.Contains(out, "fail lab-removed: ") ||
			!strings.Contains(out, strings.TrimSuffix(left, "/")) {
			t.Errorf("a closed lab with %s left passed:\n%s", left, out)
		}
	}
	out, err = checkHost(t, fixture(t, map[string]string{"opt/lab/bin/": ""}), nil,
		"bugnet-groups")
	if err == nil || !strings.Contains(out, "fail bugnet-groups: ") {
		t.Errorf("a closed lab with bugnet in kvm and lxd passed:\n%s", out)
	}
	clean := map[string]string{"id": `echo "bugnet adm sudo"`}
	kept := fixture(t, map[string]string{"opt/lab/img/": "", "opt/lab/results/": ""})
	out, err = checkHost(t, kept, clean, "lab-removed", "bugnet-groups")
	if err != nil || !strings.Contains(out, "ok lab-removed") ||
		!strings.Contains(out, "ok bugnet-groups") {
		t.Errorf("a removed lab does not read ok (%v):\n%s", err, out)
	}
}

func TestCheckHostNeedsShippedCopies(t *testing.T) {
	alone := filepath.Join(t.TempDir(), "check-host.sh")
	if err := os.WriteFile(alone, []byte(read(t, "check-host.sh")), 0o755); err != nil {
		t.Fatal(err)
	}
	pools := read(t, "../vps/config/mining-pools.txt")
	root := fixture(t, map[string]string{
		"etc/sysctl.d/90-bugnet-host.conf":                 read(t, "sysctl.conf"),
		"etc/bugnet-host/nftables/bugnet_host.nft":         read(t, "bugnet_host.nft"),
		"etc/bugnet-host/mining-pools.txt":                 pools,
		"etc/systemd/system/bugnet-host.service":           "",
		"etc/systemd/system/bugnet-host-relay.socket":      "",
		"etc/systemd/system/bugnet-host-relay.service":     "",
		"etc/systemd/system/bugnet-host-logs.service":      "",
		`etc/systemd/system/run-bugnet\x2dhost-jail.mount`: "",
		"etc/udev/rules.d/56-bugnet-thin.rules":            read(t, "56-bugnet-thin.rules"),
	})
	out, err := script(t, root, nil, alone, "sysctls", "unit-files", "host-table", "mining-pools",
		"udev-thin")
	if err == nil {
		t.Errorf("check-host passed with no shipped copies beside it:\n%s", out)
	}
	for _, it := range []string{"sysctls", "unit-files", "host-table", "mining-pools",
		"udev-thin"} {
		if !regexp.MustCompile(`(?m)^fail ` + it + `: .*shipped .*missing`).MatchString(out) {
			t.Errorf("%s does not fail on a missing shipped copy:\n%s", it, out)
		}
	}
}

func TestCheckHostTable(t *testing.T) {
	table := read(t, "bugnet_host.nft")
	conf := "include \"/etc/bugnet-host/nftables/bugnet_host.nft\"\n"
	changed := strings.Replace(table, "tcp dport 22 accept", "tcp dport 2222 accept", 1)
	for _, tc := range []struct {
		name, installed, conf, live, want string
	}{
		{"the shipped table", table, conf, table, "ok host-table: sha256 "},
		{"a live table with one rule changed", table, conf, changed, "fail host-table: live "},
		{"a boot config that loads another table", table,
			"include \"/etc/bugnet-host/nftables/other.nft\"\n", table,
			"fail host-table: /etc/nftables.conf "},
		{"an installed table file that differs", changed, conf, table,
			"fail host-table: /etc/bugnet-host/nftables/bugnet_host.nft differs"},
		{"no live table", table, conf, "", "fail host-table: table inet bugnet_host is not"},
	} {
		root := fixture(t, map[string]string{
			"etc/bugnet-host/nftables/bugnet_host.nft": tc.installed,
			"etc/bugnet-host/nftables/other.nft":       changed,
			"etc/nftables.conf":                        tc.conf,
		})
		live := filepath.Join(t.TempDir(), "absent.nft")
		if tc.live != "" {
			live = liveTable(t, tc.live)
		}
		loads := filepath.Join(t.TempDir(), "loads")
		out, err := checkHost(t, root, with(nftFake, map[string]string{"env:NFT_LIVE": live,
			"env:NFT_LOADS": loads}), "host-table")
		if (err == nil) != strings.HasPrefix(tc.want, "ok") || !strings.Contains(out, tc.want) {
			t.Errorf("%s: want %q:\n%s", tc.name, tc.want, out)
		}
		if !strings.HasPrefix(tc.want, "ok") {
			continue
		}
		wd, _ := os.Getwd()
		if got := lines(read(t, loads)); index(got, filepath.Join(wd, "bugnet_host.nft")) < 0 {
			t.Errorf("%s: the reference is not the shipped file loaded in a scratch netns: %q",
				tc.name, got)
		}
	}
}

// TestCheckHostTableLive runs on the self host as root, where nft and netns are real
func TestCheckHostTableLive(t *testing.T) {
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("set BUGNET_HOST_LIVE=1 and run it as root on the self host")
	}
	if os.Geteuid() != 0 {
		t.Fatal("the live test needs root")
	}
	run := func(args ...string) (string, error) {
		b, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		return string(b), err
	}
	sum := regexp.MustCompile(`(?m)^ok host-table: sha256 ([0-9a-f]{64})$`)
	out, err := run("bash", "check-host.sh", "host-table")
	host := sum.FindStringSubmatch(out)
	if err != nil || host == nil {
		t.Fatalf("the installed table does not agree with the shipped one (%v):\n%s", err, out)
	}
	t.Logf("host: %s", strings.TrimSpace(out))

	ns := fmt.Sprintf("bnhost-live-%d", os.Getpid())
	if out, err := run("ip", "netns", "add", ns); err != nil {
		t.Fatalf("ip netns add: %v\n%s", err, out)
	}
	t.Cleanup(func() { _, _ = run("ip", "netns", "del", ns) })
	in := func(args ...string) (string, error) {
		return run(append([]string{"ip", "netns", "exec", ns}, args...)...)
	}
	if out, err := in("nft", "-f", "bugnet_host.nft"); err != nil {
		t.Fatalf("the shipped table does not load: %v\n%s", err, out)
	}
	out, err = in("bash", "check-host.sh", "host-table")
	if m := sum.FindStringSubmatch(out); err != nil || m == nil || m[1] != host[1] {
		t.Fatalf("the shipped table in a netns reads otherwise than the host (%v):\n%s", err, out)
	}
	t.Logf("netns: %s", strings.TrimSpace(out))
	if out, err := in("nft", "add", "element", "inet", "bugnet_host", "dev_sources",
		"{ 192.0.2.7 timeout 2m }"); err != nil {
		t.Fatalf("nft add element: %v\n%s", err, out)
	}
	out, err = in("bash", "check-host.sh", "host-table")
	if m := sum.FindStringSubmatch(out); err != nil || m == nil || m[1] != host[1] {
		t.Errorf("a dev_sources entry changes the reading (%v):\n%s", err, out)
	}
	if out, err := in("nft", "insert", "rule", "inet", "bugnet_host", "input", "tcp", "dport",
		"2222", "accept"); err != nil {
		t.Fatalf("nft insert rule: %v\n%s", err, out)
	}
	out, err = in("bash", "check-host.sh", "host-table")
	if err == nil || !strings.Contains(out, "fail host-table: live ") {
		t.Errorf("one changed rule still reads ok (%v):\n%s", err, out)
	}
	t.Logf("changed: %s", strings.TrimSpace(out))
}

func TestWatchdogDriverLoadsAtBoot(t *testing.T) {
	unit := "/etc/systemd/system/bugnet-watchdog.service"
	out := dryRun(t, fixture(t, nil), nil)
	got := afterWrite(out, unit)
	for _, want := range []string{"ExecStart=/sbin/modprobe softdog", "WantedBy=sysinit.target",
		"Before=sysinit.target", "DefaultDependencies=no"} {
		if !has(lines(got), want) {
			t.Errorf("with no board watchdog the unit lacks %q:\n%s", want, got)
		}
	}
	if !has(lines(out), "+ systemctl enable bugnet-watchdog.service") ||
		strings.Contains(out, "modules-load.d/bugnet-host-watchdog") {
		t.Errorf("the driver is left to modules-load.d, which skips deny-listed drivers:\n%s", out)
	}

	board := fixture(t, map[string]string{"sys/class/watchdog/watchdog0/identity": "iTCO_wdt\n"})
	if got = afterWrite(dryRun(t, board, nil), unit); !has(lines(got),
		"ExecStart=/sbin/modprobe iTCO_wdt") {
		t.Errorf("a board watchdog is not picked:\n%s", got)
	}
	picked := fixture(t, map[string]string{
		"etc/systemd/system/bugnet-watchdog.service": "ExecStart=/sbin/modprobe iTCO_wdt\n"})
	out = dryRun(t, picked, nil)
	if got = afterWrite(out, unit); strings.Contains(out, "+ modprobe sp5100_tco") ||
		!has(lines(got), "ExecStart=/sbin/modprobe iTCO_wdt") {
		t.Errorf("an earlier pick is not kept:\n%s", out)
	}
}

// poolDisk is the disk the installer left, with one empty ext4 partition mounted on /sdb
var poolDisk = map[string]string{
	"lsblk": `echo "/dev/sdb disk "; echo "/dev/sdb1 part "; echo "/dev/sdb2 part /sdb"`,
}

func TestPoolLaysOutTheDisk(t *testing.T) {
	const (
		hostctl = "opt/bugnet/host/current/bugnet-hostctl"
		meta    = "/dev/disk/by-id/bugnet-thin-meta"
		data    = "/dev/disk/by-id/bugnet-thin-data"
		fstab   = "UUID=a / ext4 defaults 0 1\n" +
			"/dev/disk/by-uuid/f63c /sdb ext4 defaults 0 1\n"
	)
	blank := map[string]string{hostctl: "#!/bin/sh\n", "sdb/lost+found/": "", "etc/fstab": fstab}
	out := dryRun(t, fixture(t, blank), poolDisk, "--pool")
	inOrder(t, out, `^\+ write /etc/udev/rules\.d/56-bugnet-thin\.rules `,
		`^\+ umount /sdb$`, `^\+ write /etc/fstab `,
		`^\+ wipefs -a /dev/sdb2 /dev/sdb1 /dev/sdb$`, `^\+ sgdisk --zap-all /dev/sdb$`,
		`^\+ sgdisk -n 1:1MiB:\+1GiB -t 1:8300 -c 1:bugnet-thin-meta -n 2:0:-1M -t 2:8300 `+
			`-c 2:bugnet-thin-data /dev/sdb$`,
		`^\+ partprobe /dev/sdb$`, `^\+ udevadm settle$`, `^\+ wipefs -a `+meta+` `+data+`$`,
		`^\+ /opt/bugnet/host/current/bugnet-hostctl pool init --meta `+meta+` --data `+
			data+`$`)
	if got := afterWrite(out, "/etc/fstab"); strings.Contains(got, "/sdb") ||
		!strings.Contains(got, "UUID=a /") {
		t.Errorf("/etc/fstab still mounts /sdb or lost the root line:\n%s", got)
	}
	if strings.Contains(out, "debconf") {
		t.Errorf("a host whose grub installs to no pool disk changes grub-pc:\n%s", out)
	}

	// grub-pc installs to both disks after the install, so the pool disk leaves its list
	booted := with(blank, map[string]string{"dev/sda": "", "dev/sdb": ""})
	grub := map[string]string{"lsblk": poolDisk["lsblk"], "debconf-show": `echo "* grub-pc/` +
		`install_devices: /dev/disk/by-id/ata-A, /dev/disk/by-id/ata-B"`}
	root := fixture(t, booted)
	for link, to := range map[string]string{"ata-A": "../../sda", "ata-B": "../../sdb"} {
		if err := os.MkdirAll(filepath.Join(root, "dev/disk/by-id"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(to, filepath.Join(root, "dev/disk/by-id", link)); err != nil {
			t.Fatal(err)
		}
	}
	out = dryRun(t, root, grub, "--pool")
	inOrder(t, out, `^\+ sh -c echo 'grub-pc grub-pc/install_devices multiselect `+
		`/dev/disk/by-id/ata-A' \| debconf-set-selections$`, `^\+ sgdisk --zap-all /dev/sdb$`)
	grub["debconf-show"] = `echo "* grub-pc/install_devices: /dev/disk/by-id/ata-B"`
	if out, err := script(t, root, grub, "setup-host.sh", "--dry-run", "--pool"); err == nil ||
		!strings.Contains(out, "grub-pc boots from /dev/sdb alone") ||
		strings.Contains(out, "+ sgdisk") {
		t.Errorf("a pool disk grub alone boots from was wiped (%v):\n%s", err, out)
	}

	// review Minor 3, a dry run before the first ship shows the layout it would make
	unshipped := with(blank, nil)
	delete(unshipped, hostctl)
	out = dryRun(t, fixture(t, unshipped), poolDisk, "--pool")
	inOrder(t, out, `bugnet-hostctl is missing until ship-host\.sh --first`,
		`^\+ sgdisk --zap-all /dev/sdb$`, `^\+ /opt/bugnet/host/current/bugnet-hostctl pool init `)

	// A disk laid out before keeps its partitions, which get a fresh pool
	laid := with(blank, map[string]string{strings.TrimPrefix(meta, "/"): "",
		strings.TrimPrefix(data, "/"): ""})
	out = dryRun(t, fixture(t, laid), poolDisk, "--pool")
	if strings.Contains(out, "sgdisk") || strings.Contains(out, "umount") ||
		!has(lines(out), "+ /opt/bugnet/host/current/bugnet-hostctl pool init --meta "+meta+
			" --data "+data) {
		t.Errorf("a laid out disk is wiped again or gets no pool:\n%s", out)
	}

	for _, tc := range []struct {
		name  string
		files map[string]string
		lsblk string
		want  string
	}{
		{"a file on /sdb", with(blank, map[string]string{"sdb/keep.txt": "x"}), poolDisk["lsblk"],
			"keep.txt"},
		{"the root disk", blank, `echo "/dev/sdb disk "; echo "/dev/sdb1 part /"`, "/dev/sdb1"},
		{"swap", blank, `echo "/dev/sdb disk "; echo "/dev/sdb1 part [SWAP]"`, "swap"},
		{"an LVM volume", blank, `echo "/dev/sdb disk "; echo "/dev/sdb1 part "; ` +
			`echo "/dev/mapper/vg-x lvm "`, "lvm"},
	} {
		out, err := script(t, fixture(t, tc.files), map[string]string{"lsblk": tc.lsblk},
			"setup-host.sh", "--dry-run", "--pool")
		if err == nil || !strings.Contains(out, tc.want) || strings.Contains(out, "+ sgdisk") {
			t.Errorf("%s: --pool passed (%v) or wiped:\n%s", tc.name, err, out)
		}
	}
}

// inOrder fails unless each pattern matches a line of out, each after the one before
func inOrder(t *testing.T, out string, pats ...string) {
	t.Helper()
	ls := strings.Split(out, "\n")
	at := -1
	for _, p := range pats {
		re := regexp.MustCompile(p)
		found := -1
		for i := at + 1; i < len(ls); i++ {
			if re.MatchString(ls[i]) {
				found = i
				break
			}
		}
		if found < 0 {
			t.Errorf("no line matches %q after line %d:\n%s", p, at+1, out)
			return
		}
		at = found
	}
}

func TestCheckHostDaemonItems(t *testing.T) {
	units := `log; case "$1" in is-enabled|is-active) exit 0;; esac; exit 0`
	routes := `case "$*" in "route show type blackhole 10.12.0.0/16") ` +
		`echo "blackhole 10.12.0.0/16";; esac; exit 0`
	shipped := map[string]string{"opt/bugnet/host/current/": "",
		"var/lib/bugnet-host/images/": "", "sys/fs/cgroup/bugnet-host-helpers/": ""}

	out, err := checkHost(t, fixture(t, nil), nil, "units", "daemon-dirs", "blackhole")
	for _, it := range []string{"units", "daemon-dirs", "blackhole"} {
		if err != nil || !strings.Contains(out, "skip "+it+": ") {
			t.Errorf("%s does not skip before the first ship (%v):\n%s", it, err, out)
		}
	}
	out, err = checkHost(t, fixture(t, shipped), map[string]string{"systemctl": units,
		"ip": routes}, "units", "blackhole")
	if err != nil || !strings.Contains(out, "ok units") || !strings.Contains(out, "ok blackhole") {
		t.Errorf("a shipped host does not read ok (%v):\n%s", err, out)
	}
	// R54, each of the three timers must be enabled and active
	for _, timer := range []string{"bugnet-host-window.timer", "bugnet-host-ping.timer",
		"bugnet-host-fcwatch.timer"} {
		off := `log; [ "$2" = ` + timer + ` ] || [ "$3" = ` + timer + ` ] && exit 3; exit 0`
		out, err = checkHost(t, fixture(t, shipped), map[string]string{"systemctl": off},
			"units")
		if err == nil || !strings.Contains(out, "fail units: ") || !strings.Contains(out, timer) {
			t.Errorf("units passed with %s off (%v):\n%s", timer, err, out)
		}
	}
	out, err = checkHost(t, fixture(t, shipped), map[string]string{"ip": `exit 0`}, "blackhole")
	if err == nil || !strings.Contains(out, "fail blackhole: ") {
		t.Errorf("blackhole passed with no route (%v):\n%s", err, out)
	}
	for _, gone := range []string{"var/lib/bugnet-host/images/",
		"sys/fs/cgroup/bugnet-host-helpers/"} {
		files := with(shipped, nil)
		delete(files, gone)
		out, err = checkHost(t, fixture(t, files), nil, "daemon-dirs")
		if err == nil || !strings.Contains(out, "fail daemon-dirs: ") ||
			!strings.Contains(out, strings.TrimSuffix(gone, "/")) {
			t.Errorf("daemon-dirs passed with %s missing (%v):\n%s", gone, err, out)
		}
	}
	// R54, the images folder must be 0711 root's, read by its mode, not by the script's text
	for mode, want := range map[string]string{"711 root:root": "ok daemon-dirs",
		"755 root:root": "/var/lib/bugnet-host/images is 755 root:root, want 711 root:root"} {
		out, _ = checkHost(t, fixture(t, shipped), map[string]string{"stat": `echo "` + mode +
			`"`}, "daemon-dirs")
		if !strings.Contains(out, want) {
			t.Errorf("daemon-dirs with images at %s lacks %q:\n%s", mode, want, out)
		}
	}
	// R37, the relay's folder must be 0750, owned by root with the group bnrelay
	for relay, want := range map[string]string{"750 root:bnrelay": "ok state-dirs",
		"750 root:bugnet-host": "/var/lib/bugnet-host/relay is 750 root:bugnet-host, want " +
			"750 root:bnrelay"} {
		st := `case "$3" in */relay) echo "` + relay + `";; */keys) echo "700 root:root";; ` +
			`*/logs) echo "750 bnlogs:bnlogs";; *) echo "750 root:bugnet-host";; esac`
		out, _ = checkHost(t, fixture(t, nil), map[string]string{"stat": st}, "state-dirs")
		if !strings.Contains(out, want) {
			t.Errorf("state-dirs with the relay at %s lacks %q:\n%s", relay, want, out)
		}
	}
}

// unit-files reads the units ship-host.sh installs only once the daemon is shipped (R54)
func TestCheckHostUnitFilesBeforeShip(t *testing.T) {
	setup := []string{"bugnet-host.service", "bugnet-host-relay.socket",
		"bugnet-host-relay.service", "bugnet-host-logs.service", `run-bugnet\x2dhost-jail.mount`}
	shipped := []string{"bugnet-host-window.service", "bugnet-host-window.timer",
		"bugnet-host-ping.service", "bugnet-host-ping.timer", "bugnet-host-fcwatch.service",
		"bugnet-host-fcwatch.timer", "bugnet-vms.slice"}
	installed := func(names []string) map[string]string {
		files := map[string]string{}
		for _, u := range names {
			files["etc/systemd/system/"+u] = read(t, "systemd/"+u)
		}
		return files
	}
	current := map[string]string{"opt/bugnet/host/current/": ""}

	out, err := checkHost(t, fixture(t, installed(setup)), nil, "unit-files")
	if err != nil || !strings.Contains(out, "ok unit-files: ") {
		t.Errorf("a host setup-host.sh set up fails unit-files before its first ship (%v):\n%s",
			err, out)
	}
	out, err = checkHost(t, fixture(t, with(installed(setup), current)), nil, "unit-files")
	if err == nil || !strings.Contains(out, "fail unit-files: ") {
		t.Errorf("a shipped host with none of the ship's units passes unit-files:\n%s", out)
	}
	for _, u := range shipped {
		if !strings.Contains(out, "/etc/systemd/system/"+u+" is missing") {
			t.Errorf("unit-files does not name %s on a shipped host:\n%s", u, out)
		}
	}
	out, err = checkHost(t, fixture(t, with(installed(setup), installed(shipped), current)), nil,
		"unit-files")
	if err != nil || !regexp.MustCompile(`(?m)^ok unit-files$`).MatchString(out) {
		t.Errorf("a shipped host with every unit does not read ok (%v):\n%s", err, out)
	}
	// the setup units still count before the first ship
	out, err = checkHost(t, fixture(t, installed(shipped)), nil, "unit-files")
	if err == nil || !strings.Contains(out, "bugnet-host.service is missing") {
		t.Errorf("unit-files passed with the core unit missing (%v):\n%s", err, out)
	}
}

// The releases of the ship-host.sh tests, one before the running one, the running one, a new one
const (
	prevRelease = "20261130-0900-0000000"
	oldRelease  = "20261201-1200-0000001"
	newRelease  = "20261207-0300-0000002"
)

// shipStubs run ssh's command here as root would, and keep a ship's builds and copies out
var shipStubs = map[string]string{
	"ssh":  `log; eval "cmd=\${$#}"; exec sh -c "$cmd"`,
	"sudo": `[ "$1" = -n ] && shift; exec "$@"`,
	// a control call runs unbounded here, TestShipHostHungCore covering what a bound ends
	"timeout": `shift; exec "$@"`,
	"systemctl": `log; case "$1 $*" in is-enabled*timer*) echo disabled; exit 1;; ` +
		`is-enabled*) echo enabled; exit 0;; is-active*) exit 0;; esac; exit 0`,
	// now is 0300 UTC on 2026-12-07, and -d reads a time of December 2026 alone
	"date": `case "$*" in *%Y%m%d*) echo 20261207-0300;; "-u +%s") echo 1796612400;; ` +
		`"-u -d "*" +%s") set -- $(echo "$3" | tr 'T:Z-' '    '); ` +
		`echo $((1796601600 + (1$3 - 107) * 86400 + (1$4 - 100) * 3600 + (1$5 - 100) * 60 + ` +
		`1$6 - 100));; *) echo 2026-12-07T03:00:00Z;; esac`,
}

// copyTree copies a folder's files but its Go tests
func copyTree(t *testing.T, from, to string) {
	t.Helper()
	ents, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		src, dst := filepath.Join(from, e.Name()), filepath.Join(to, e.Name())
		if e.IsDir() {
			copyTree(t, src, dst)
			continue
		}
		if strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		b, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(to, 0o755); err != nil {
			t.Fatal(err)
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, b, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
	}
}

func gitIn(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t",
		"-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, b)
	}
}

// pinHostToml gives the identities that call over TCP a certificate pin each
func pinHostToml(src string) string {
	var out []string
	name := ""
	for _, l := range strings.Split(src, "\n") {
		if v, ok := strings.CutPrefix(l, "name = "); ok {
			name = strings.Trim(v, `"`)
		}
		if l == `cert_sha256 = ""` && name != "lab" {
			l = fmt.Sprintf(`cert_sha256 = "%064x"`, len(name))
		}
		out = append(out, l)
	}
	return strings.Join(out, "\n")
}

// shipRepo makes a router checkout on deploy/prod with its proto and run beside it, all clean
func shipRepo(t *testing.T, pinned bool) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	base := t.TempDir()
	router := filepath.Join(base, "router")
	copyTree(t, ".", filepath.Join(router, "deploy/host"))
	toml := read(t, "host.toml")
	if pinned {
		toml = pinHostToml(toml)
	} else {
		toml = regexp.MustCompile(`cert_sha256 = "[0-9a-f]{64}"`).
			ReplaceAllString(toml, `cert_sha256 = ""`)
	}
	tag := regexp.MustCompile(`(?m)^KERNEL_TAG=(.+)$`).FindStringSubmatch(read(t, "pins.conf"))
	for name, body := range map[string]string{
		"deploy/host/host.toml":              toml,
		"deploy/vps/config/mining-pools.txt": read(t, "../vps/config/mining-pools.txt"),
		"deploy/kernel/builds/" + tag[1] + ".json": read(t,
			"../kernel/builds/"+tag[1]+".json"),
		"host/go.mod": "module github.com/bugnet-sh/bugnet-router/host\n",
	} {
		p := filepath.Join(router, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{router, filepath.Join(base, "proto"),
		filepath.Join(base, "run")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		gitIn(t, dir, "init", "-q", "-b", "deploy/prod")
		gitIn(t, dir, "add", "-A")
		gitIn(t, dir, "commit", "-q", "-m", "init")
	}
	return router
}

// healthyCore is a bugnet-hostctl whose core answers status taking creates
const healthyCore = "#!/bin/sh\n[ \"$1\" = status ] || exit 0\n" +
	"printf 'version v1 boot b\\ntaking creates\\nvms 0 of 512\\n'\n"

// shipHost is a server whose core runs oldRelease, with its keys, relay pair and host.env
// A file of extra whose content is - is removed
func shipHost(t *testing.T, extra map[string]string) string {
	t.Helper()
	rel := "opt/bugnet/host/" + oldRelease + "/"
	files := map[string]string{
		rel + "bugnet-hostctl":                         healthyCore,
		rel + "deploy/host/pins.conf":                  "FC_VERSION=v1.18.0\n",
		"var/lib/bugnet-host/keys/host-ca.pem":         "x\n",
		"var/lib/bugnet-host/keys/host-server.pem":     "x\n",
		"var/lib/bugnet-host/keys/host-server-key.pem": "x\n",
		"var/lib/bugnet-host/relay/gate.pem":           "x\n",
		"var/lib/bugnet-host/vms/":                     "",
		"var/lib/bugnet-host/fc-shipped":               "1.18.0\n",
		"etc/bugnet-host/host.env": "BUGNET_HOST_PING_URL=https://ping.example/ok\n" +
			"BUGNET_HOST_FAIL_URL=https://ping.example/fail\n",
	}
	root := fixture(t, with(files, extra))
	for f, v := range extra {
		if v == "-" {
			if err := os.Remove(filepath.Join(root, f)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.Symlink(oldRelease, filepath.Join(root, "opt/bugnet/host/current")); err != nil {
		t.Fatal(err)
	}
	return root
}

// ship runs a router checkout's ship-host.sh against the server root through the ssh stub
func ship(t *testing.T, router, root string, over map[string]string, args ...string) (string,
	error) {
	t.Helper()
	env := map[string]string{"env:BUGNET_HOST_SSH": "tester@self-host",
		"env:BUGNET_HOST_TEST_CACHE": t.TempDir()}
	return script(t, root, with(shipStubs, env, over),
		append([]string{filepath.Join(router, "deploy/host/ship-host.sh")}, args...)...)
}

func shipDry(t *testing.T, router, root string, over map[string]string, args ...string) string {
	t.Helper()
	out, err := ship(t, router, root, over, append([]string{"--dry-run"}, args...)...)
	if err != nil {
		t.Fatalf("ship-host.sh --dry-run %v: %v\n%s", args, err, out)
	}
	return out
}

func TestShipHostDryRunOrder(t *testing.T) {
	router := shipRepo(t, true)
	out := shipDry(t, router, shipHost(t, nil), nil, "--version", newRelease)
	rel := "/opt/bugnet/host/" + newRelease
	inOrder(t, out,
		// R36, the daemon is built without cgo, which its seccomp filter needs
		`^\+ env GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -C `+
			regexp.QuoteMeta(router)+`/host -trimpath -o <stage>/ \./cmd/bugnet-host `+
			`\./cmd/bugnet-hostctl$`,
		`^\+ write <stage>/SHA256SUMS, bugnet-host bugnet-hostctl firecracker jailer vmlinux$`,
		`^\+ tar -C <stage> -cf - \. \| ssh tester@self-host`,
		`^\+ install -d -m 0755 -o root -g root `+rel+`$`,
		// R36, bugnet-host is executable by others, so its memory copier runs as nobody
		`^\+ install -m 0755 -o root -g root <stage>/bugnet-host <stage>/bugnet-hostctl `+
			`<stage>/firecracker <stage>/jailer `+rel+`/$`,
		`^\+ cd `+rel+` && sha256sum --strict --quiet -c SHA256SUMS$`,
		`^\+ ln -sfn `+newRelease+` /opt/bugnet/host/current\.new$`,
		`^\+ mv -T /opt/bugnet/host/current\.new /opt/bugnet/host/current$`,
		`^\+ /opt/bugnet/host/`+oldRelease+`/bugnet-hostctl cordon --reason ship-host$`,
		`^\+ wait up to 60 s while a record in /var/lib/bugnet-host/vms reads creating$`,
		`^\+ systemctl restart bugnet-host\.service bugnet-host-relay\.service `+
			`bugnet-host-logs\.service$`,
		`^\+ wait up to [0-9]+ s for /opt/bugnet/host/current/bugnet-hostctl status to read ok$`,
		`^\+ /opt/bugnet/host/current/bugnet-hostctl uncordon$`,
		`^\+ /opt/bugnet/host/current/bugnet-hostctl status, which must read taking creates$`)
	ls := lines(out)
	for _, want := range []string{
		"+ ln -sfn " + oldRelease + " /opt/bugnet/host/previous.new",
		// R36, bnlogs reads host.toml through the group bugnet-host
		"+ install -m 0640 -o root -g bugnet-host " + rel + "/deploy/host/host.toml " +
			"/etc/bugnet-host/host.toml",
		// R36 and S4, the mining list beside check-host.sh is the one the slots read
		"+ install -m 0644 -o root -g root " + rel + "/deploy/vps/config/mining-pools.txt " +
			"/etc/bugnet-host/mining-pools.txt",
		"+ systemctl daemon-reload",
		// R54, the window, heartbeat and release check timers run
		"+ systemctl enable --now bugnet-host-window.timer bugnet-host-ping.timer " +
			"bugnet-host-fcwatch.timer",
	} {
		if !has(ls, want) {
			t.Errorf("the dry run lacks %q:\n%s", want, out)
		}
	}
	// R54 and S30, every service, socket, timer and slice is installed, the mounts stay setup's
	for _, u := range []string{"bugnet-host.service", "bugnet-host-relay.socket",
		"bugnet-host-relay.service", "bugnet-host-logs.service", "bugnet-host-window.service",
		"bugnet-host-window.timer", "bugnet-host-ping.service", "bugnet-host-ping.timer",
		"bugnet-host-fcwatch.service", "bugnet-host-fcwatch.timer", "bugnet-vms.slice"} {
		if !has(ls, "+ install -m 0644 -o root -g root "+rel+"/deploy/host/systemd/"+u+
			" /etc/systemd/system/"+u) {
			t.Errorf("the dry run does not install %s:\n%s", u, out)
		}
	}
	if strings.Contains(out, ".mount") || strings.Contains(out, "setup-host.sh --pool") ||
		strings.Contains(out, "enable --now bugnet-host.service") {
		t.Errorf("a ship touches the mounts, the pool or the core's enablement:\n%s", out)
	}
	if index(ls, "+ systemctl daemon-reload") > index(ls,
		"+ systemctl restart bugnet-host.service bugnet-host-relay.service "+
			"bugnet-host-logs.service") {
		t.Errorf("the units are reloaded after the restart:\n%s", out)
	}
}

func TestShipHostRollback(t *testing.T) {
	prev := "opt/bugnet/host/" + prevRelease + "/"
	root := shipHost(t, map[string]string{
		prev + "SHA256SUMS":                                         "",
		prev + "bugnet-hostctl":                                     "#!/bin/sh\n",
		prev + "deploy/host/pins.conf":                              "FC_VERSION=v1.17.0\n",
		prev + "deploy/host/host.toml":                              "",
		prev + "deploy/host/systemd/bugnet-host.service":            "",
		prev + "deploy/host/systemd/run-bugnet\\x2dhost-jail.mount": "",
		prev + "deploy/vps/config/mining-pools.txt":                 "",
	})
	if err := os.Symlink(prevRelease, filepath.Join(root, "opt/bugnet/host/previous")); err !=
		nil {
		t.Fatal(err)
	}
	// a rollback ships nothing from here, so it needs no clean tree
	router := shipRepo(t, true)
	if err := os.WriteFile(filepath.Join(router, "README.md"), []byte("dirty\n"),
		0o644); err != nil {
		t.Fatal(err)
	}
	out := shipDry(t, router, root, nil, "--rollback")
	rel := "/opt/bugnet/host/" + prevRelease
	inOrder(t, out,
		`^\+ cd `+rel+` && sha256sum --strict --quiet -c SHA256SUMS$`,
		`^\+ ln -sfn `+prevRelease+` /opt/bugnet/host/current\.new$`,
		`^\+ mv -T /opt/bugnet/host/current\.new /opt/bugnet/host/current$`,
		`^\+ install -m 0640 -o root -g bugnet-host `+rel+`/deploy/host/host\.toml `+
			`/etc/bugnet-host/host\.toml$`,
		`^\+ install -m 0644 -o root -g root `+rel+`/deploy/host/systemd/bugnet-host\.service `+
			`/etc/systemd/system/bugnet-host\.service$`,
		`^\+ /opt/bugnet/host/`+oldRelease+`/bugnet-hostctl cordon --reason ship-host$`,
		`^\+ wait up to 60 s while a record in /var/lib/bugnet-host/vms reads creating$`,
		`^\+ systemctl restart bugnet-host\.service bugnet-host-relay\.service `+
			`bugnet-host-logs\.service$`,
		`^\+ write /var/lib/bugnet-host/fc-shipped \(0644 root:root\)$`, `^  \| 1\.17\.0$`,
		`^\+ wait up to [0-9]+ s for /opt/bugnet/host/current/bugnet-hostctl status to read ok$`,
		`^\+ /opt/bugnet/host/current/bugnet-hostctl uncordon$`)
	if !has(lines(out), "+ ln -sfn "+oldRelease+" /opt/bugnet/host/previous.new") {
		t.Errorf("a rollback does not keep the version it leaves as previous:\n%s", out)
	}
	for _, not := range []string{"go build", "+ tar ", ".mount"} {
		if strings.Contains(out, not) {
			t.Errorf("a rollback runs %q:\n%s", not, out)
		}
	}
	// the version it leaves ran Firecracker 1.18.0, so its templates go not ready (R65)
	if !strings.Contains(out, "every template of every image version goes not ready") {
		t.Errorf("a rollback to Firecracker 1.17.0 does not warn:\n%s", out)
	}

	// adv M8, a socket unit that changes restarts with the relay, since only that applies it
	sock := "etc/systemd/system/bugnet-host-relay.socket"
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(sock)), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		installed string
		restart   bool
	}{{"[Socket]\n", false}, {"[Socket]\nListenStream=old\n", true}} {
		if err := os.WriteFile(filepath.Join(root, prev+"deploy/host/systemd/"+
			"bugnet-host-relay.socket"), []byte("[Socket]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, sock), []byte(tc.installed), 0o644); err !=
			nil {
			t.Fatal(err)
		}
		out = shipDry(t, router, root, nil, "--rollback")
		got := has(lines(out), "+ systemctl restart bugnet-host-relay.socket bugnet-host.service "+
			"bugnet-host-relay.service bugnet-host-logs.service")
		if got != tc.restart {
			t.Errorf("a socket unit %q restarts the socket %v, want %v:\n%s", tc.installed, got,
				tc.restart, out)
		}
	}

	out, err := ship(t, router, shipHost(t, nil), nil, "--dry-run", "--rollback")
	if err == nil || !strings.Contains(out, "no previous version") {
		t.Errorf("a rollback with no previous version passed (%v):\n%s", err, out)
	}
}

func TestShipHostRefusesDirtyTree(t *testing.T) {
	for _, tc := range []struct {
		name, file, want string
		args             []string
		tracked          bool
	}{
		{"a changed host.toml", "deploy/host/host.toml", "uncommitted", nil, true},
		{"a new Go file", "host/extra.go", "untracked", nil, false},
		{"a new unit", "deploy/host/systemd/extra.service", "untracked", nil, false},
		{"a changed proto", "../proto/README.md", "proto", nil, true},
		{"a changed run", "../run/README.md", "run", nil, true},
	} {
		router := shipRepo(t, true)
		p := filepath.Join(router, tc.file)
		if err := os.WriteFile(p, []byte("changed\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		out, err := ship(t, router, shipHost(t, nil), nil, "--dry-run")
		if err == nil || !strings.Contains(out, tc.want) || strings.Contains(out, "+ tar ") ||
			strings.Contains(out, "+ install ") {
			t.Errorf("%s: the ship went on (%v):\n%s", tc.name, err, out)
		}
	}

	// production ships from deploy/prod, another branch only with --allow-branch
	router := shipRepo(t, true)
	gitIn(t, router, "checkout", "-q", "-b", "feat/x")
	out, err := ship(t, router, shipHost(t, nil), nil, "--dry-run")
	if err == nil || !strings.Contains(out, "deploy/prod") || strings.Contains(out, "+ tar ") {
		t.Errorf("a ship from feat/x went on (%v):\n%s", err, out)
	}
	out = shipDry(t, router, shipHost(t, nil), nil, "--allow-branch")
	if !strings.Contains(out, "WARNING") || !strings.Contains(out, "+ tar ") {
		t.Errorf("--allow-branch does not ship with a warning:\n%s", out)
	}

	// adv M6, a version named like a switch's temp link would wedge every later switch
	for _, v := range []string{"current.new", "previous.new", "current", "v2.new"} {
		out, err := ship(t, shipRepo(t, true), shipHost(t, nil), nil, "--dry-run", "--version", v)
		if err == nil || !strings.Contains(out, "never current") ||
			strings.Contains(out, "+ tar ") {
			t.Errorf("a ship of version %s went on (%v):\n%s", v, err, out)
		}
	}

	// S13, a core with an identity unpinned serves no TCP, so that ship is refused
	out, err = ship(t, shipRepo(t, false), shipHost(t, nil), nil, "--dry-run")
	if err == nil || !strings.Contains(out, "self-client") ||
		!strings.Contains(out, "dev-client") || strings.Contains(out, "+ tar ") {
		t.Errorf("a ship with unpinned identities went on (%v):\n%s", err, out)
	}
}

// firstFiles are what the Mac holds for a first ship, the server pair, host.env lines, relay pair
func firstFiles(t *testing.T) (keys, env, relay string) {
	t.Helper()
	dir := t.TempDir()
	keys, relay = filepath.Join(dir, "server"), filepath.Join(dir, "relay")
	for name, body := range map[string]string{
		"server/host-ca.pem": "x\n", "server/host-server.pem": "x\n",
		"server/host-server-key.pem": "secret-key\n",
		"relay/fullchain.pem":        "x\n", "relay/key.pem": "secret-relay-key\n",
		"host.env": "# heartbeat\nBUGNET_HOST_PING_URL=https://ping.example/secret-ok\n" +
			"BUGNET_HOST_FAIL_URL=https://ping.example/secret-fail\n",
	} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return keys, filepath.Join(dir, "host.env"), relay
}

func TestShipHostFirst(t *testing.T) {
	router := shipRepo(t, true)
	keys, env, relay := firstFiles(t)
	fresh := map[string]string{"var/lib/bugnet-host/relay/": "", "var/lib/bugnet-host/keys/": "",
		"etc/bugnet-host/": ""}
	inactive := map[string]string{"systemctl": freshHost["systemctl"]}
	out := shipDry(t, router, fixture(t, fresh), inactive, "--first", "--version", newRelease,
		"--keys", keys, "--env", env, "--relay", relay)
	rel := "/opt/bugnet/host/" + newRelease
	inOrder(t, out,
		`^\+ tar -C <stage> -cf - \. \| ssh tester@self-host`,
		`^\+ cd `+rel+` && sha256sum --strict --quiet -c SHA256SUMS$`,
		`^\+ mv -T /opt/bugnet/host/current\.new /opt/bugnet/host/current$`,
		`^\+ install -m 0600 -o root -g root <stage>/keys/host-server-key\.pem `+
			`/var/lib/bugnet-host/keys/$`,
		`^\+ write /etc/bugnet-host/host\.env \(0600 root:root\), the lines `+
			`BUGNET_HOST_PING_URL BUGNET_HOST_FAIL_URL, values not shown$`,
		`^\+ bash `+rel+`/deploy/host/setup-host\.sh --pool$`,
		`^\+ systemctl enable --now bugnet-host\.service bugnet-host-relay\.socket `+
			`bugnet-host-relay\.service bugnet-host-logs\.service$`,
		`^\+ systemctl enable --now bugnet-host-window\.timer bugnet-host-ping\.timer `+
			`bugnet-host-fcwatch\.timer$`,
		// R54, the release check runs once in its confined unit, so its line never holds the status
		`^\+ systemctl start bugnet-host-fcwatch\.service$`,
		`^\+ write /var/lib/bugnet-host/fc-shipped \(0644 root:root\)$`,
		`^\+ /opt/bugnet/host/current/bugnet-hostctl certs put `,
		`^\+ wait up to [0-9]+ s for /opt/bugnet/host/current/bugnet-hostctl status to read ok$`)
	for _, not := range []string{"cordon", "previous.new", "secret"} {
		if strings.Contains(out, not) {
			t.Errorf("the first ship's dry run shows %q:\n%s", not, out)
		}
	}

	for _, tc := range []struct {
		name  string
		root  map[string]string
		args  []string
		want  string
		setup func(t *testing.T) string
	}{
		{"a started core", nil, []string{"--keys", keys, "--env", env, "--relay", relay},
			"already", func(t *testing.T) string { return shipHost(t, nil) }},
		{"no host.env lines", fresh, []string{"--keys", keys, "--relay", relay},
			"BUGNET_HOST_PING_URL", nil},
		{"no server pair", fresh, []string{"--env", env, "--relay", relay},
			"host-server.pem", nil},
		{"no relay pair", fresh, []string{"--keys", keys, "--env", env}, "--relay", nil},
	} {
		root := ""
		if tc.setup != nil {
			root = tc.setup(t)
		} else {
			root = fixture(t, tc.root)
		}
		over := inactive
		if tc.setup != nil {
			over = nil
		}
		out, err := ship(t, router, root, over,
			append([]string{"--dry-run", "--first"}, tc.args...)...)
		if err == nil || !strings.Contains(out, tc.want) || strings.Contains(out, "+ tar ") {
			t.Errorf("%s: the first ship went on (%v):\n%s", tc.name, err, out)
		}
	}

	// host.env takes the heartbeat and image token lines alone, and never shows a value
	bad := filepath.Join(t.TempDir(), "host.env")
	if err := os.WriteFile(bad, []byte("BUGNET_HOST_PING_URL=https://a/secret-x\n"+
		"AWS_SECRET=secret-y\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := ship(t, router, fixture(t, fresh), inactive, "--dry-run", "--first",
		"--keys", keys, "--env", bad, "--relay", relay)
	if err == nil || !strings.Contains(out, "AWS_SECRET") || strings.Contains(out, "secret-") {
		t.Errorf("a host.env line outside the list passed or showed a value (%v):\n%s", err, out)
	}
}

func TestShipHostRecordsFC(t *testing.T) {
	router := shipRepo(t, true)
	root := shipHost(t, map[string]string{"var/lib/bugnet-host/fc-shipped": "-"})
	out := shipDry(t, router, root, nil, "--version", newRelease)
	// R54, fc-shipped follows the restart, so the old core never sees a version it does not run
	inOrder(t, out,
		`^\+ systemctl restart bugnet-host\.service bugnet-host-relay\.service `+
			`bugnet-host-logs\.service$`,
		`^\+ write /var/lib/bugnet-host/fc-shipped \(0644 root:root\)$`, `^  \| 1\.18\.0$`,
		`^\+ wait up to [0-9]+ s for /opt/bugnet/host/current/bugnet-hostctl status to read ok$`)
}

func TestShipHostFirecrackerChange(t *testing.T) {
	router := shipRepo(t, true)
	const warn = "every template of every image version goes not ready"
	root := shipHost(t, map[string]string{"var/lib/bugnet-host/fc-shipped": "1.17.0\n"})
	out := shipDry(t, router, root, nil, "--version", newRelease)
	ls := lines(out)
	at := -1
	for i, l := range ls {
		if strings.Contains(l, warn) {
			at = i
			break
		}
	}
	// R65, the line comes before the ship changes anything and names the steps
	if at < 0 || at > index(ls, "+ install -d -m 0755 -o root -g root /opt/bugnet/host/"+
		newRelease) || !strings.Contains(out, "1.17.0") ||
		!strings.Contains(out, "scripts/image.sh build self") ||
		!strings.Contains(out, "[images] accept") {
		t.Errorf("a Firecracker change does not warn first with the steps:\n%s", out)
	}
	root = shipHost(t, map[string]string{
		"var/lib/bugnet-host/fc-shipped": "Firecracker v1.18.0 \n"})
	if out = shipDry(t, router, root, nil); strings.Contains(out, warn) {
		t.Errorf("the same Firecracker, padded, warns:\n%s", out)
	}
}

// shipFuncs runs a snippet of shell with ship-host.sh's functions loaded, its last line left out
// Each value of env reaches the snippet as a variable of the environment, and timeout runs its
// command unbounded, a test core ending with 124 as timeout ends a call
func shipFuncs(t *testing.T, env map[string]string, snippet string) string {
	t.Helper()
	src := strings.TrimSuffix(read(t, "ship-host.sh"), "\n")
	last := strings.LastIndex(src, "\n")
	if strings.TrimSpace(src[last+1:]) != `main "$@"` {
		t.Fatalf("ship-host.sh does not end with main: %q", src[last+1:])
	}
	lib := filepath.Join(t.TempDir(), "ship-lib.sh")
	if err := os.WriteFile(lib, []byte(src[:last+1]), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-c", ". \"$1\"\ntimeout() { shift; \"$@\"; }\n"+snippet, "_",
		lib)
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, b)
	}
	return string(b)
}

func TestShipHostStatusLines(t *testing.T) {
	status := "version v1 boot b\ncordoned: ship-host\nvms 0 of 512\n" +
		"problem: reboot required\nproblem: template missing: 2026.12.1 2x2\n" +
		"problem: fc-shipped unreadable: no such file\nproblem: cordoned: ship-host\n"
	for _, tc := range []struct {
		name, before, fcChanged, want string
	}{
		{"a first ship", "", "", "reboot required|template missing: 2026.12.1 2x2|" +
			"fc-shipped unreadable: no such file"},
		// R54, an unread fc-shipped holds the ship even when the old core had it too
		{"lines the old core had", "reboot required\ntemplate missing: 2026.12.1 2x2\n" +
			"fc-shipped unreadable: no such file", "", "fc-shipped unreadable: no such file"},
		// R65, the templates a Firecracker change leaves not ready are no reason to wait
		{"a Firecracker change", "reboot required", "1.17.0",
			"fc-shipped unreadable: no such file"},
	} {
		got := shipFuncs(t, map[string]string{"BEFORE": tc.before, "FC": tc.fcChanged,
			"STATUS": status}, `before=$BEFORE fc_changed=$FC; unexpected "$STATUS"`)
		if strings.ReplaceAll(strings.TrimSuffix(got, "\n"), "\n", "|") != tc.want {
			t.Errorf("%s: the ship waits on %q, want %q", tc.name, got, tc.want)
		}
	}
	// R54, these lines count though the old core had them, a ship clears each
	always := "certificate unreadable: relay: no such file\n" +
		"Firecracker release check unreadable: no such file\n" +
		"Firecracker v1.17.0 runs, v1.18.0 is shipped\n"
	got := shipFuncs(t, map[string]string{"BEFORE": always, "STATUS": "version v1 boot b\n" +
		regexp.MustCompile(`(?m)^`).ReplaceAllString(strings.TrimSuffix(always, "\n"),
			"problem: ")}, `before=$BEFORE fc_changed=; unexpected "$STATUS"`)
	if got != always {
		t.Errorf("the ship does not wait on the lines R54 names:\n%s", got)
	}
	// the core joins its holders' reasons by key, disk, escape, firecracker, hold, host table,
	// operator, recovery and window, and a restarted core sets its own parts again
	for reason, want := range map[string]string{
		"":                            "",
		"ship-host":                   "",
		"ship-host status not ok":     "",
		"escape suspected; ship-host": "escape suspected",
		"escape suspected; ship-host status not ok": "escape suspected",
		"escape suspected; maintenance":             "escape suspected; maintenance",
		// review I2, the window's cordon is never carried as an operator's
		"window":              "",
		"maintenance; window": "maintenance",
		// review Minor 2 and adv M3, a part the core sets itself is never made sticky
		// r2 adv I1, but a failed disk is, a new core missing the kernel's line once it wrapped
		"disk failed: io; escape suspected; ship-host status not ok; window": "disk failed: io; " +
			"escape suspected",
		// a part the core holds twice, its own and the one a ship carried, is kept once
		"disk failed: io; disk failed: io; escape suspected; escape suspected": "disk failed: " +
			"io; escape suspected",
		`the Firecracker version is unread, firecracker --version gave ""; recovery has not ` +
			`finished`: "",
		"the thin pool is full; host table missing or changed: x; maintenance": "maintenance",
		// r3 adv M1, recovery's holds are the core's own, cleared by a sweep once they pass
		"chrony unsynced; maintenance": "maintenance",
		"escape suspected; origins not attached: b1: io; maintenance": "escape suspected; " +
			"maintenance",
		// r4 adv I1, but a stray VMM's hold is carried, a restarted core never raising it again
		"escape suspected; VMM 12 of vm-1 runs outside its scope; maintenance": "escape " +
			"suspected; VMM 12 of vm-1 runs outside its scope; maintenance",
		"VMM 12 of vm-1 unread: no such process": "VMM 12 of vm-1 unread: no such process",
		"host table changed: it reads a, the shipped rules b; jail tmpfs: /run/j is ext4, not " +
			"tmpfs; templates not read back: x; VM vm-2 unread: y; status of vm-3: z; " +
			"orphans unread: w; end vm-4: the record did not read": "",
		// an operator's reason that merely starts like one is still carried
		"VMM maintenance; status of the disk": "VMM maintenance; status of the disk",
	} {
		if got := shipFuncs(t, map[string]string{"REASON": reason},
			`kept_cordon "$REASON"`); got != want {
			t.Errorf("a cordon for %q keeps %q, want %q", reason, got, want)
		}
	}
	// review I1, every cordon part counts but the ship's own and those it carried, old or not
	for _, tc := range []struct{ held, cordon, want string }{
		{"", "ship-host", ""},
		{"", "ship-host status not ok", ""},
		{"", `the Firecracker version is unread, firecracker --version gave ""; ship-host`,
			`cordoned: the Firecracker version is unread, firecracker --version gave ""`},
		{"", "host table missing or changed: bugnet_host differs; ship-host",
			"cordoned: host table missing or changed: bugnet_host differs"},
		{"escape suspected", "escape suspected", ""},
		{"escape suspected; maintenance", "escape suspected; maintenance", ""},
		{"maintenance", "escape suspected; maintenance", "cordoned: escape suspected"},
		{"maintenance", "maintenance; window", "cordoned: window"},
	} {
		got := shipFuncs(t, map[string]string{"HELD": tc.held, "BEFORE": "cordoned: " + tc.cordon,
			"STATUS": "version v1 boot b\ncordoned: " + tc.cordon + "\nvms 0 of 512\n" +
				"problem: cordoned: " + tc.cordon + "\n"},
			`held=$HELD before=$BEFORE fc_changed=; unexpected "$STATUS"`)
		if strings.TrimSuffix(got, "\n") != tc.want {
			t.Errorf("a cordon for %q with %q carried waits on %q, want %q", tc.cordon, tc.held,
				got, tc.want)
		}
	}
}

// fakeCore is a bugnet-hostctl that keeps its cordon holders in files of its folder
// It joins them by key as the core does, disk, escape, auto, operator, window, and keeps disk
const fakeCore = `#!/bin/sh
d=$(dirname "$0")
echo "$*" >> "$d/calls"
case "$1" in
status)
	r=''
	for h in disk escape auto operator window; do
		[ -f "$d/$h" ] && r="${r:+$r; }$(cat "$d/$h")"
	done
	echo "version v1 boot b"
	if [ -n "$r" ]; then echo "cordoned: $r"; else echo "taking creates"; fi
	[ -f "$d/problem" ] && echo "problem: $(cat "$d/problem")"
	[ -n "$r" ] && echo "problem: cordoned: $r"
	exit 0 ;;
cordon) printf '%s' "$3" > "$d/operator" ;;
uncordon) rm -f "$d/operator" "$d/escape" "$d/window" ;;
esac
`

// shipCore runs a snippet against fakeCore with the server half's functions, as root would
// systemctl restart makes the core forget its escape and operator cordons, as a restart does
func shipCore(t *testing.T, setup map[string]string, snippet string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	core := filepath.Join(dir, "cur")
	files := map[string]string{"bugnet-hostctl": fakeCore}
	for k, v := range setup {
		files[k] = v
	}
	if err := os.MkdirAll(filepath.Join(dir, "state/vms"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(core, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(core, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	out := shipFuncs(t, map[string]string{"DIR": dir}, `
base=$DIR old=cur current=$DIR/cur state=$DIR/state root= dry=0 status_wait=2 fc_changed=
mode=ship version=v2 socket_new=0 before= held= answered=0 saved_window=$DIR/window.json
active() { return 0; }
systemctl() { rm -f "$current/escape" "$current/operator"; }
`+snippet)
	calls, _ := os.ReadFile(filepath.Join(core, "calls"))
	return out, string(calls)
}

// adv I2, a held cordon survives a failed status wait and the rollback the script advises
func TestShipHostKeepsCordon(t *testing.T) {
	out, calls := shipCore(t, map[string]string{"escape": "escape suspected",
		"problem": "certificate unreadable: relay: no such file"}, `
read_core
restart_core
if ! ( wait_status ) >/dev/null 2>&1; then echo "the ship failed"; fi
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
rm -f "$current/problem"
before= held=
read_core
restart_core
wait_status >/dev/null
open_sales
echo "after the rollback: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	for _, want := range []string{"the ship failed",
		"after the ship: escape suspected; ship-host status not ok",
		"after the rollback: escape suspected"} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("the run lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(calls, "uncordon") {
		t.Errorf("a ship uncordoned a core cordoned for an escape:\n%s", calls)
	}
	// the escape cordon goes onto the old core and the restarted one before anything else
	if !strings.HasPrefix(calls, "status\ncordon --reason escape suspected\n") {
		t.Errorf("the old core was not cordoned with the kept reason first:\n%s", calls)
	}

	// r2 adv I1, a failed disk's cordon is carried though the new core lost the kernel's line
	line := "blk_update_request: I/O error, dev sdb2, sector 123456 op 0x0:(READ)"
	out, calls = shipCore(t, map[string]string{"disk": "disk failed: " + line,
		"problem": "disk error: " + line}, `
systemctl() { rm -f "$current/escape" "$current/operator" "$current/disk"; }
read_core
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: disk failed: "+line+"\n") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("a ship reopened sales on a failed disk:\n%s\n%s", out, calls)
	}

	// r4 adv I1, a stray VMM's hold the restart forgets is carried, so sales stay closed
	stray := "VMM 4242 of vm-1 runs outside its scope"
	out, calls = shipCore(t, map[string]string{"auto": stray}, `
systemctl() { rm -f "$current/escape" "$current/operator" "$current/auto"; }
read_core
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "the core was cordoned before the ship, for "+stray+", so it "+
		"stays cordoned") || !strings.Contains(out, "after the ship: "+stray+"\n") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("a ship reopened sales while a VMM runs outside its scope:\n%s\n%s", out, calls)
	}

	// with nothing held the ship opens sales and reads them open
	out, calls = shipCore(t, nil, `
read_core
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(sed -n 2p <<<"$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: taking creates\n") ||
		!strings.Contains(calls, "cordon --reason ship-host\n") ||
		!strings.Contains(calls, "cordon --reason ship-host\nstatus\nuncordon\nstatus\n") {
		t.Errorf("a plain ship does not end taking creates:\n%s\n%s", out, calls)
	}
}

// r2 adv M1, the lock sits where only root makes files, and a held one stops the checks at once
func TestShipHostLockFree(t *testing.T) {
	if _, err := exec.LookPath("flock"); err != nil {
		t.Skip("flock is not installed")
	}
	out := shipFuncs(t, map[string]string{"DIR": t.TempDir()}, `
echo "lock at $lock"
lock=$DIR/lock
( lock_free ) && echo "a free lock passes"
exec 8>>"$lock"
flock -n 8
if ! ( lock_free ) 2>&1; then echo "a held lock stops it"; fi
`)
	for _, want := range []string{"lock at /run/bugnet-ship-host.lock\n", "a free lock passes\n",
		"another ship-host.sh run holds", "a held lock stops it\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("the lock check lacks %q:\n%s", want, out)
		}
	}
}

// r2 adv M3, a carried cordon the new core lost after its hold fails the ship, cordoned again
func TestShipHostReadsCarriedCordon(t *testing.T) {
	out, calls := shipCore(t, map[string]string{"escape": "escape suspected"}, `
read_core
restart_core
rm -f "$current/operator"
wait_status >/dev/null
if ! ( open_sales ) 2>&1; then echo "the ship failed"; fi
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "the core lost the cordon the ship carried, for escape suspected") ||
		!strings.Contains(out, "the ship failed\n") ||
		!strings.Contains(out, "after the ship: escape suspected\n") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("a ship called a lost carried cordon kept:\n%s\n%s", out, calls)
	}
	// a carried cordon still there passes
	out, _ = shipCore(t, map[string]string{"escape": "escape suspected"}, `
read_core
restart_core
wait_status >/dev/null
open_sales
`)
	if !strings.Contains(out, "the core was cordoned before the ship, for escape suspected, so "+
		"it stays cordoned") {
		t.Errorf("a carried cordon still there fails the ship:\n%s", out)
	}
}

// r2 review m1, an escape raised while the old core waits out its creates outlives the restart
func TestShipHostRereadsOldCore(t *testing.T) {
	out, calls := shipCore(t, nil, `
read_core
wait_creates() { echo "escape suspected" > "$current/escape"; }
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: escape suspected\n") ||
		!strings.Contains(calls, "cordon --reason ship-host\nstatus\ncordon --reason escape "+
			"suspected\n") || strings.Contains(calls, "uncordon") {
		t.Errorf("an escape raised before the restart was forgotten:\n%s\n%s", out, calls)
	}
	// r3 review m1 and adv M2, that escape goes ahead of a long kept reason, never cut off
	out, calls = shipCore(t, map[string]string{"operator": strings.Repeat("m", 165)}, `
read_core
wait_creates() { echo "escape suspected" > "$current/escape"; }
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: escape suspected; mmm") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("an escape raised during the wait was cut behind a long reason:\n%s\n%s", out,
			calls)
	}
	// r3 adv M2, a problem line the old core raised during the wait is no reason to wait
	out, _ = shipCore(t, nil, `
read_core
wait_creates() { echo "reboot required" > "$current/problem"; }
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(sed -n 2p <<<"$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: taking creates\n") {
		t.Errorf("a problem line the old core raised during the wait failed the ship:\n%s", out)
	}
	// r4 adv M1, but a certificate line then may come from the pair --keys installed, so it counts
	out, calls = shipCore(t, nil, `
read_core
wait_creates() { echo "certificate api expires 2026-12-20T00:00:00Z" > "$current/problem"; }
restart_core
if ! ( wait_status ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "for certificate api expires 2026-12-20T00:00:00Z, so the core "+
		"stays cordoned") || !strings.Contains(out, "the ship failed\n") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("a certificate line raised during the wait passed the ship:\n%s\n%s", out, calls)
	}
	// a window that comes due before the restart stops the ship with the old core cordoned
	out, calls = shipCore(t, nil, `
read_core
wait_creates() { echo window > "$current/window"; }
systemctl() { echo restarted; }
if ! ( restart_core ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "the patch window came due during the ship") ||
		!strings.Contains(out, "the ship failed") || strings.Contains(out, "restarted") ||
		strings.Contains(calls, "uncordon") {
		t.Errorf("a window due before the restart did not stop the ship:\n%s\n%s", out, calls)
	}
}

// silentCore is a bugnet-hostctl whose core refuses every dial until the file up exists
const silentCore = `#!/bin/sh
d=$(dirname "$0")
if [ ! -f "$d/up" ]; then
	echo "refused $*" >> "$d/calls"
	echo "bugnet-hostctl $1: the core does not answer on /run/bugnet-host/sock/ctl.sock: dial" \
		"unix /run/bugnet-host/sock/ctl.sock: connect: connection refused" >&2
	exit 1
fi
exec "$d/core" "$@"
`

// hungCore is a bugnet-hostctl whose core never answers until up exists, ending 124 as timeout does
const hungCore = `#!/bin/sh
d=$(dirname "$0")
if [ ! -f "$d/up" ]; then
	echo "hung $*" >> "$d/calls"
	exit 124
fi
exec "$d/core" "$@"
`

// r4 review m1 and adv M2, a core that takes the dial and never answers holds no call past 30 s
func TestShipHostHungCore(t *testing.T) {
	hung := map[string]string{"bugnet-hostctl": hungCore, "core": fakeCore}
	out, calls := shipCore(t, hung, `
mode=rollback
wait_creates() { echo "waited for creates"; }
systemctl() { echo restarted; : > "$current/up"; }
read_core
restart_core
echo "after the rollback: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "answered neither status nor its cordon within 30 s, so it "+
		"hangs, and it restarts uncordoned") || !strings.Contains(out, "restarted\n") ||
		strings.Contains(out, "waited for creates") ||
		!strings.Contains(out, "after the rollback: ship-host\n") ||
		!strings.HasPrefix(calls, "hung status\nhung cordon --reason ship-host\n"+
			"cordon --reason ship-host\n") {
		t.Errorf("a rollback from a hung core did not restart it:\n%s\n%s", out, calls)
	}
	// a ship stops in its checks
	out, _ = shipCore(t, hung, `
if ! ( read_core ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "the running core does not answer status, so nothing ships") ||
		!strings.Contains(out, "the ship failed\n") {
		t.Errorf("a ship went on with a hung core:\n%s", out)
	}
	// a core that answered status, then hung on the cordon, stops either run before its restart
	for mode, want := range map[string]string{"ship": "or roll back with ship-host.sh --rollback",
		"rollback": "or ship a fixed release, since a second --rollback brings back cur"} {
		out, _ = shipCore(t, hung, `
mode=`+mode+`
systemctl() { echo restarted; }
: > "$current/up"
read_core
rm "$current/up"
if ! ( restart_core ) 2>&1; then echo "the run failed"; fi
`)
		if !strings.Contains(out, "the running core took no cordon (no answer within 30 s)") ||
			!strings.Contains(out, want) || !strings.Contains(out, "the run failed\n") ||
			strings.Contains(out, "restarted") {
			t.Errorf("a %s whose core hung on the cordon went on or says %q:\n%s", mode, want,
				out)
		}
	}
	// an uncordon that gets no answer stops the ship with its way back
	out, _ = shipCore(t, hung, `
if ! ( open_sales ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "the uncordon got no answer, so read") ||
		!strings.Contains(out, "or roll back with ship-host.sh --rollback") ||
		!strings.Contains(out, "the ship failed\n") {
		t.Errorf("an uncordon with no answer passed:\n%s", out)
	}
}

// review m1, hostctl ends a call after call_wait with 124 and gives it no stdin
func TestShipHostCallBound(t *testing.T) {
	if _, err := exec.LookPath("timeout"); err != nil {
		t.Skip("timeout is not installed")
	}
	out := shipFuncs(t, nil, `
unset -f timeout
call_wait=1
SECONDS=0
hostctl sleep 10 || echo "rc $? after $SECONDS s"
hostctl sh -c 'read -r x || true; echo "read [$x]"; exit 3' <<<input || echo "rc $?"
`)
	if !regexp.MustCompile(`(?m)^rc 124 after [12] s$`).MatchString(out) ||
		!strings.Contains(out, "read []\nrc 3\n") {
		t.Errorf("a control call is not bounded or reads the script's stdin:\n%s", out)
	}
}

// r3 review I1, a rollback from a core that answers no call restarts it, a ship stops first
func TestShipHostSilentCore(t *testing.T) {
	silent := map[string]string{"bugnet-hostctl": silentCore, "core": fakeCore}
	out, calls := shipCore(t, silent, `
mode=rollback
wait_creates() { echo "waited for creates"; }
systemctl() { echo restarted; : > "$current/up"; }
read_core
restart_core
echo "after the rollback: $(cordon_of "$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "answers no call, so it serves no API, and it restarts "+
		"uncordoned") || !strings.Contains(out, "restarted\n") ||
		strings.Contains(out, "waited for creates") ||
		!strings.Contains(out, "after the rollback: ship-host\n") ||
		!strings.HasPrefix(calls, "refused status\nrefused cordon --reason ship-host\n"+
			"cordon --reason ship-host\n") {
		t.Errorf("a rollback from a core that answers no call did not restart it:\n%s\n%s", out,
			calls)
	}
	// a core that answered status, then refused the cordon, stops a run before its restart
	for mode, want := range map[string]string{"ship": "or roll back with ship-host.sh --rollback",
		"rollback": "or ship a fixed release, since a second --rollback brings back cur"} {
		out, _ = shipCore(t, silent, `
mode=`+mode+`
systemctl() { echo restarted; }
: > "$current/up"
read_core
rm "$current/up"
if ! ( restart_core ) 2>&1; then echo "the run failed"; fi
`)
		if !strings.Contains(out, "the running core took no cordon (bugnet-hostctl cordon: the "+
			"core does not answer on") || !strings.Contains(out, want) ||
			!strings.Contains(out, "the run failed") || strings.Contains(out, "restarted") {
			t.Errorf("a %s whose core refused the cordon went on or says %q:\n%s", mode, want,
				out)
		}
	}
	// the way back a run names is never a second rollback, which brings back what it left
	got := shipFuncs(t, nil, `old=v1; for mode in ship rollback first; do way_back; echo; done`)
	if got != "roll back with ship-host.sh --rollback\n"+
		"ship a fixed release, since a second --rollback brings back v1\nship a fixed release\n" {
		t.Errorf("the ways back read:\n%s", got)
	}

	// a ship stops in the server's checks, before its build, while the core answers no call
	router := shipRepo(t, true)
	quiet := map[string]string{"opt/bugnet/host/" + oldRelease + "/bugnet-hostctl": "#!/bin/sh\n" +
		"echo 'bugnet-hostctl status: the core does not answer on x' >&2\nexit 1\n"}
	out, err := ship(t, router, shipHost(t, quiet), nil, "--dry-run")
	if err == nil || !strings.Contains(out, "the running core does not answer status, so "+
		"nothing ships") || strings.Contains(out, "go build") || strings.Contains(out, "+ ln ") {
		t.Errorf("a ship went on while the core answers no call (%v):\n%s", err, out)
	}
	// a rollback goes on
	prev := "opt/bugnet/host/" + prevRelease + "/"
	root := shipHost(t, with(quiet, map[string]string{prev + "SHA256SUMS": "",
		prev + "deploy/host/pins.conf": "FC_VERSION=v1.18.0\n"}))
	if err := os.Symlink(prevRelease, filepath.Join(root, "opt/bugnet/host/previous")); err !=
		nil {
		t.Fatal(err)
	}
	out = shipDry(t, router, root, nil, "--rollback")
	ls := lines(out)
	if !strings.Contains(out, "the running core does not answer status, so no earlier cordon") ||
		!has(ls, "+ if that call is refused or gets no answer in 30 s, as status got none, the "+
			"core restarts uncordoned, with no wait for creates or re-read") ||
		!has(ls, "+ systemctl restart bugnet-host.service bugnet-host-relay.service "+
			"bugnet-host-logs.service") {
		t.Errorf("a rollback stopped on a core that answers no call:\n%s", out)
	}
}

// review I1, a cordon the restarted core sets itself holds the ship, the window stops it at once
func TestShipHostWaitsOnCoreCordons(t *testing.T) {
	out, calls := shipCore(t, nil, `
read_core
restart_core
echo "host table missing or changed: bugnet_host differs" > "$current/auto"
if ! ( wait_status ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "for cordoned: host table missing or changed: bugnet_host differs") ||
		!strings.Contains(out, "the ship failed") || strings.Contains(calls, "uncordon") {
		t.Errorf("a core cordoned for its host table passed the wait:\n%s\n%s", out, calls)
	}
	// review I2, a window that came due mid-ship keeps its cordon and is never uncordoned
	out, calls = shipCore(t, nil, `
read_core
restart_core
echo window > "$current/window"
if ! ( wait_status ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out, "the patch window came due during the ship") ||
		strings.Contains(calls, "uncordon") || strings.Count(calls, "status") != 3 {
		t.Errorf("a window that came due mid-ship was waited on or uncordoned:\n%s\n%s", out,
			calls)
	}
	// r3 adv M1, a recovery hold the restarted core cleared is not carried, so sales open
	out, calls = shipCore(t, map[string]string{"auto": "chrony unsynced"}, `
systemctl() { rm -f "$current/escape" "$current/operator" "$current/auto"; }
read_core
restart_core
wait_status >/dev/null
open_sales
echo "after the ship: $(sed -n 2p <<<"$("$current/bugnet-hostctl" status)")"
`)
	if !strings.Contains(out, "after the ship: taking creates\n") ||
		!strings.Contains(calls, "cordon --reason ship-host\n") {
		t.Errorf("a ship kept a recovery hold the new core cleared:\n%s\n%s", out, calls)
	}
	// the post-uncordon read fails a core that still reads cordoned
	out, _ = shipCore(t, nil, `
echo "the thin pool is full" > "$current/auto"
if ! ( open_sales ) 2>&1; then echo "the ship failed"; fi
`)
	if !strings.Contains(out,
		"still reads cordoned after the uncordon, for the thin pool is full") {
		t.Errorf("a core still cordoned after the uncordon passed:\n%s", out)
	}
}

// review I2, no ship or rollback starts while the patch window holds the core or comes soon
func TestShipHostWindowGuard(t *testing.T) {
	router := shipRepo(t, true)
	core := func(lines string) map[string]string {
		ctl := "#!/bin/sh\n[ \"$1\" = status ] || exit 0\nprintf 'version v1 boot b\\n" + lines +
			"vms 0 of 512\\n'\n"
		return map[string]string{"opt/bugnet/host/" + oldRelease + "/bugnet-hostctl": ctl}
	}
	for _, tc := range []struct{ name, lines, want string }{
		{"the window's cordon", `cordoned: window\nproblem: cordoned: window\n`,
			"the patch window cordons the core"},
		{"a drain_by in 10 minutes", `taking creates\ndrain_by 2026-12-07T03:10:00Z\n`,
			"drain_by 2026-12-07T03:10:00Z comes within"},
	} {
		out, err := ship(t, router, shipHost(t, core(tc.lines)), nil, "--dry-run")
		if err == nil || !strings.Contains(out, tc.want) || strings.Contains(out, "+ tar ") {
			t.Errorf("%s: the ship went on (%v):\n%s", tc.name, err, out)
		}
	}
	out := shipDry(t, router, shipHost(t, core(`taking creates\ndrain_by 2026-12-08T04:00:00Z\n`)),
		nil)
	if !strings.Contains(out, "+ tar ") {
		t.Errorf("a drain_by a day away stops the ship:\n%s", out)
	}
	// an operator's cordon is carried to the restarted core and kept at the end
	out = shipDry(t, router, shipHost(t, core(`cordoned: maintenance\n`)), nil)
	ls := lines(out)
	if !has(ls, "+ /opt/bugnet/host/"+oldRelease+"/bugnet-hostctl cordon --reason maintenance") ||
		!has(ls, "+ /opt/bugnet/host/current/bugnet-hostctl cordon --reason maintenance") ||
		strings.Contains(out, "uncordon") {
		t.Errorf("a ship does not keep the operator's cordon:\n%s", out)
	}

	prev := "opt/bugnet/host/" + prevRelease + "/"
	root := shipHost(t, with(core(`cordoned: window\n`), map[string]string{
		prev + "SHA256SUMS": "", prev + "deploy/host/pins.conf": "FC_VERSION=v1.18.0\n"}))
	if err := os.Symlink(prevRelease, filepath.Join(root, "opt/bugnet/host/previous")); err !=
		nil {
		t.Fatal(err)
	}
	out, err := ship(t, router, root, nil, "--dry-run", "--rollback")
	if err == nil || !strings.Contains(out, "the patch window cordons the core") ||
		strings.Contains(out, "+ ln ") {
		t.Errorf("a rollback went on while the window cordons the core (%v):\n%s", err, out)
	}

	// r2 adv M2, the guard counts the old core's stop and the relay's wait too
	out, err = ship(t, router, shipHost(t, core(`taking creates\ndrain_by 2026-12-07T03:16:00Z\n`)),
		nil, "--dry-run")
	if err == nil || !strings.Contains(out, "comes within 1292 s") ||
		strings.Contains(out, "+ tar ") {
		t.Errorf("a drain_by 16 minutes away, within the stop and relay waits, ships:\n%s", out)
	}
	// r2 adv M2, with no core running, the window it saved holds a ship off
	stopped := map[string]string{"systemctl": `log; case "$1 $*" in ` +
		`is-enabled*timer*) echo disabled; exit 1;; is-enabled*) echo enabled; exit 0;; ` +
		`is-active*) exit 3;; esac; exit 0`}
	saved := func(at string) map[string]string {
		return map[string]string{
			"opt/bugnet/host/" + oldRelease + "/bugnet-hostctl": "#!/bin/sh\nexit 1\n",
			"run/bugnet-host/window.json": fmt.Sprintf(`{"boot_id":"b","drain_by":%q}`+"\n",
				at),
		}
	}
	for _, at := range []string{"2026-12-07T03:10:00Z", "2026-12-07T02:00:00Z"} {
		out, err := ship(t, router, shipHost(t, saved(at)), stopped, "--dry-run")
		if err == nil || !strings.Contains(out, "the window it saved for "+at+" is past or") ||
			strings.Contains(out, "+ tar ") {
			t.Errorf("a ship went on with no core answering and a window saved for %s (%v):\n%s",
				at, err, out)
		}
	}
	for _, at := range []string{"2026-12-08T04:00:00Z", "0001-01-01T00:00:00Z"} {
		if out := shipDry(t, router, shipHost(t, saved(at)), stopped); !strings.Contains(out,
			"+ tar ") {
			t.Errorf("a window saved for %s stops the ship:\n%s", at, out)
		}
	}
	// a rollback is the way back from a core that does not answer, so it goes on with a note
	root = shipHost(t, with(saved("2026-12-07T03:10:00Z"), map[string]string{
		prev + "SHA256SUMS": "", prev + "deploy/host/pins.conf": "FC_VERSION=v1.18.0\n"}))
	if err := os.Symlink(prevRelease, filepath.Join(root, "opt/bugnet/host/previous")); err !=
		nil {
		t.Fatal(err)
	}
	out = shipDry(t, router, root, nil, "--rollback")
	if !strings.Contains(out, "a rollback goes on and stops cordoned if the window comes due") ||
		!strings.Contains(out, "+ ln -sfn "+prevRelease+" /opt/bugnet/host/current.new") {
		t.Errorf("a rollback stopped on the saved window of a core that does not answer:\n%s",
			out)
	}

	// r3 adv M3, host.toml's weekly window holds a ship off before any drain_by is set
	week := func(at string) map[string]string {
		return map[string]string{"etc/bugnet-host/host.toml": fmt.Sprintf("[window]\n"+
			"day = \"monday\"\nat = %q\nmax_wait = \"10m\"\n\n[lab]\nat = \"03:20\"\n", at)}
	}
	out, err = ship(t, router, shipHost(t, week("03:10")), nil, "--dry-run")
	if err == nil || !strings.Contains(out, "the weekly patch window, monday 03:10 UTC, comes "+
		"within 1292 s") || strings.Contains(out, "+ tar ") {
		t.Errorf("a ship went on 10 minutes before the weekly window (%v):\n%s", err, out)
	}
	for _, at := range []string{"03:30", "02:50"} {
		if out := shipDry(t, router, shipHost(t, week(at)), nil); !strings.Contains(out,
			"+ tar ") {
			t.Errorf("a weekly window at %s on Monday stops a ship at 03:00:\n%s", at, out)
		}
	}
	root = shipHost(t, with(week("03:10"), map[string]string{prev + "SHA256SUMS": "",
		prev + "deploy/host/pins.conf": "FC_VERSION=v1.18.0\n"}))
	if err := os.Symlink(prevRelease, filepath.Join(root, "opt/bugnet/host/previous")); err !=
		nil {
		t.Fatal(err)
	}
	out = shipDry(t, router, root, nil, "--rollback")
	if !strings.Contains(out, "monday 03:10 UTC, comes within 1292 s, a rollback goes on") ||
		!strings.Contains(out, "+ ln -sfn "+prevRelease+" /opt/bugnet/host/current.new") {
		t.Errorf("a rollback stopped before the weekly window:\n%s", out)
	}
}
