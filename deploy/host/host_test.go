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
	} {
		if got[k] != v {
			t.Errorf("%s is %q, want %q", k, got[k], v)
		}
	}
	if len(got) != 8 {
		t.Errorf("sysctl.conf sets %d keys, want 8: %v", len(got), got)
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
	wantLines(t, "dev_sources", block(t, src, "set dev_sources"), "type ipv4_addr",
		"flags timeout")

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

	out := block(t, src, "chain vm_out")
	wantLines(t, "vm_out", out,
		`oifname != "eno1" counter drop`,
		"limit rate over 60000/second burst 6000 packets counter drop",
		"limit rate over 37500000 bytes/second burst 3750000 bytes counter drop",
		"ip daddr @deny counter drop",
		"ip daddr { 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24 } counter drop",
		"tcp dport { 25, 465, 587 } counter reject with tcp reset",
		"ip daddr @mining counter drop",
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
	wantLines(t, "postrouting", block(t, src, "chain postrouting"),
		"type nat hook postrouting priority srcnat; policy accept;")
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

func TestTmpfsMounts(t *testing.T) {
	for _, tc := range []struct{ unit, where, opts string }{
		{`run-bugnet\x2dhost-templates.mount`, "/run/bugnet-host/templates",
			"nosuid,nodev,noexec,mode=0700,size=3G"},
		{`run-bugnet\x2dhost-jail.mount`, "/run/bugnet-host/jail", "nosuid,mode=0711,size=12G"},
	} {
		wantLines(t, tc.unit, unitLines(t, "systemd/"+tc.unit), "What=tmpfs", "Type=tmpfs",
			"Where="+tc.where, "Options="+tc.opts)
	}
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
	"modprobe", "systemd-run", "systemd-tmpfiles", "install", "rm", "mv", "cp", "mkdir", "chmod",
	"chown", "ln", "tee", "touch", "mount", "umount", "logger", "bugnet-hostctl"}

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

// writeStubs writes each stub as a shell script that can log its call to $STUB_LOG
func writeStubs(dir string, body map[string]string) error {
	for name, b := range body {
		sh := "#!/bin/sh\nlog() { echo \"$(basename \"$0\") $*\" >> \"$STUB_LOG\"; }\n" + b + "\n"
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
			body[k] = `echo "FORBIDDEN $(basename "$0") $*" >> "$STUB_LOG"; exit 0`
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
		f := strings.Fields(l)
		if len(f) > 1 && writes(f[0], f[1]) {
			t.Errorf("%v changed the host with %q", args, l)
		}
	}
	return string(b), err
}

// writes tells a reading call of a dual-use command from one that changes the host
func writes(cmd, verb string) bool {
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
	for _, m := range []string{`run-bugnet\x2dhost-templates.mount`,
		`run-bugnet\x2dhost-jail.mount`} {
		if !has(lines(out), "+ systemctl enable --now "+m) {
			t.Errorf("the dry run does not mount %s:\n%s", m, out)
		}
	}

	if out, err := script(t, fixture(t, nil), nil, "setup-host.sh", "--dry-run", "--pool"); err ==
		nil || !strings.Contains(out, "/opt/bugnet/host/current/bugnet-hostctl") {
		t.Errorf("--pool without the daemon passed (%v):\n%s", err, out)
	}
	hostctl := "opt/bugnet/host/current/bugnet-hostctl"
	shipped := fixture(t, map[string]string{hostctl: "#!/bin/sh\n"})
	out = dryRun(t, shipped, nil, "--pool")
	if !has(lines(out), "+ /opt/bugnet/host/current/bugnet-hostctl pool init") {
		t.Errorf("--pool does not run pool init from current:\n%s", out)
	}
	made := fixture(t, map[string]string{hostctl: "#!/bin/sh\n",
		"var/lib/bugnet-host/thin.json": "{}\n"})
	if out = dryRun(t, made, nil, "--pool"); strings.Contains(out, "pool init") {
		t.Errorf("--pool makes the pool again:\n%s", out)
	}
}

func TestMiningSetFile(t *testing.T) {
	out := dryRun(t, fixture(t, nil), nil)
	got := afterWrite(out, "/etc/bugnet-host/nftables/mining.nft")
	if !strings.Contains(got, "add element inet bugnet_host mining {\n\t203.0.113.9/32,\n"+
		"\t198.51.100.0/24\n}") {
		t.Errorf("mining.nft is\n%s", got)
	}
	bad := filepath.Join(t.TempDir(), "pools.txt")
	if err := os.WriteFile(bad, []byte("203.0.113.9/32\nexample.com\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := script(t, fixture(t, nil), map[string]string{"env:BUGNET_MINING_POOLS": bad},
		"setup-host.sh", "--dry-run")
	if err == nil || !strings.Contains(out, "example.com") {
		t.Errorf("a list with a host name passed (%v):\n%s", err, out)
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
	if !has(lines(out), "+ systemd-run --unit=bugnet-host-nft-revert --collect --on-active=300 "+
		"--timer-property=AccuracySec=1s /bin/bash /var/lib/bugnet-host/nft-revert.sh") {
		t.Errorf("--lab changes input rules with no revert armed:\n%s", out)
	}

	open := map[string]string{
		"etc/bugnet-host/nftables/bugnet_host.nft": table,
		"etc/bugnet-host/nftables/lab.nft":         lab + "\n",
		"etc/nftables.conf":                        conf + "\n",
		"var/lib/bugnet-host/lab-open":             "open\n",
		"opt/lab/bin/":                             "",
	}
	out = dryRun(t, fixture(t, open), nil, "--after-lab")
	for _, want := range []string{"+ rm -f /etc/bugnet-host/nftables/lab.nft",
		"+ rm -rf /opt/lab/bin", "+ gpasswd -d bugnet kvm", "+ gpasswd -d bugnet lxd",
		"+ rm -f /var/lib/bugnet-host/lab-open"} {
		if !has(lines(out), want) {
			t.Errorf("--after-lab does not %q:\n%s", want, out)
		}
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
		{"4243 firecracker 0::/system.slice/bugnet-host.service.evil/vm", "fail ", false},
		{"4244 firecracker 0::/system.slice/bugnet-host.service", "fail ", false},
		{"4245 firecracker 0::/system.slice/bugnet-host.service/vms/vm-0123/fc\n" +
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
	items := []string{"pool", "units", "lab-removed", "bugnet-groups"}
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

	closed := fixture(t, map[string]string{"opt/lab/bin/": ""})
	out, err = checkHost(t, closed, nil, "lab-removed", "bugnet-groups")
	if err == nil || !strings.Contains(out, "fail lab-removed: ") ||
		!strings.Contains(out, "fail bugnet-groups: ") {
		t.Errorf("a closed lab with its binaries and groups left passed:\n%s", out)
	}
	clean := map[string]string{"id": `echo "bugnet adm sudo"`}
	out, err = checkHost(t, fixture(t, nil), clean, "lab-removed", "bugnet-groups")
	if err != nil || !strings.Contains(out, "ok lab-removed") ||
		!strings.Contains(out, "ok bugnet-groups") {
		t.Errorf("a removed lab does not read ok (%v):\n%s", err, out)
	}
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
