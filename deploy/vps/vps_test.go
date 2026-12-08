package vps

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

func TestEgressUnitLoadsX402Credential(t *testing.T) {
	b, err := os.ReadFile("systemd/bugnet-egress@.service")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(b), "\n")
	for _, want := range []string{
		"LoadCredential=egress_x402_client_key:/etc/bugnet/keys/egress-x402-client.key",
		"LoadCredential=egress_ca_key:/etc/bugnet/keys/egress-ca.key",
		"ExecReload=/bin/kill -HUP $MAINPID",
	} {
		found := false
		for _, l := range lines {
			found = found || l == want
		}
		if !found {
			t.Errorf("the egress unit lacks %q", want)
		}
	}
}

func TestCheckComparesPaymentsTimeout(t *testing.T) {
	for _, tc := range []struct {
		egress, payments string
		pass             bool
	}{{"2s", "2s", false}, {"3s", "2s", true}} {
		dir := t.TempDir()
		write := func(name, body string) {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		write("egress.toml", "listen_addr = \"127.0.0.1:9443\"\n\n[x402]\n"+
			"payments_timeout = \""+tc.egress+"\"   # a comment\n")
		write("payments.toml", "[http]\npublic_listen = \"127.0.0.1:8450\"\n\n"+
			"[x402]                 # the signer\nsign_timeout = \""+tc.payments+"\"\n")
		cmd := exec.Command("bash", "check.sh", "timeouts")
		cmd.Env = append(os.Environ(), "BUGNET_ETC="+dir)
		out, err := cmd.CombinedOutput()
		if (err == nil) != tc.pass {
			t.Errorf("egress %s, Payments %s: passed %v, want %v:\n%s", tc.egress, tc.payments,
				err == nil, tc.pass, out)
		}
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// rules are the lines of an nft file that are neither comments nor blank
func rules(src string) []string {
	var out []string
	for _, line := range strings.Split(src, "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

func equal(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestEgressLoopbackRule(t *testing.T) {
	equal(t, rules(read(t, "nftables/egress.nft")), []string{
		"table inet bugnet_egress_lo",
		"delete table inet bugnet_egress_lo",
		"table inet bugnet_egress_lo {",
		"chain output {",
		"type filter hook output priority 0; policy accept;",
		`ip daddr 127.0.0.1 tcp dport 9443 meta skuid "haproxy" accept`,
		`ip daddr 127.0.0.1 tcp dport 9443 meta skuid "bugnet-router" accept`,
		"ip daddr 127.0.0.1 tcp dport 9443 reject with tcp reset",
		"}", "}",
	})
	if !strings.Contains(HAProxyTemplate, "server egress 127.0.0.1:9443 send-proxy-v2") {
		t.Error("the rule guards a port HAProxy's egress backend does not dial")
	}
}

func TestDevFrontLoopbackRule(t *testing.T) {
	equal(t, rules(read(t, "nftables/dev-front.nft")), []string{
		"table inet bugnet_dev_front_lo",
		"delete table inet bugnet_dev_front_lo",
		"table inet bugnet_dev_front_lo {",
		"chain output {",
		"type filter hook output priority 0; policy accept;",
		`ip daddr 127.0.0.1 tcp dport 19443 meta skuid "haproxy" accept`,
		"ip daddr 127.0.0.1 tcp dport 19443 reject with tcp reset",
		"}", "}",
	})
	if !strings.Contains(HAProxyTemplate, "server mac 127.0.0.1:19443 send-proxy-v2") {
		t.Error("the rule guards a port HAProxy's dev backend does not dial")
	}
}

func TestHAProxyRunsAsItsOwnUser(t *testing.T) {
	if !regexp.MustCompile(`(?m)^    user haproxy$`).MatchString(HAProxyTemplate) {
		t.Error("global names no user haproxy, so the loopback rules would refuse its workers")
	}
}

func TestNftUnitLoadsEveryFileAndNeverFlushes(t *testing.T) {
	unit := read(t, "systemd/bugnet-nft.service")
	for _, want := range []string{"Type=oneshot", "RemainAfterExit=yes",
		"for f in /etc/bugnet/nftables/*.nft", "Before=haproxy.service",
		"WantedBy=multi-user.target"} {
		if !strings.Contains(unit, want) {
			t.Errorf("the unit lacks %q", want)
		}
	}
	for _, name := range []string{"nftables/egress.nft", "nftables/dev-front.nft",
		"systemd/bugnet-nft.service"} {
		if strings.Contains(read(t, name), "flush ruleset") {
			t.Errorf("%s flushes the ruleset, which would drop ufw's rules", name)
		}
	}
}

func TestShipRefusesMixedHeads(t *testing.T) {
	tmp := t.TempDir()
	git := func(dir string, args ...string) {
		t.Helper()
		args = append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t",
			"-c", "commit.gpgsign=false"}, args...)
		if out, err := exec.Command("git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	ship := func(checkout string) string {
		path := filepath.Join(checkout, "deploy", "vps", "ship.sh")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(read(t, "ship.sh")), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, name := range []string{"proto", "run", "edges", "router"} {
		canon := filepath.Join(tmp, name)
		git(tmp, "init", "-q", "-b", "main", canon)
		git(canon, "commit", "-q", "--allow-empty", "-m", "one")
		git(canon, "commit", "-q", "--allow-empty", "-m", "two")
		git(canon, "update-ref", "refs/remotes/origin/main", "HEAD")
		git(canon, "worktree", "add", "-q", "-b", "lane", filepath.Join(tmp, "lane", name))
	}
	canon, lane := ship(filepath.Join(tmp, "router")), ship(filepath.Join(tmp, "lane",
		"router"))
	check := func(script string, pass bool, want string, flags ...string) {
		t.Helper()
		cmd := exec.Command("bash", append([]string{script, "--check-heads"}, flags...)...)
		out, err := cmd.CombinedOutput()
		if (err == nil) != pass || !strings.Contains(string(out), want) {
			t.Errorf("%s %v: passed %v, want %v and %q:\n%s", script, flags, err == nil, pass,
				want, out)
		}
	}
	check(canon, true, " main ")
	check(lane, true, " lane ")
	laneProto, laneRun := filepath.Join(tmp, "lane", "proto"), filepath.Join(tmp, "lane",
		"run")
	git(laneProto, "update-ref", "refs/remotes/origin/lane", "HEAD~1")
	check(lane, false, "not at origin/lane")
	git(laneProto, "update-ref", "-d", "refs/remotes/origin/lane")
	git(laneRun, "reset", "-q", "--hard", "HEAD~1")
	check(lane, false, "behind main")
	git(laneRun, "checkout", "-q", "-b", "old")
	check(lane, false, " old ")
	check(lane, true, "WARNING", "--allow-mixed")
	err := os.WriteFile(filepath.Join(tmp, "proto", "x.go"), []byte("package x\n"), 0o644)
	if err != nil {
		t.Fatal(err)
	}
	check(canon, true, "ok, untracked build files (1)")
	git(filepath.Join(tmp, "edges"), "commit", "-q", "--allow-empty", "-m", "three")
	check(canon, false, "not at origin/main")
}

func TestBackupEncryptsKeysAndKeepsFourteen(t *testing.T) {
	for _, tool := range []string{"age", "age-keygen", "pg_dump", "pg_restore"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	db := testenv.DatabaseURL(t)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.Exec(ctx, "create table orders (id text primary key); insert into orders "+
		"values ('o1')")
	_ = conn.Close(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	identity, recipients := filepath.Join(tmp, "id"), filepath.Join(tmp, "recipients.txt")
	keys, out := filepath.Join(tmp, "keys"), filepath.Join(tmp, "out")
	if b, err := exec.Command("age-keygen", "-o", identity).CombinedOutput(); err != nil {
		t.Fatalf("age-keygen: %v\n%s", err, b)
	}
	pub, err := exec.Command("age-keygen", "-y", identity).Output()
	if err != nil {
		t.Fatal(err)
	}
	for path, body := range map[string]string{recipients: "# a comment\n" + string(pub),
		filepath.Join(keys, "egress-ca.key"):        "not a real key\n",
		filepath.Join(out, "router-keepme.tar.age"): ""} {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for d := 1; d <= 15; d++ {
		name := filepath.Join(out, fmt.Sprintf("router-202610%02dT031500Z.tar.age", d))
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backup := func(database string) error {
		cmd := exec.Command("bash", "router-backup.sh", recipients)
		cmd.Env = append(os.Environ(), "BUGNET_ROUTER_BACKUP_DIR="+out,
			"BUGNET_ROUTER_BACKUP_KEYS="+keys, "BUGNET_ROUTER_BACKUP_DB="+database,
			"BUGNET_ROUTER_BACKUP_PG_USER=")
		b, err := cmd.CombinedOutput()
		t.Logf("router-backup.sh:\n%s", b)
		return err
	}
	if err := backup(db); err != nil {
		t.Fatal(err)
	}
	names, err := filepath.Glob(filepath.Join(out, "router-2*.tar.age"))
	if err != nil || len(names) != 14 {
		t.Fatalf("kept %d backups (%v), want 14", len(names), err)
	}
	if _, err := os.Stat(filepath.Join(out, "router-keepme.tar.age")); err != nil {
		t.Errorf("a file the script did not name was removed: %v", err)
	}
	newest := names[len(names)-1]
	if fi, err := os.Stat(newest); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the newest backup is %v (%v), want mode 0600", fi.Mode(), err)
	}
	if fi, err := os.Stat(out); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the backup folder is %v (%v), want mode 0700", fi.Mode(), err)
	}
	if bytes.Contains([]byte(read(t, newest)), []byte("not a real key")) {
		t.Error("the backup holds the key file in plain text")
	}
	ex := filepath.Join(tmp, "extract")
	if err := os.Mkdir(ex, 0o700); err != nil {
		t.Fatal(err)
	}
	sh := `age -d -i "$1" "$2" | tar -x -C "$3" -f -`
	b, err := exec.Command("bash", "-c", sh, "-", identity, newest, ex).CombinedOutput()
	if err != nil {
		t.Fatalf("decrypt: %v\n%s", err, b)
	}
	if got := read(t, filepath.Join(ex, "keys", "egress-ca.key")); got != "not a real key\n" {
		t.Errorf("keys/egress-ca.key holds %q", got)
	}
	list, err := exec.Command("pg_restore", "--list", filepath.Join(ex, "database.dump")).Output()
	if err != nil || !bytes.Contains(list, []byte("TABLE DATA public orders")) {
		t.Errorf("the dump lacks the orders rows (%v):\n%s", err, list)
	}

	if err := backup(db + "_missing"); err == nil {
		t.Error("a backup of a missing database passed")
	}
	again, _ := filepath.Glob(filepath.Join(out, "router-2*.tar.age"))
	work, _ := filepath.Glob(filepath.Join(out, ".router-*"))
	if len(again) != 14 || len(work) != 0 {
		t.Errorf("a failed backup left %d backups and %d work folders, want 14 and 0",
			len(again), len(work))
	}
}

func TestLoopbackCheckReadsUserNamesAndUids(t *testing.T) {
	for _, script := range []string{"check.sh", "deploy.sh", "front.sh"} {
		fn := regexp.MustCompile(`(?ms)^allows_user\(\) \{.*?^\}`).FindString(read(t, script))
		if fn == "" {
			t.Fatalf("%s has no allows_user", script)
		}
		for _, tc := range []struct {
			table string
			pass  bool
		}{
			{`meta skuid "root" accept`, true},
			{`meta skuid 0 accept`, true},
			{`meta skuid 01 accept`, false},
			{`meta skuid "haproxy" accept`, false},
		} {
			err := exec.Command("bash", "-c", fn+"\nallows_user \"$1\" root", "-", tc.table).Run()
			if (err == nil) != tc.pass {
				t.Errorf("%s: allows_user %q root passed %v, want %v", script, tc.table, err == nil,
					tc.pass)
			}
		}
	}
}

// bash4 is a bash of version 4 or later, which deploy.sh's associative arrays need
func bash4(t *testing.T) string {
	t.Helper()
	for _, name := range []string{"bash", "/opt/homebrew/bin/bash", "/usr/local/bin/bash"} {
		path, err := exec.LookPath(name)
		if err != nil {
			continue
		}
		out, err := exec.Command(path, "-c", "echo ${BASH_VERSINFO[0]}").Output()
		if n, _ := strconv.Atoi(strings.TrimSpace(string(out))); err == nil && n >= 4 {
			return path
		}
	}
	t.Skip("deploy.sh needs bash 4 or later")
	return ""
}

// logCall is the first line of a stub, which logs its name and arguments to STUB_LOG
const logCall = `printf '%s %s\n' "$(basename "$0")" "$*" >>"$STUB_LOG"` + "\n"

// deployScript sources deploy.sh with the stubs first on PATH and runs body after it, with T a
// scratch directory and STUB_LOG the file the stubs log to, and returns its output and the log
func deployScript(
	t *testing.T, stubs, vars map[string]string, body string,
) (string, string, error) {
	t.Helper()
	bash := bash4(t)
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "stubs")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, src := range stubs {
		err := os.WriteFile(filepath.Join(bin, name), []byte("#!/usr/bin/env bash\n"+src), 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}
	script, err := filepath.Abs("deploy.sh")
	if err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(tmp, "stub.log")
	cmd := exec.Command(bash, "-c", `source "$DEPLOY_SH"`+"\n"+body)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "STUB_LOG="+logFile,
		"T="+tmp, "DEPLOY_SH="+script)
	for k, v := range vars {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	log, _ := os.ReadFile(logFile)
	return string(out), string(log), err
}

// guardStubs answer the live count with STUB_LIVE, fail psql with STUB_PSQL_EXIT and log every
// call, so a test sees what the provider guard ran
var guardStubs = map[string]string{
	"runuser": logCall + `while [[ $# -gt 0 && $1 != -- ]]; do shift; done
shift
exec "$@"
`,
	"psql": logCall + `sed 's/^/sql /' >>"$STUB_LOG"
if [[ ${STUB_PSQL_EXIT:-0} != 0 ]]; then
	echo "psql: could not connect to server" >&2
	exit "$STUB_PSQL_EXIT"
fi
echo "${STUB_LIVE:-0}"
`,
	"bugnet-dev": logCall,
	"curl":       logCall + "exit 7\n",
}

// guardRun runs cmd_deploy on installed, next and DEPLOYED as its files and stops at preflight
func guardRun(t *testing.T, installed, next string, vars map[string]string) (string, string,
	error) {
	t.Helper()
	body := `
etc=$T/etc keys=$T/etc/keys here=$T/bundle opt=$T/opt deployed=$T/etc/deployed
mkdir -p "$etc" "$here/config" "$T/bin" "$opt/router/current"
printf '%s\n' "$NEXT" >"$here/config/router.toml"
[[ -z $INSTALLED ]] || printf '%s\n' "$INSTALLED" >"$etc/router.toml"
[[ -z ${DEPLOYED:-} ]] || printf '%s' "$DEPLOYED" >"$deployed"
cp "$(command -v bugnet-dev)" "$T/bin/bugnet-dev"
cp "$(command -v bugnet-dev)" "$opt/router/current/bugnet-dev"
check_bin_dir() { :; }
check_bundle() { :; }
preflight() { say "preflight reached"; exit 0; }
cmd_deploy v2 "$T/bin"
`
	all := map[string]string{"INSTALLED": installed, "NEXT": next}
	for k, v := range vars {
		all[k] = v
	}
	return deployScript(t, guardStubs, all, body)
}

func TestDeployRefusesDroppingALiveProvider(t *testing.T) {
	installed := "# the live settings\nproviders = [\"boat\", \"self\"]   # a comment\n" +
		"\n[previews]\nproviders = [\"boat\", \"self\"]\n"
	next := "providers = [\"boat\"]\n\n[previews]\nproviders = [\"boat\"]\n"

	out, log, err := guardRun(t, installed, next, map[string]string{"STUB_LIVE": "1"})
	if err == nil || !strings.Contains(out, "self, which still has live placements: 1.") ||
		strings.Contains(out, "preflight reached") {
		t.Fatalf("one live self placement: err %v, want a refusal naming self:\n%s", err, out)
	}
	for _, want := range []string{"runuser -u postgres -- psql ", " -d bugnet ", " p=self\n",
		"sql select count(*) from placements", "state <> 'terminated'", ":'p'"} {
		if !strings.Contains(log, want) {
			t.Errorf("the count lacks %q:\n%s", want, log)
		}
	}
	for _, never := range []string{"bugnet-dev ", "curl ", "p=boat"} {
		if strings.Contains(log, never) {
			t.Errorf("the guard ran %q:\n%s", never, log)
		}
	}

	out, _, err = guardRun(t, installed, next, map[string]string{"STUB_LIVE": "0"})
	if err != nil || !strings.Contains(out, "preflight reached") {
		t.Fatalf("no live self placement: err %v, want the deploy to go on:\n%s", err, out)
	}

	// a count that fails refuses, since nothing proves the provider is drained
	out, _, err = guardRun(t, installed, next, map[string]string{"STUB_PSQL_EXIT": "2"})
	if err == nil || !strings.Contains(out, "self") || strings.Contains(out, "preflight reached") {
		t.Fatalf("a failed count: err %v, want a refusal naming self:\n%s", err, out)
	}

	// each dropped provider is counted, a kept one never
	out, log, err = guardRun(t, "providers = [\"boat\", \"self\", \"boxd\"]\n", next,
		map[string]string{"STUB_LIVE": "0"})
	if err != nil || !strings.Contains(log, " p=self\n") || !strings.Contains(log, " p=boxd\n") ||
		strings.Contains(log, " p=boat\n") {
		t.Fatalf("two dropped: err %v:\n%s\n%s", err, out, log)
	}

	// literal strings name the same providers
	out, log, err = guardRun(t, "providers = ['boat', 'self']\n", next, map[string]string{
		"STUB_LIVE": "2"})
	if err == nil || !strings.Contains(log, " p=self\n") ||
		!strings.Contains(out, "live placements: 2.") {
		t.Fatalf("literal strings: err %v, want self counted and refused:\n%s\n%s", err, out, log)
	}

	// a providers list the guard cannot read refuses
	out, _, err = guardRun(t, "providers = [\n  \"boat\",\n]\n", next, nil)
	if err == nil || !strings.Contains(out, "providers") ||
		strings.Contains(out, "preflight reached") {
		t.Fatalf("an unreadable list: err %v, want a refusal:\n%s", err, out)
	}
}

func TestDeployGuardSkipsQueryWhenNothingDrops(t *testing.T) {
	for name, tc := range map[string]struct{ installed, next string }{
		"same providers": {"providers = [\"boat\", \"self\"]\n",
			"providers = [\"self\", \"boat\"]   # reordered\n"},
		"one added": {"providers = [\"boat\"]\n", "providers = [\"boat\", \"self\"]\n"},
		"spaces": {"providers = [ \"boat\",\t\"self\" ]  \n",
			"providers = ['boat', 'self']\t\n"},
		"first deploy": {"", "providers = [\"self\"]\n"},
	} {
		// a psql that fails and a router-api that is down change nothing here
		out, log, err := guardRun(t, tc.installed, tc.next,
			map[string]string{"STUB_PSQL_EXIT": "2"})
		if err != nil || !strings.Contains(out, "preflight reached") {
			t.Errorf("%s: err %v, want the deploy to go on:\n%s", name, err, out)
		}
		if log != "" {
			t.Errorf("%s: the guard ran\n%s", name, log)
		}
	}
}

// fullDeploy stubs each step past the guard but install_configs, ROLL_FAILS=1 fails roll
const fullDeploy = `
etc=$T/etc keys=$T/etc/keys here=$T/bundle opt=$T/opt deployed=$T/etc/deployed
drain_wait=0 uptime_file=$T/uptime
echo '1000.00 3000.00' >"$T/uptime"
# tick moves the clock deploy.sh reads on by $1 seconds, in check.sh too
tick() {
	local up idle
	read -r up idle <"$T/uptime"
	awk -v u="$up" -v s="$1" -v i="$idle" 'BEGIN { printf "%.2f %s\n", u + s, i }' >"$T/uptime"
}
export -f tick
mkdir -p "$etc" "$here/config" "$T/bin" "$opt"
printf '#!/usr/bin/env bash\nexit 0\n' >"$opt/check.sh"
chmod +x "$opt/check.sh"
check_bin_dir() { :; }
check_bundle() { :; }
for f in preflight install_packages install_backup backup_database install_users \
	install_postgres install_valkey install_binaries install_units install_haproxy \
	install_firewall install_loopback_rule install_certs migrate flip_current restart_worker \
	warm_names; do
	eval "$f() { :; }"
done
install_configs() { cp "$here/config/router.toml" "$etc/router.toml"; }
roll() { [[ ${ROLL_FAILS:-0} == 0 ]] || die "router-api@$version never became ready"; }
deploy() {
	local rc
	printf '== %s\n' "$1" >>"$STUB_LOG"
	set +e
	(set -e; cmd_deploy "$1" "$T/bin")
	rc=$?
	set -e
	printf '== %s ended %s: %s\n' "$1" "$rc" "$(tr '\n' ' ' <"$deployed")"
}
`

func TestDeployGuardRemembersTheLastGoodProviders(t *testing.T) {
	// A deploy dropping self fails after install_configs while the old router still places there
	body := fullDeploy + `
printf 'providers = ["boat", "self"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat self\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
export STUB_LIVE=0 ROLL_FAILS=1
deploy v2
export STUB_LIVE=1 ROLL_FAILS=0
deploy v2
export STUB_LIVE=0
deploy v2
export STUB_PSQL_EXIT=2
deploy v3
`
	out, log, err := deployScript(t, guardStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	var ends []string
	for l := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(l, "== ") {
			ends = append(ends, l)
		}
	}
	want := []string{
		// self is dropped with none live, then the roll fails, so the file keeps self
		"== v2 ended 1: current=v1 previous=v0 providers=boat self ",
		// the installed file lacks self now, the deployed file still names it
		"== v2 ended 1: current=v1 previous=v0 providers=boat self ",
		"== v2 ended 0: current=v2 previous=v1 providers=boat ",
		// nothing is dropped from boat, so a failing psql changes nothing
		"== v3 ended 0: current=v3 previous=v2 providers=boat ",
	}
	if !slices.Equal(ends, want) {
		t.Fatalf("the four deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(ends, "\n"),
			strings.Join(want, "\n"), out)
	}
	if !fromLine("self", "still has live placements: 1.").MatchString(out) {
		t.Errorf("the retry did not name self's live placement and the line it is on:\n%s", out)
	}
	runs := strings.Split(log, "== ")
	if len(runs) != 5 {
		t.Fatalf("the log holds %d runs, want 4:\n%s", len(runs)-1, log)
	}
	for i, counted := range []bool{true, true, true, false} {
		if got := strings.Contains(runs[i+1], " p=self\n"); got != counted {
			t.Errorf("run %d counted self %v, want %v:\n%s", i+1, got, counted, runs[i+1])
		}
		if strings.Contains(runs[i+1], " p=boat\n") {
			t.Errorf("run %d counted boat, which no run drops:\n%s", i+1, runs[i+1])
		}
	}

	// A deployed file with no providers line, as an older deploy.sh writes it, reads as none
	boat := "providers = [\"boat\"]\n"
	out, log, err = guardRun(t, boat, boat, map[string]string{
		"DEPLOYED": "current=v1\nprevious=v0\n", "STUB_PSQL_EXIT": "2"})
	if err != nil || !strings.Contains(out, "preflight reached") || log != "" {
		t.Errorf("no providers line: err %v, want the deploy to go on uncounted:\n%s\n%s", err,
			out, log)
	}
	// A line the guard cannot trust refuses before any change
	out, _, err = guardRun(t, boat, boat, map[string]string{
		"DEPLOYED": "current=v1\nproviders=boat *\n"})
	if err == nil || !strings.Contains(out, "cannot read providers in") ||
		strings.Contains(out, "preflight reached") {
		t.Errorf("an untrusted line: err %v, want a refusal:\n%s", err, out)
	}
}

// liveStubs read T/live_<p>, STUB_LIVE_<p> and STUB_PLACING, PG_DOWN and PLACING_DOWN fail them
var liveStubs = func() map[string]string {
	stubs := maps.Clone(guardStubs)
	stubs["psql"] = logCall + `sed 's/^/sql /' >>"$STUB_LOG"
if [[ ${PG_DOWN:-0} != 0 ]]; then
	echo "psql: could not connect to server" >&2
	exit 2
fi
p=""
for a in "$@"; do case $a in p=*) p=${a#p=} ;; esac; done
if [[ -z $p ]]; then
	if [[ ${PLACING_DOWN:-0} != 0 ]]; then
		echo "psql: could not connect to server" >&2
		exit 2
	fi
	echo "${STUB_PLACING:-0}"
	exit 0
fi
if [[ -f $T/live_$p ]]; then
	cat "$T/live_$p"
	exit 0
fi
v="STUB_LIVE_$p"
echo "${!v:-0}"
`
	return stubs
}()

// fromLine matches the guard's words on p, which the providers line names and router.toml lacks
func fromLine(p, rest string) *regexp.Regexp {
	return regexp.MustCompile(`deploy\.sh: provider ` + p + `, on the providers= line of ` +
		`/\S+/etc/deployed but not in /\S+/etc/router\.toml, ` + regexp.QuoteMeta(rest))
}

// deployEnds are the lines of out that deploy prints as each run ends
func deployEnds(out string) []string {
	var ends []string
	for l := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(l, "== ") {
			ends = append(ends, l)
		}
	}
	return ends
}

// TestDeployGuardKeepsWhatAFailedDeployMayServe checks the line holds what failed deploys may serve
func TestDeployGuardKeepsWhatAFailedDeployMayServe(t *testing.T) {
	body := fullDeploy + `
restart_worker() { [[ ${WORKER_FAILS:-0} == 0 ]] || die "router-worker never became ready"; }
migrate() { [[ ${MIGRATE_FAILS:-0} == 0 ]] || die "router-api migrate failed"; }
printf '#!/usr/bin/env bash\nexit "${CHECK_FAILS:-0}"\n' >"$opt/check.sh"
printf 'providers = ["boat", "self"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat self\n' >"$deployed"
printf 'providers = ["boat", "boxd"]\n' >"$here/config/router.toml"
export WORKER_FAILS=1
deploy v2
export WORKER_FAILS=0
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
export MIGRATE_FAILS=1
deploy v3
export MIGRATE_FAILS=0 STUB_LIVE_boxd=1
deploy v3
export STUB_LIVE_boxd=0 CHECK_FAILS=1
deploy v3
export CHECK_FAILS=0
deploy v3
printf 'providers = ["boat", "self"]\n' >"$here/config/router.toml"
export ROLL_FAILS=1
deploy v4
export ROLL_FAILS=0 STUB_LIVE_self=1
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v3
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	ends := deployEnds(out)
	want := []string{
		// router-api v2 serves boat and boxd, then router-worker fails
		"== v2 ended 1: current=v1 previous=v0 providers=boat boxd self ",
		// v3 fails at migrate after installing boat alone, router-api v2 still serving boxd
		"== v3 ended 1: current=v1 previous=v0 providers=boat boxd self ",
		// router-api v2 placed on boxd, so the retry refuses
		"== v3 ended 1: current=v1 previous=v0 providers=boat boxd self ",
		// v3 serves, but its check fails, so the line keeps every list
		"== v3 ended 1: current=v3 previous=v1 providers=boat boxd self ",
		"== v3 ended 0: current=v3 previous=v3 providers=boat ",
		// v4 adds self and fails its roll, in which a new router-api may have served self
		"== v4 ended 1: current=v3 previous=v3 providers=boat self ",
		// going back to v3 counts self, which a router of v4 may have placed on
		"== v3 ended 1: current=v3 previous=v3 providers=boat self ",
	}
	if !slices.Equal(ends, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(ends, "\n"),
			strings.Join(want, "\n"), out)
	}
	// only the line names boxd at the retry, while the installed file still lists self at the end
	for _, refusal := range []*regexp.Regexp{
		fromLine("boxd", "still has live placements: 1."),
		regexp.MustCompile(`config/router\.toml drops provider self, which still has live ` +
			`placements: 1\.`),
	} {
		if !refusal.MatchString(out) {
			t.Errorf("no run said %q:\n%s", refusal, out)
		}
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != len(want) {
		t.Fatalf("the log holds %d runs, want %d:\n%s", len(runs), len(want), log)
	}
	for i, counted := range [][]string{
		{"self"}, {"boxd", "self"}, {"boxd"}, {"boxd", "self"}, {"boxd", "self"}, {}, {"self"},
	} {
		for _, p := range []string{"boat", "boxd", "self"} {
			want := slices.Contains(counted, p)
			if got := strings.Contains(runs[i], " p="+p+"\n"); got != want {
				t.Errorf("run %d counted %s %v, want %v:\n%s", i+1, p, got, want, runs[i])
			}
		}
	}
}

// TestDeployGuardRollsBackPastABrokenDatabase rolls back past a deploy that broke Postgres
func TestDeployGuardRollsBackPastABrokenDatabase(t *testing.T) {
	body := fullDeploy + `
install_postgres() {
	say "install_postgres reached"
	[[ ${PG_BREAKS:-0} == 0 ]] || { export PG_DOWN=1; die "postgres does not answer"; }
	export PG_DOWN=0
}
printf 'providers = ["boat"]\n' >"$etc/router.toml"
printf 'current=v3\nprevious=v2\nproviders=boat\n' >"$deployed"
printf 'providers = ["boat", "self"]\n' >"$here/config/router.toml"
export PG_BREAKS=1
deploy v4
export PG_BREAKS=0 PG_DOWN=1
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v3
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		// no router read v4's list, so the line never took self
		"== v4 ended 1: current=v3 previous=v2 providers=boat ",
		// the rollback drops nothing, so it needs no database and puts Postgres back
		"== v3 ended 0: current=v3 previous=v3 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	if n := strings.Count(out, "install_postgres reached"); n != 2 {
		t.Errorf("install_postgres ran %d times, want 2:\n%s", n, out)
	}
	if strings.Contains(log, "psql") {
		t.Errorf("a deploy that drops nothing counted:\n%s", log)
	}
}

// TestDeployGuardRefusesANameBeforeAnyChange keeps a misspelt provider off the line and the server
func TestDeployGuardRefusesANameBeforeAnyChange(t *testing.T) {
	body := fullDeploy + `
install_packages() { say "install_packages reached"; }
printf 'providers = ["boat"]\n' >"$etc/router.toml"
printf 'current=v3\nprevious=v2\nproviders=boat\n' >"$deployed"
printf 'providers = ["boat", "Boxd"]\n' >"$here/config/router.toml"
deploy v4
printf '== installed %s\n' "$(tr '\n' ' ' <"$etc/router.toml")"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v3
printf 'providers = ["boat", "boxd"]\n' >"$here/config/router.toml"
deploy v5
printf 'providers = ["boat", "Boxd"]\n' >"$etc/router.toml"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v6
deploy v6
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		"== v4 ended 1: current=v3 previous=v2 providers=boat ",
		"== installed providers = [\"boat\"] ",
		"== v3 ended 0: current=v3 previous=v3 providers=boat ",
		"== v5 ended 0: current=v5 previous=v3 providers=boat boxd ",
		// a hand-edited installed name is counted, then left off the line no router could load
		"== v6 ended 0: current=v6 previous=v5 providers=boat ",
		"== v6 ended 0: current=v6 previous=v6 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	for _, line := range []string{
		"config/router.toml lists provider Boxd, which is no provider name, so nothing was changed",
		"warning: the providers line leaves out Boxd, which is no provider name",
	} {
		if !strings.Contains(out, line) {
			t.Errorf("no run said %q:\n%s", line, out)
		}
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != 5 || strings.Count(out, "install_packages reached") != 4 {
		t.Fatalf("want 5 runs, the refused one stopped before install_packages:\n%s\n%s", out, log)
	}
	if !strings.Contains(runs[3], " p=Boxd\n") || strings.Contains(runs[4], " p=Boxd\n") {
		t.Errorf("want the hand-edited name counted once, then gone:\n%s", log)
	}

	// a pattern is no name, though the files it matches in / are spelled like names
	out, log, err = guardRun(t, "providers = [\"boat\"]\n", "providers = [\"boat\", \"*\"]\n", nil)
	if err == nil || !strings.Contains(out, "lists provider *, which is no provider name") ||
		strings.Contains(out, "preflight reached") || log != "" {
		t.Errorf("a pattern: err %v, want a refusal before any change:\n%s\n%s", err, out, log)
	}
}

// TestDeployNarrowingKeepsADroppedProviderStillLive keeps a provider the old router placed on
func TestDeployNarrowingKeepsADroppedProviderStillLive(t *testing.T) {
	body := fullDeploy + `
migrate() { [[ -z ${DURING:-} ]] || export "$DURING"; }
printf 'providers = ["boat", "boxd"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
export DURING=STUB_LIVE_boxd=1
deploy v2
export DURING="" STUB_LIVE_boxd=1
deploy v3
export STUB_LIVE_boxd=0 DURING=PG_DOWN=1
deploy v3
export DURING=""
deploy v3
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		// boxd had none live at the guard, then the old router-api placed there
		"== v2 ended 0: current=v2 previous=v1 providers=boat boxd ",
		"== v3 ended 1: current=v2 previous=v1 providers=boat boxd ",
		// the count after check.sh fails, so the line keeps boxd
		"== v3 ended 0: current=v3 previous=v2 providers=boat boxd ",
		"== v3 ended 0: current=v3 previous=v3 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	for _, line := range []string{
		"warning: provider boxd, which v2 dropped, still has live placements: 1.",
		"warning: the live placements of provider boxd, which v3 dropped, cannot be counted",
		"deployed v2",
	} {
		if !strings.Contains(out, line) {
			t.Errorf("no run said %q:\n%s", line, out)
		}
	}
	if !fromLine("boxd", "still has live placements: 1.").MatchString(out) {
		t.Errorf("the refusal did not name boxd and the line it is on:\n%s", out)
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != len(want) {
		t.Fatalf("the log holds %d runs, want %d:\n%s", len(runs), len(want), log)
	}
	// the guard and the count after check.sh each ask for boxd, the refusal only the guard
	for i, n := range []int{2, 1, 2, 2} {
		got := 0
		for l := range strings.SplitSeq(runs[i], "\n") {
			if strings.HasPrefix(l, "psql ") && strings.HasSuffix(l, " p=boxd") {
				got++
			}
		}
		if got != n {
			t.Errorf("run %d counted boxd %d times, want %d:\n%s", i+1, got, n, runs[i])
		}
	}
}

// TestDeployRecountWaitsOutTheOldRouter keeps a provider the draining router-api places on late
func TestDeployRecountWaitsOutTheOldRouter(t *testing.T) {
	body := fullDeploy + `
drain_wait=3
roll() { ( sleep 1; echo 1 >"$T/live_boxd" ) & }
printf 'providers = ["boat", "boxd"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v2
roll() { :; }
deploy v3
rm -f "$T/live_boxd"
drain_wait=0
deploy v3
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		// a start the old router-api took before the roll lands on boxd a second after it
		"== v2 ended 0: current=v2 previous=v1 providers=boat boxd ",
		// the next deploy still counts boxd and refuses while it is live
		"== v3 ended 1: current=v2 previous=v1 providers=boat boxd ",
		"== v3 ended 0: current=v3 previous=v2 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	if !strings.Contains(out,
		"warning: provider boxd, which v2 dropped, still has live placements: 1.") ||
		!fromLine("boxd", "still has live placements: 1.").MatchString(out) {
		t.Errorf("want v2 to keep boxd and v3 to refuse it:\n%s", out)
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != len(want) {
		t.Fatalf("the log holds %d runs, want %d:\n%s", len(runs), len(want), log)
	}
	for i, run := range runs {
		if !strings.Contains(run, " p=boxd\n") {
			t.Errorf("run %d never counted boxd:\n%s", i+1, run)
		}
	}
}

// placingSQL is the count of placements still placing on any provider
const placingSQL = "sql select count(*) from placements where state = 'placing'\n"

// TestDeployRecountKeepsEveryDropWhilePlacing keeps each dropped provider while a start may land
func TestDeployRecountKeepsEveryDropWhilePlacing(t *testing.T) {
	body := fullDeploy + `
printf 'providers = ["boat", "boxd", "self"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd self\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
export PLACING_DOWN=1
deploy v2
export PLACING_DOWN=0 STUB_PLACING=2
deploy v3
export STUB_PLACING=1
deploy v4
export STUB_PLACING=0
deploy v5
`
	out, log, err := deployScript(t, liveStubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		// the placing count fails, so every dropped provider stays
		"== v2 ended 0: current=v2 previous=v1 providers=boat boxd self ",
		// two starts are still placing and either may land on a dropped provider
		"== v3 ended 0: current=v3 previous=v2 providers=boat boxd self ",
		"== v4 ended 0: current=v4 previous=v3 providers=boat boxd self ",
		"== v5 ended 0: current=v5 previous=v4 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	for _, p := range []string{"boxd", "self"} {
		for _, line := range []string{
			"warning: the placements still placing cannot be counted and one may yet land on " +
				"provider " + p + ", which v2 dropped, so the providers line keeps " + p + "\n",
			"warning: 2 placements are still placing and one may yet land on provider " + p +
				", which v3 dropped, so the providers line keeps " + p + "\n",
			"warning: 1 placement is still placing and may yet land on provider " + p +
				", which v4 dropped, so the providers line keeps " + p + "\n",
		} {
			if !strings.Contains(out, line) {
				t.Errorf("no run said %q:\n%s", line, out)
			}
		}
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != len(want) {
		t.Fatalf("the log holds %d runs, want %d:\n%s", len(runs), len(want), log)
	}
	for i, run := range runs {
		if n := strings.Count(run, placingSQL); n != 1 {
			t.Errorf("run %d counted the placing placements %d times, want 1:\n%s", i+1, n, run)
		}
	}
}

// TestDeployRecountWaitsFortySecondsFromTheRoll pins the wait, which only a dropping deploy takes
func TestDeployRecountWaitsFortySecondsFromTheRoll(t *testing.T) {
	stubs := maps.Clone(liveStubs)
	stubs["sleep"] = logCall
	// The wait never reads the wall clock, which a time step moves
	stubs["date"] = logCall + "exit 1\n"
	body := `printf 'drain_wait %s uptime_file %s\n' "$drain_wait" "$uptime_file"
default=$drain_wait
` + fullDeploy + `
drain_wait=$default
printf '#!/usr/bin/env bash\necho check.sh >>"$STUB_LOG"\ntick "${CHECK_TICK:-0}"\n' \
	>"$opt/check.sh"
# 2 s before the roll leave the wait as it is, 3 s after it shorten the wait by as much
install_packages() { tick 2; }
restart_worker() { tick 3; }
printf 'providers = ["boat", "boxd", "self"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd self\n' >"$deployed"
printf 'providers = ["boat", "boxd", "self"]\n' >"$here/config/router.toml"
deploy v2
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v3
printf 'providers = ["boat", "boxd"]\n' >"$etc/router.toml"
printf 'current=v3\nprevious=v2\nproviders=boat boxd\n' >"$deployed"
export CHECK_TICK=41
deploy v4
`
	out, log, err := deployScript(t, stubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "drain_wait 40 uptime_file /proc/uptime\n") {
		t.Errorf("want 40 s on /proc/uptime, the stats feed's 10 s and the 30 s placingBudget:\n%s",
			out)
	}
	want := []string{
		"== v2 ended 0: current=v2 previous=v1 providers=boat boxd self ",
		"== v3 ended 0: current=v3 previous=v2 providers=boat ",
		"== v4 ended 0: current=v4 previous=v3 providers=boat ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploys ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	if strings.Contains(log, "date ") {
		t.Errorf("a deploy read the wall clock:\n%s", log)
	}
	said := "deploy.sh: waiting until at least 40 s after the roll, since a start the old " +
		"router-api took may still land on boxd and self, which v3 drops, then counting their " +
		"placements\n"
	if !strings.Contains(out, said) || strings.Count(out, "waiting") != 1 {
		t.Errorf("want one line on the wait, %q from v3 alone:\n%s", said, out)
	}
	// v4's check.sh outlasted the wait, so it says it counts at once
	now := "deploy.sh: counting the placements on boxd, which v4 drops, at once, since check.sh " +
		"ran past 40 s after the roll\n"
	if !strings.Contains(out, now) || strings.Count(out, "at once, since check.sh") != 1 {
		t.Errorf("want %q from v4 alone:\n%s", now, out)
	}
	runs := strings.Split(log, "== ")[1:]
	if len(runs) != 3 {
		t.Fatalf("the log holds %d runs, want 3:\n%s", len(runs), log)
	}
	if strings.Contains(runs[0], "sleep ") || strings.Contains(runs[0], "psql") {
		t.Errorf("a deploy that drops nothing waited or counted:\n%s", runs[0])
	}
	// v3 waits after check.sh for the rest of 40 s from its roll, then counts placing and boxd
	lines := strings.Split(runs[1], "\n")
	check := slices.Index(lines, "check.sh")
	wait := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, "sleep ") })
	if check < 0 || wait < check || strings.Count(runs[1], "sleep ") != 1 {
		t.Fatalf("want one sleep after check.sh:\n%s", runs[1])
	}
	if lines[wait] != "sleep 37.000" {
		t.Errorf("slept %q, want 37.000, the rest of 40 s from the roll 3 s before:\n%s",
			lines[wait], runs[1])
	}
	after := strings.Join(lines[wait:], "\n") + "\n"
	if !strings.Contains(after, placingSQL) || !strings.Contains(after, " p=boxd\n") {
		t.Errorf("want both counts after the wait:\n%s", runs[1])
	}
	// v4's check.sh outlasts the wait, so it counts at once
	lines = strings.Split(runs[2], "\n")
	check = slices.Index(lines, "check.sh")
	after = strings.Join(lines[max(check, 0):], "\n") + "\n"
	if check < 0 || strings.Contains(runs[2], "sleep ") || !strings.Contains(after, placingSQL) ||
		!strings.Contains(after, " p=boxd\n") {
		t.Errorf("a check.sh slower than the wait: want no sleep and both counts after it:\n%s",
			runs[2])
	}
}

// TestDeployRecountCountsPlacingFirst keeps a start that leaves placing between the two counts
func TestDeployRecountCountsPlacingFirst(t *testing.T) {
	stubs := maps.Clone(liveStubs)
	// After the roll the first count sees a start placing, every later one sees it live on boxd
	stubs["psql"] = logCall + `sed 's/^/sql /' >>"$STUB_LOG"
p=""
for a in "$@"; do case $a in p=*) p=${a#p=} ;; esac; done
if [[ ! -f $T/rolled ]]; then
	echo 0
elif [[ ! -f $T/seen ]]; then
	touch "$T/seen"
	if [[ -z $p ]]; then echo 1; else echo 0; fi
elif [[ $p == boxd ]]; then
	echo 1
else
	echo 0
fi
`
	body := fullDeploy + `
roll() { touch "$T/rolled"; }
printf 'providers = ["boat", "boxd"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v2
`
	out, log, err := deployScript(t, stubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{"== v2 ended 0: current=v2 previous=v1 providers=boat boxd "}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploy ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	// the guard counts boxd before any change, then placing comes before boxd's count
	placing := regexp.QuoteMeta(strings.TrimSuffix(placingSQL, "\n"))
	counts := regexp.MustCompile(`(?m)^(`+placing+`|psql .* p=boxd)$`).FindAllString(log, -1)
	if len(counts) != 3 || !strings.HasSuffix(counts[0], " p=boxd") ||
		!strings.HasPrefix(counts[1], "sql ") || !strings.HasSuffix(counts[2], " p=boxd") {
		t.Errorf("want boxd, placing, boxd, got %q:\n%s", counts, log)
	}
}

// TestDeployWaitReadsUptime waits on seconds since boot, and all of drain_wait when a read fails
func TestDeployWaitReadsUptime(t *testing.T) {
	body := `
printf 'proc %s\n' "$(uptime_now || echo failed)"
drain_wait=40 uptime_file=$T/uptime
echo '1000.50 2000.00' >"$uptime_file"
printf 'file %s\n' "$(uptime_now)"
for since in 990.5 961 900 ""; do
	printf 'left %s\n' "$(drain_left "$since")"
done
echo 'not a number' >"$uptime_file"
printf 'garbage %s\n' "$(uptime_now || echo failed)"
printf 'left %s\n' "$(drain_left 1000)"
rm "$uptime_file"
printf 'left %s\n' "$(drain_left 1000)"
`
	out, log, err := deployScript(t, map[string]string{"sleep": logCall}, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	proc := `proc failed\n`
	if _, err := os.Stat("/proc/uptime"); err == nil {
		proc = `proc [0-9]+\.[0-9]+\n`
	}
	// the rest of the wait, a bit of it, none, then all of it without a reading at either end
	want := `^` + proc + `file 1000\.50\nleft 30\.000\nleft 0\.500\nleft \nleft 40\n` +
		`garbage failed\nleft 40\nleft 40\n$`
	if !regexp.MustCompile(want).MatchString(out) {
		t.Errorf("uptime_now and drain_left printed\n%s", out)
	}
	if log != "" {
		t.Errorf("drain_left slept:\n%s", log)
	}
}

// TestDeployWaitsAllOfDrainWaitWithoutAReadingAtTheRoll fails closed on a clock lost at the roll
func TestDeployWaitsAllOfDrainWaitWithoutAReadingAtTheRoll(t *testing.T) {
	stubs := maps.Clone(liveStubs)
	stubs["sleep"] = logCall
	body := fullDeploy + `
drain_wait=40
# the clock cannot be read right after the roll, then reads again 3 s on
roll() { mv "$T/uptime" "$T/uptime.away"; }
restart_worker() { mv "$T/uptime.away" "$T/uptime"; tick 3; }
printf 'providers = ["boat", "boxd"]\n' >"$etc/router.toml"
printf 'current=v1\nprevious=v0\nproviders=boat boxd\n' >"$deployed"
printf 'providers = ["boat"]\n' >"$here/config/router.toml"
deploy v2
`
	out, log, err := deployScript(t, stubs, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{"== v2 ended 0: current=v2 previous=v1 providers=boat "}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the deploy ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	if strings.Count(log, "sleep ") != 1 || !strings.Contains(log, "\nsleep 40\n") ||
		!strings.Contains(out, "deploy.sh: waiting until at least 40 s after the roll") {
		t.Errorf("want the whole 40 s waited and said, since the roll had no reading:\n%s\n%s",
			out, log)
	}
}

// TestDeployNamesProvidersAsAPhrase joins the dropped providers with commas and a last and
func TestDeployNamesProvidersAsAPhrase(t *testing.T) {
	out, _, err := deployScript(t, nil, nil, "and_list boxd\nand_list boxd self\n"+
		"and_list boat boxd e2b\n")
	if want := "boxd\nboxd and self\nboat, boxd and e2b\n"; err != nil || out != want {
		t.Errorf("and_list printed %q, %v, want %q", out, err, want)
	}
}

// TestX402IndexRouterGuardsTheRoll refuses a roll that strands a provider the line still names
func TestX402IndexRouterGuardsTheRoll(t *testing.T) {
	stubs := maps.Clone(liveStubs)
	maps.Copy(stubs, installStubs)
	stubs["bugnet-dev"] = logCall + `echo 'allowed_shared_hosts = ["x.example"]'` + "\n"
	// runuser logs the directory psql starts in, which a service user may not enter
	stubs["runuser"] = logCall + `echo "cwd $PWD" >>"$STUB_LOG"
while [[ $# -gt 0 && $1 != -- ]]; do shift; done
shift
exec "$@"
`
	body := `
etc=$T/etc keys=$T/etc/keys opt=$T/opt deployed=$T/etc/deployed
need_root() { :; }
roll() { echo "roll $*" >>"$STUB_LOG"; }
restart_worker() { echo restart_worker >>"$STUB_LOG"; }
mkdir -p "$etc" "$opt/router/current" "$T/home"
cp "$(command -v bugnet-dev)" "$opt/router/current/bugnet-dev"
printf '#!/usr/bin/env bash\necho check.sh >>"$STUB_LOG"\n' >"$opt/check.sh"
chmod +x "$opt/check.sh"
echo '{}' >"$T/home/index.json"
fresh() {
	printf 'providers = ["boat"]\n\n[x402]\nallowed_shared_hosts = []\n' >"$etc/router.toml"
}
fresh
# a deploy that dropped boxd failed in its roll, so the old router-api still serves boxd
printf 'current=v3\nprevious=v2\nproviders=boat boxd\n' >"$deployed"
# each run starts in the admin's home and names the index from there, as RUNBOOK 7.1 does
run() {
	local rc
	echo "== run" >>"$STUB_LOG"
	set +e
	(set -e; cd "$T/home"; main x402-index --router index.json)
	rc=$?
	set -e
	printf '== ended %s: %s| %s| %s\n' "$rc" "$(tr '\n' ' ' <"$etc/router.toml")" \
		"$(tr '\n' ' ' <"$deployed")" "$(ls "$etc" | tr '\n' ' ')"
}
export STUB_LIVE_boxd=1
run
export STUB_LIVE_boxd=0
run
printf 'current=v3\nprevious=v2\nproviders=boat\n' >"$deployed"
export PG_DOWN=1
run
# with Postgres down while the line still names boxd, nothing changes
fresh
rm -f "$etc/router-x402-index.json"
printf 'current=v3\nprevious=v2\nproviders=boat boxd\n' >"$deployed"
run
`
	vars := map[string]string{"REAL_INSTALL": realInstall(t)}
	out, log, err := deployScript(t, stubs, vars, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	refused := `== ended 1: providers = ["boat"]  [x402] allowed_shared_hosts = [] | ` +
		`current=v3 previous=v2 providers=boat boxd | deployed router.toml `
	want := []string{
		// boxd is live and the roll would stop the only router that reaches it
		refused,
		// none live, so the index goes in and the line still names boxd for the next deploy
		`== ended 0: providers = ["boat"]  [x402] allowed_shared_hosts = ["x.example"] | ` +
			`current=v3 previous=v2 providers=boat boxd | deployed router-x402-index.json ` +
			`router.toml `,
		`== ended 0: providers = ["boat"]  [x402] allowed_shared_hosts = ["x.example"] | ` +
			`current=v3 previous=v2 providers=boat | deployed router-x402-index.json router.toml `,
		// boxd's placements cannot be counted
		refused,
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the runs ended\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	// each message names the providers line, the source of boxd, and the file that lacks it
	for _, rest := range []string{
		"still has live placements: 1. Nothing was changed. Drain boxd first",
		"has no live placement\n",
		"has live placements that cannot be counted, so nothing was changed\n",
	} {
		if !fromLine("boxd", rest).MatchString(out) {
			t.Errorf("no run named the line and said %q:\n%s", rest, out)
		}
	}
	if strings.Contains(out, "drops provider") {
		t.Errorf("a run said the installed router.toml drops a provider it never listed:\n%s", out)
	}
	runs := strings.Split(log, "== run\n")[1:]
	if len(runs) != 4 {
		t.Fatalf("the log holds %d runs, want 4:\n%s", len(runs), log)
	}
	for _, i := range []int{0, 1, 3} {
		if !strings.Contains(runs[i], " p=boxd\n") || !strings.Contains(runs[i], "cwd /\n") {
			t.Errorf("run %d did not count boxd from /:\n%s", i+1, runs[i])
		}
	}
	for _, i := range []int{0, 3} {
		for _, never := range []string{"install ", "roll ", "restart_worker", "check.sh"} {
			if strings.Contains(runs[i], never) {
				t.Errorf("the refused run %d ran %q:\n%s", i+1, never, runs[i])
			}
		}
	}
	for _, step := range []string{"router-x402-index.json\n", "roll router-api\n", "check.sh\n"} {
		if !strings.Contains(runs[1], step) {
			t.Errorf("the guarded run lacks %q:\n%s", step, runs[1])
		}
	}
	if strings.Contains(runs[2], "psql") || !strings.Contains(runs[2], "roll router-api\n") {
		t.Errorf("a roll that drops nothing counted or did not roll:\n%s", runs[2])
	}
}

// TestDeployDocsNameTheProvidersLine keeps the line in the deployed file and calls no count final
func TestDeployDocsNameTheProvidersLine(t *testing.T) {
	for _, f := range []string{"deploy.sh", "README.md", "RUNBOOK.md"} {
		src := read(t, f)
		if !strings.Contains(src, "providers=") {
			t.Errorf("%s never names the providers= line", f)
		}
		// the old router-api takes starts until its stats feed shuts, and only a drop waits
		for _, never := range []string{"deployed/providers", "placed until", "takes no new start",
			"passes waits until"} {
			if strings.Contains(src, never) {
				t.Errorf("%s says %q", f, never)
			}
		}
	}
	for f, want := range map[string]string{
		"deploy.sh": "statsWriteTimeout", "README.md": "stats feed",
		"RUNBOOK.md": "deploy.sh: provider <p>, on the providers= line of /etc/bugnet/deployed " +
			"but not in /etc/bugnet/router.toml, has no live placement\n",
	} {
		if !strings.Contains(read(t, f), want) {
			t.Errorf("%s never says %q", f, want)
		}
	}
}

// TestDeployGuardReadsEveryListSpelling reads a list without spaces and refuses a missing one
func TestDeployGuardReadsEveryListSpelling(t *testing.T) {
	out, log, err := guardRun(t, "providers = [\"boat\",\"boxd\",\"self\"]\n",
		"providers = [\"boat\",\"self\"]\n", map[string]string{"STUB_LIVE": "3"})
	if err == nil || !strings.Contains(out, "provider boxd, which still has live placements: 3.") ||
		strings.Contains(log, " p=boat") || strings.Contains(log, " p=self") {
		t.Errorf("commas alone: err %v, want boxd counted and refused:\n%s\n%s", err, out, log)
	}
	// with no providers list the router serves its default list, which the guard cannot see
	for name, tc := range map[string]struct{ installed, next, want string }{
		"installed": {"[previews]\nproviders = [\"boat\"]\n", "providers = [\"boat\"]\n",
			"router.toml has no providers list on one line, so nothing was changed"},
		"bundle": {"providers = [\"boat\"]\n", "[previews]\nproviders = [\"boat\"]\n",
			"config/router.toml has no providers list on one line, so nothing was changed"},
	} {
		out, log, err := guardRun(t, tc.installed, tc.next, nil)
		if err == nil || !strings.Contains(out, tc.want) || log != "" ||
			strings.Contains(out, "preflight reached") {
			t.Errorf("%s list missing: err %v, want %q:\n%s\n%s", name, err, tc.want, out, log)
		}
	}
}

// TestWriteDeployedLeavesTheOldFileWhole stops a write before its move and checks nothing changed
func TestWriteDeployedLeavesTheOldFileWhole(t *testing.T) {
	body := `
deployed=$T/etc/deployed
mkdir -p "$T/etc"
printf 'current=v1\nprevious=v0\nproviders=boat\n' >"$deployed"
mv() { echo "mv refused" >&2; return 1; }
(write_deployed v2 v1 "boat self") && echo "the write went on"
printf '== %s\n' "$(tr '\n' ' ' <"$deployed")"
ls "$T/etc"
unset -f mv
write_deployed v2 v1 "boat Self self"
printf '== %s\n' "$(tr '\n' ' ' <"$deployed")"
stat -c '%a' "$deployed" 2>/dev/null || stat -f '%Lp' "$deployed"
ls "$T/etc"
`
	out, _, err := deployScript(t, nil, nil, body)
	if err != nil {
		t.Fatalf("the script failed: %v\n%s", err, out)
	}
	want := []string{
		"== current=v1 previous=v0 providers=boat ",
		"== current=v2 previous=v1 providers=boat self ",
	}
	if got := deployEnds(out); !slices.Equal(got, want) {
		t.Fatalf("the file read\n%s\nwant\n%s\nout:\n%s", strings.Join(got, "\n"),
			strings.Join(want, "\n"), out)
	}
	if strings.Contains(out, "the write went on") || strings.Contains(out, "deployed.") ||
		!strings.Contains(out, "\n644\n") ||
		!strings.Contains(out, "leaves out Self, which is no provider name") {
		t.Errorf("want a refused write, no temp file left, mode 644 and Self left out:\n%s", out)
	}
}

// installStubs log install, chown and systemctl and run install without its owner flags, so a
// test needs no root
var installStubs = map[string]string{
	"install": logCall + `args=()
while (($#)); do
	case $1 in
	-o | -g) shift 2 ;;
	*) args+=("$1"); shift ;;
	esac
done
exec "$REAL_INSTALL" "${args[@]}"
`,
	"chown":     logCall,
	"systemctl": logCall,
}

func realInstall(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("install")
	if err != nil {
		t.Skip("install is not installed")
	}
	return path
}

func TestMtlsHostInstall(t *testing.T) {
	body := `
etc=$T/etc keys=$T/etc/keys
need_root() { :; }
src=$T/vps
mkdir -p "$src"
for f in $FILES; do printf 'not a real %s\n' "$f" >"$src/$f"; done
main mtls-host "$src"
`
	all := "host-ca.pem self-client.pem self-client-key.pem"
	vars := map[string]string{"REAL_INSTALL": realInstall(t), "FILES": all}
	out, log, err := deployScript(t, installStubs, vars, body+`
for f in self-ca.pem self-client.pem keys/self-client-key.pem; do
	printf 'file %s %s %s\n' "$f" "$(stat -c %a "$etc/$f" 2>/dev/null ||
		stat -f %Lp "$etc/$f")" "$(cat "$etc/$f")"
done
echo left:
ls "$src"
`)
	if err != nil {
		t.Fatalf("mtls-host: %v\n%s", err, out)
	}
	for _, want := range []string{
		"file self-ca.pem 644 not a real host-ca.pem\n",
		"file self-client.pem 644 not a real self-client.pem\n",
		"file keys/self-client-key.pem 600 not a real self-client-key.pem\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("mtls-host output lacks %q:\n%s", want, out)
		}
	}
	if !strings.HasSuffix(out, "\nleft:\nhost-ca.pem\nself-client.pem\n") {
		t.Errorf("the copy of the key was kept, or a certificate removed:\n%s", out)
	}
	for _, re := range []string{
		`(?m)^install -o root -g root -m 0644 \S+/vps/host-ca.pem \S+/etc/self-ca.pem$`,
		`(?m)^install -o root -g root -m 0644 \S+/vps/self-client.pem \S+/etc/self-client.pem$`,
		`(?m)^install -o root -g root -m 0600 \S+/vps/self-client-key.pem ` +
			`\S+/etc/keys/self-client-key.pem$`,
		`(?m)^install -d -o root -g root -m 0700 \S+/etc/keys$`,
	} {
		if !regexp.MustCompile(re).MatchString(log) {
			t.Errorf("no install line matches %s:\n%s", re, log)
		}
	}

	// a missing file is named and nothing is installed
	vars["FILES"] = "host-ca.pem self-client-key.pem"
	out, log, err = deployScript(t, installStubs, vars, body)
	if err == nil || !strings.Contains(out, "/vps/self-client.pem is missing") || log != "" {
		t.Fatalf("a missing certificate: err %v, want it named and nothing done:\n%s\n%s", err,
			out, log)
	}
	out, _, err = deployScript(t, installStubs, vars, `need_root() { :; }
main mtls-host "$T/nowhere"`)
	if err == nil || !strings.Contains(out, "mtls-host") {
		t.Fatalf("no directory: err %v, want the usage:\n%s", err, out)
	}
}

// preflightBody makes every input preflight asks of any deploy, then the case's own, then runs it
const preflightBody = `
etc=$T/etc keys=$T/etc/keys here=$T/bundle
admin_port=2222 gateway_port=2222
mkdir -p "$keys" "$here/config" "$here/maps"
for f in ssh_host_ed25519_key egress-ca.key egress_box_k1 egress-x402-client.key; do
	: >"$keys/$f"
done
for f in egress-ca.pem internal-ca.pem egress-x402-client.pem; do : >"$etc/$f"; done
for f in "${!env_names[@]}"; do
	for n in ${env_names[$f]}; do echo "$n=x" >>"$etc/$f.env"; done
done
echo BOAT_API_KEY=x >>"$etc/router.env"
echo 'dns_env = ["CF_DNS_API_TOKEN"]' >"$here/maps/certs.toml"
echo CF_DNS_API_TOKEN=x >"$etc/certs.env"
printf 'providers = [%s]\norder_token_public_key = "k"\n' "$PROVIDERS" >"$here/config/router.toml"
for f in $SELF_FILES; do : >"$etc/$f"; done
[[ -z $HEARTBEAT ]] || echo "SELF_HEARTBEAT_URL=$HEARTBEAT" >>"$etc/router.env"
preflight
say "preflight passed"
`

// selfNoHeartbeat is the line preflight prints for self without SELF_HEARTBEAT_URL
var selfNoHeartbeat = regexp.MustCompile(`(?m)^deploy\.sh: warning: provider self is listed ` +
	`but \S+/etc/router\.env has no SELF_HEARTBEAT_URL, so a failure between the router and ` +
	`self pages nobody until it is added \(README\.md "Secrets"\)$`)

func TestPreflightSelf(t *testing.T) {
	stubs := map[string]string{"ss": logCall + "echo 'LISTEN 0 4096 0.0.0.0:2222 0.0.0.0:*'\n"}
	files := "self-ca.pem self-client.pem keys/self-client-key.pem"
	self := []string{"/etc/self-ca.pem", "/etc/self-client.pem", "/etc/keys/self-client-key.pem"}
	others := []string{"E2B_API_KEY in ", "LIUM_API_KEY in ", "LIUM_SSH_SEED in "}
	asked := append(append([]string{"SELF_HEARTBEAT_URL"}, self...), others...)
	for _, tc := range []struct {
		name, providers, files, heartbeat string
		want                              []string
		warns                             bool
	}{
		{"nothing", `"boat", "self"`, "", "", self, true},
		{"no heartbeat", `"boat", "self"`, files, "", nil, true},
		{"no files", `"boat", "self"`, "", "https://hc.example.test/ping/x", self, false},
		{"one file", `"self"`, "self-ca.pem self-client.pem", "https://hc.example.test/x",
			self[2:3], false},
		{"all", `"boat", "self"`, files, "https://hc.example.test/ping/x", nil, false},
		{"no self", `"boat"`, "", "", nil, false},
		{"other keys", `"e2b", "lium", "self"`, files, "", others, true},
	} {
		out, _, err := deployScript(t, stubs, map[string]string{"PROVIDERS": tc.providers,
			"SELF_FILES": tc.files, "HEARTBEAT": tc.heartbeat}, preflightBody)
		if (err == nil) != (tc.want == nil) || (err == nil) !=
			strings.Contains(out, "preflight passed") {
			t.Errorf("%s: err %v, want a stop %v:\n%s", tc.name, err, tc.want != nil, out)
			continue
		}
		_, missing, _ := strings.Cut(out, "missing, see")
		for _, w := range asked {
			if strings.Contains(missing, w) != slices.Contains(tc.want, w) {
				t.Errorf("%s: lists %q %v, want %v:\n%s", tc.name, w,
					strings.Contains(missing, w), slices.Contains(tc.want, w), out)
			}
		}
		if selfNoHeartbeat.MatchString(out) != tc.warns {
			t.Errorf("%s: warns %v, want %v:\n%s", tc.name, !tc.warns, tc.warns, out)
		}
		if tc.want == nil && !tc.warns && strings.Contains(out, "self") {
			t.Errorf("%s: asked for self:\n%s", tc.name, out)
		}
	}
}

// TestPreflightSelfWarnsWithoutHeartbeat passes without SELF_HEARTBEAT_URL and warns once
func TestPreflightSelfWarnsWithoutHeartbeat(t *testing.T) {
	stubs := map[string]string{"ss": logCall + "echo 'LISTEN 0 4096 0.0.0.0:2222 0.0.0.0:*'\n"}
	files := "self-ca.pem self-client.pem keys/self-client-key.pem"
	for name, before := range map[string]string{
		"no line":     "",
		"empty value": "mkdir -p \"$T/etc\"\necho SELF_HEARTBEAT_URL= >\"$T/etc/router.env\"\n",
	} {
		out, _, err := deployScript(t, stubs, map[string]string{"HEARTBEAT": "",
			"PROVIDERS": `"boat", "self"`, "SELF_FILES": files}, before+preflightBody)
		if err != nil || !strings.Contains(out, "preflight passed") ||
			strings.Contains(out, "missing") {
			t.Fatalf("%s: err %v, want preflight passed:\n%s", name, err, out)
		}
		if n := len(selfNoHeartbeat.FindAllString(out, -1)); n != 1 {
			t.Fatalf("%s: %d warnings, want 1:\n%s", name, n, out)
		}
	}
}

func TestKeysSummaryListsSelfHeartbeat(t *testing.T) {
	body := `
etc=$T/etc keys=$T/etc/keys here=$T/bundle
mkdir -p "$keys" "$T/bin" "$here/config"
printf 'providers = ["boat", "self"]\n' >"$here/config/router.toml"
for f in ssh_host_ed25519_key egress-ca.key egress-ca.pem egress_box_k1; do : >"$keys/$f"; done
echo 'ssh-ed25519 AAAAC3Nz bugnet-ssh' >"$keys/ssh_host_ed25519_key.pub"
echo 'public' >"$keys/egress_box_k1.pub"
# router.env as deploy.sh keys leaves it, every caller's token in it
for f in "${!env_names[@]}"; do
	for n in ${env_names[$f]}; do echo "$n=x" >>"$etc/router.env"; done
done
printf '%s' "$EXTRA" >>"$etc/router.env"
printf '#!/usr/bin/env bash\necho event-public-key\n' >"$T/bin/bugnet-dev"
chmod 0755 "$T/bin/bugnet-dev"
check_bin_dir() { :; }
cmd_keys "$T/bin"
`
	vars := map[string]string{"REAL_INSTALL": realInstall(t), "EXTRA": ""}
	out, _, err := deployScript(t, installStubs, vars, body)
	if err != nil || !regexp.MustCompile(`(?m)^  SELF_HEARTBEAT_URL in \S+/etc/router.env$`).
		MatchString(out) {
		t.Fatalf("keys: err %v, want SELF_HEARTBEAT_URL listed to add:\n%s", err, out)
	}
	vars["EXTRA"] = "SELF_HEARTBEAT_URL=https://hc.example.test/ping/x\n"
	out, _, err = deployScript(t, installStubs, vars, body)
	if err != nil || strings.Contains(out, "SELF_HEARTBEAT_URL") {
		t.Fatalf("keys with the line: err %v, want it not listed:\n%s", err, out)
	}
}

// keysSummary runs cmd_keys with a bundle whose router.toml lists PROVIDERS and EXTRA in
// router.env
const keysSummary = `
etc=$T/etc keys=$T/etc/keys here=$T/bundle
mkdir -p "$keys" "$T/bin" "$here/config"
printf 'providers = %s\n' "$PROVIDERS" >"$here/config/router.toml"
for f in ssh_host_ed25519_key egress-ca.key egress-ca.pem egress_box_k1; do : >"$keys/$f"; done
echo 'ssh-ed25519 AAAAC3Nz bugnet-ssh' >"$keys/ssh_host_ed25519_key.pub"
echo 'public' >"$keys/egress_box_k1.pub"
for f in "${!env_names[@]}"; do
	for n in ${env_names[$f]}; do echo "$n=x" >>"$etc/router.env"; done
done
printf '%s' "$EXTRA" >>"$etc/router.env"
printf '#!/usr/bin/env bash\necho event-public-key\n' >"$T/bin/bugnet-dev"
chmod 0755 "$T/bin/bugnet-dev"
check_bin_dir() { :; }
cmd_keys "$T/bin"
`

// TestKeysSummaryListsListedProviders names only the keys of the providers the bundle lists
func TestKeysSummaryListsListedProviders(t *testing.T) {
	all := []string{"E2B_API_KEY", "BOAT_API_KEY", "BOXD_API_KEY", "KOYEB_API_TOKEN",
		"LIUM_API_KEY", "LIUM_SSH_SEED", "SELF_HEARTBEAT_URL", "BUGNET_GITHUB_TOKEN"}
	for _, tc := range []struct {
		name, providers, extra, says string
		want                         []string
	}{
		{"self and lium", `["self", "lium"]`, "", "",
			[]string{"LIUM_API_KEY", "LIUM_SSH_SEED", "SELF_HEARTBEAT_URL", "BUGNET_GITHUB_TOKEN"}},
		{"before the cut", `["boat", "e2b", "boxd", "lium"]`, "", "",
			[]string{"E2B_API_KEY", "BOAT_API_KEY", "BOXD_API_KEY", "LIUM_API_KEY",
				"LIUM_SSH_SEED", "BUGNET_GITHUB_TOKEN"}},
		{"one added", `["self", "lium"]`,
			"LIUM_API_KEY=x\nLIUM_SSH_SEED=x\nBUGNET_GITHUB_TOKEN=x\n", "",
			[]string{"SELF_HEARTBEAT_URL"}},
		{"none", `[]`, "", "", []string{"BUGNET_GITHUB_TOKEN"}},
		{"unreadable", "[\n  \"boat\",\n]", "",
			"config/router.toml has no providers list on one line, so the summary names no " +
				"provider key", []string{"BUGNET_GITHUB_TOKEN"}},
	} {
		out, _, err := deployScript(t, installStubs, map[string]string{
			"REAL_INSTALL": realInstall(t), "PROVIDERS": tc.providers, "EXTRA": tc.extra,
		}, keysSummary)
		if err != nil || !strings.Contains(out, tc.says) {
			t.Errorf("%s: err %v, want %q:\n%s", tc.name, err, tc.says, out)
			continue
		}
		for _, n := range all {
			listed := regexp.MustCompile(`(?m)^  ` + n + ` in \S+/etc/router.env$`).MatchString(out)
			if listed != slices.Contains(tc.want, n) {
				t.Errorf("%s: lists %s %v, want %v:\n%s", tc.name, n, listed,
					slices.Contains(tc.want, n), out)
			}
		}
	}
}

// dropEnv is router.env before stage 5, each value a marker no output may show, the last line
// without a newline
const dropEnv = "# the router's secrets\n" +
	"BUGNET_DATABASE_URL=postgres://bugnet_router@/bugnet?value-db-0001\n" +
	"BUGNET_INTERNAL_TOKEN=value-internal-0002\n" +
	"\n" +
	"E2B_API_KEY=value-e2b-0003\n" +
	"BOAT_API_KEY=value-boat-0004\n" +
	"LIUM_API_KEY=value-lium-0005\n" +
	"BOXD_API_KEY=value-boxd-0006\n" +
	"LIUM_SSH_SEED=value-seed-0007\n" +
	"SELF_HEARTBEAT_URL=https://hc.example.test/ping/value-heartbeat-0008\n" +
	"BOAT_API_KEY_NOTE=value-note-0009\n" +
	"BUGNET_GITHUB_TOKEN=value-github-0010"

// stage5 is the installed router.toml once Boat, E2B and boxd are gone
const stage5 = "# stage 5\nproviders = [\"self\", \"lium\"]   # GPU stays\n\n[previews]\n" +
	"providers = [\"self\"]\n"

// dropStubs count live placements as liveStubs do and log chown, so a test needs no root
var dropStubs = func() map[string]string {
	stubs := maps.Clone(liveStubs)
	stubs["chown"] = logCall
	return stubs
}()

// dropEtc makes an /etc/bugnet in a scratch directory, leaving out each file given as ""
func dropEtc(t *testing.T, env, installed, deployed string) string {
	t.Helper()
	etc := t.TempDir()
	for name, f := range map[string]struct {
		src  string
		mode os.FileMode
	}{"router.env": {env, 0o600}, "router.toml": {installed, 0o644},
		"deployed": {deployed, 0o644}} {
		if f.src == "" {
			continue
		}
		path := filepath.Join(etc, name)
		if err := os.WriteFile(path, []byte(f.src), f.mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, f.mode); err != nil {
			t.Fatal(err)
		}
	}
	return etc
}

// dropKeys runs deploy.sh drop-keys with etc as /etc/bugnet and a body run before it
func dropKeys(t *testing.T, etc string, vars map[string]string, before string) (string, string,
	error) {
	t.Helper()
	all := map[string]string{"ETC": etc}
	maps.Copy(all, vars)
	return deployScript(t, dropStubs, all, `etc=$ETC keys=$ETC/keys deployed=$ETC/deployed
need_root() { :; }
`+before+`
main drop-keys
`)
}

// without is src less each line that sets one of names, every other byte kept
func without(src string, names ...string) string {
	var b strings.Builder
	for l := range strings.SplitAfterSeq(src, "\n") {
		if !slices.ContainsFunc(names, func(n string) bool { return strings.HasPrefix(l, n+"=") }) {
			b.WriteString(l)
		}
	}
	return b.String()
}

// mode is the permission bits of path
func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// entries are the names in dir, sorted
func entries(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range es {
		names = append(names, e.Name())
	}
	return names
}

// counted are the providers the stub psql was asked to count, in order
func counted(log string) []string {
	var ps []string
	for _, m := range regexp.MustCompile(`(?m)^psql .* p=(\S+)$`).FindAllStringSubmatch(log, -1) {
		ps = append(ps, m[1])
	}
	return ps
}

// unchanged fails t unless etc holds env as router.env, mode 0600, and no copy or temp file
func unchanged(t *testing.T, name, etc, env string) {
	t.Helper()
	if got := read(t, filepath.Join(etc, "router.env")); got != env {
		t.Errorf("%s: router.env changed:\n%s", name, got)
	}
	if m := mode(t, filepath.Join(etc, "router.env")); m != 0o600 {
		t.Errorf("%s: router.env is mode %o", name, m)
	}
	for _, e := range entries(t, etc) {
		if e == "previous" || strings.HasPrefix(e, "router.env.") {
			t.Errorf("%s: %s was made:\n%v", name, e, entries(t, etc))
		}
	}
}

// TestDropKeys removes the keys of providers out of providers after a 0600 copy, names only
func TestDropKeys(t *testing.T) {
	etc := dropEtc(t, dropEnv, stage5, "")
	env := filepath.Join(etc, "router.env")
	// a group bit on the old file shows the copy and the new file are 0600 whatever it had
	if err := os.Chmod(env, 0o640); err != nil {
		t.Fatal(err)
	}
	out, log, err := dropKeys(t, etc, nil, "")
	if err != nil {
		t.Fatalf("drop-keys: %v\n%s", err, out)
	}
	want := without(dropEnv, "E2B_API_KEY", "BOAT_API_KEY", "BOXD_API_KEY")
	if got := read(t, env); got != want {
		t.Errorf("router.env reads\n%q\nwant\n%q", got, want)
	}
	if m := mode(t, env); m != 0o600 {
		t.Errorf("router.env is mode %o, want 600", m)
	}
	if got := entries(t, etc); !slices.Equal(got, []string{"previous", "router.env",
		"router.toml"}) {
		t.Errorf("etc holds %v, want previous, router.env and router.toml alone", got)
	}
	prev := filepath.Join(etc, "previous")
	copies := entries(t, prev)
	if m := mode(t, prev); m != 0o700 {
		t.Errorf("previous is mode %o, want 700", m)
	}
	if len(copies) != 1 || !regexp.MustCompile(`^router\.env\.\d{8}T\d{6}Z$`).
		MatchString(copies[0]) {
		t.Fatalf("previous holds %v, want one router.env.<UTC time>", copies)
	}
	copyPath := filepath.Join(prev, copies[0])
	if got := read(t, copyPath); got != dropEnv {
		t.Errorf("the copy reads\n%q\nwant the old file byte for byte", got)
	}
	if m := mode(t, copyPath); m != 0o600 {
		t.Errorf("the copy is mode %o, want 600", m)
	}
	for _, n := range []string{"E2B_API_KEY", "BOAT_API_KEY", "BOXD_API_KEY", copyPath} {
		if !strings.Contains(out, n) {
			t.Errorf("the output never names %s:\n%s", n, out)
		}
	}
	for _, never := range []string{"value-", "LIUM", "SELF_", "BUGNET_", "_NOTE"} {
		if strings.Contains(out, never) {
			t.Errorf("the output shows %q:\n%s", never, out)
		}
	}
	if got := counted(log); !slices.Equal(got, []string{"boat", "boxd", "e2b"}) {
		t.Errorf("counted %v, want boat, boxd and e2b once each:\n%s", got, log)
	}
	if !regexp.MustCompile(`(?m)^chown root:root \S+/router\.env\.\d{8}T\d{6}Z$`).
		MatchString(log) {
		t.Errorf("the copy was not given to root:\n%s", log)
	}

	// a second run finds nothing to drop, so it counts nothing and makes no copy
	out, log, err = dropKeys(t, etc, nil, "")
	if err != nil || !strings.Contains(out, "nothing was changed") || log != "" {
		t.Errorf("a second run: err %v, want nothing done:\n%s\n%s", err, out, log)
	}
	if got := read(t, env); got != want {
		t.Errorf("a second run changed router.env:\n%q", got)
	}
	if got := entries(t, prev); !slices.Equal(got, copies) {
		t.Errorf("a second run made a copy: %v", got)
	}
}

// TestDropKeysKeepsWhatARouterMayRead keeps each provider of router.toml or the providers line
func TestDropKeysKeepsWhatARouterMayRead(t *testing.T) {
	for _, tc := range []struct {
		name, installed, deployed string
		dropped, counted          []string
		says                      string
	}{
		{"the providers line", stage5, "current=v5\nprevious=v4\nproviders=self lium boat\n",
			[]string{"E2B_API_KEY", "BOXD_API_KEY"}, []string{"boxd", "e2b"},
			"keeps BOAT_API_KEY, since provider boat is on the providers= line of "},
		{"lium gone too", "providers = ['self']\n", "",
			[]string{"E2B_API_KEY", "BOAT_API_KEY", "BOXD_API_KEY", "LIUM_API_KEY",
				"LIUM_SSH_SEED"}, []string{"boat", "boxd", "e2b", "lium"}, "LIUM_SSH_SEED"},
		{"self gone", "providers = [\"boat\",\"e2b\",\"boxd\",\"lium\"]\n", "",
			[]string{"SELF_HEARTBEAT_URL"}, []string{"self"}, "SELF_HEARTBEAT_URL"},
	} {
		etc := dropEtc(t, dropEnv, tc.installed, tc.deployed)
		out, log, err := dropKeys(t, etc, nil, "")
		if err != nil {
			t.Errorf("%s: %v\n%s", tc.name, err, out)
			continue
		}
		if got, want := read(t, filepath.Join(etc, "router.env")),
			without(dropEnv, tc.dropped...); got != want {
			t.Errorf("%s: router.env reads\n%q\nwant\n%q", tc.name, got, want)
		}
		if got := counted(log); !slices.Equal(got, tc.counted) {
			t.Errorf("%s: counted %v, want %v", tc.name, got, tc.counted)
		}
		if !strings.Contains(out, tc.says) || strings.Contains(out, "value-") {
			t.Errorf("%s: want %q and no value:\n%s", tc.name, tc.says, out)
		}
	}

	// every provider still listed leaves the file alone
	etc := dropEtc(t, dropEnv, "providers = [\"boat\", \"e2b\", \"boxd\", \"lium\", \"self\"]\n",
		"")
	out, log, err := dropKeys(t, etc, map[string]string{"PG_DOWN": "1"}, "")
	if err != nil || !strings.Contains(out, "nothing was changed") || log != "" {
		t.Errorf("all listed: err %v, want nothing done:\n%s\n%s", err, out, log)
	}
	unchanged(t, "all listed", etc, dropEnv)
}

// TestDropKeysRefusesBeforeAnyChange stops on any input it cannot trust, before a count or copy
func TestDropKeysRefusesBeforeAnyChange(t *testing.T) {
	for _, tc := range []struct {
		name, env, installed, deployed, says string
	}{
		{"no router.toml", dropEnv, "", "",
			"router.toml is missing, so no router's providers are known and nothing was changed"},
		{"an unreadable list", dropEnv, "providers = [\n  \"self\",\n]\n", "",
			"router.toml has no providers list on one line, so nothing was changed"},
		{"no list", dropEnv, "[previews]\nproviders = [\"self\"]\n", "",
			"router.toml has no providers list on one line, so nothing was changed"},
		{"an untrusted line", dropEnv, stage5, "current=v5\nproviders=self *\n",
			"cannot read providers in"},
	} {
		etc := dropEtc(t, tc.env, tc.installed, tc.deployed)
		out, log, err := dropKeys(t, etc, nil, "")
		if err == nil || !strings.Contains(out, tc.says) || log != "" {
			t.Errorf("%s: err %v, want %q and nothing run:\n%s\n%s", tc.name, err, tc.says, out,
				log)
		}
		unchanged(t, tc.name, etc, tc.env)
	}
	etc := dropEtc(t, "", stage5, "")
	out, log, err := dropKeys(t, etc, nil, "")
	if err == nil || !strings.Contains(out, "router.env is missing, so nothing was changed") ||
		log != "" {
		t.Errorf("no router.env: err %v:\n%s\n%s", err, out, log)
	}
	if got := entries(t, etc); !slices.Equal(got, []string{"router.toml"}) {
		t.Errorf("no router.env: etc holds %v", got)
	}
	_, _, err = deployScript(t, dropStubs, nil, `need_root() { :; }
main drop-keys now`)
	if err == nil {
		t.Error("drop-keys with an argument ran")
	}
}

// TestDropKeysRefusesLivePlacements stops while a provider it would drop has a live placement
func TestDropKeysRefusesLivePlacements(t *testing.T) {
	for _, tc := range []struct {
		name string
		vars map[string]string
		says string
	}{
		{"e2b live", map[string]string{"STUB_LIVE_e2b": "1"},
			"provider e2b still has live placements: 1. Nothing was changed"},
		{"boxd live", map[string]string{"STUB_LIVE_boxd": "3"},
			"provider boxd still has live placements: 3. Nothing was changed"},
		{"no database", map[string]string{"PG_DOWN": "1"},
			"provider boat has live placements that cannot be counted, so nothing was changed"},
		{"a count that is no number", map[string]string{"STUB_LIVE_boat": "many"},
			"provider boat has live placements that cannot be counted, so nothing was changed"},
	} {
		etc := dropEtc(t, dropEnv, stage5, "")
		out, log, err := dropKeys(t, etc, tc.vars, "")
		if err == nil || !strings.Contains(out, tc.says) || strings.Contains(out, "value-") {
			t.Errorf("%s: err %v, want %q:\n%s", tc.name, err, tc.says, out)
		}
		if !strings.Contains(log, "runuser -u postgres -- psql ") {
			t.Errorf("%s: the count never ran:\n%s", tc.name, log)
		}
		unchanged(t, tc.name, etc, dropEnv)
	}
}

// TestDropKeysRemovesEverySpelling drops each line the unit would read as a dropped name
func TestDropKeysRemovesEverySpelling(t *testing.T) {
	env := "BOAT_API_KEY=value-one\n" +
		"  BOXD_API_KEY = value-two\n" +
		"# BOAT_API_KEY=value-commented\n" +
		"BOAT_API_KEY_OLD=value-kept\n" +
		"; BOXD_API_KEY=value-semicolon\n" +
		"E2B_API_KEY=value-crlf\r\n" +
		"# the old BOXD_API_KEY=value-old\n" +
		"LIUM_API_KEY=value-lium\n" +
		"\tBOAT_API_KEY=value-again"
	etc := dropEtc(t, env, stage5, "")
	out, _, err := dropKeys(t, etc, nil, "")
	if err != nil {
		t.Fatalf("drop-keys: %v\n%s", err, out)
	}
	want := "# BOAT_API_KEY=value-commented\nBOAT_API_KEY_OLD=value-kept\n" +
		"; BOXD_API_KEY=value-semicolon\n# the old BOXD_API_KEY=value-old\n" +
		"LIUM_API_KEY=value-lium\n"
	if got := read(t, filepath.Join(etc, "router.env")); got != want {
		t.Errorf("router.env reads\n%q\nwant\n%q", got, want)
	}
	if !regexp.MustCompile(`(?m)^deploy\.sh: warning: \S+/router\.env names BOAT_API_KEY in a `+
		`comment at line 1\. drop-keys keeps every comment`).MatchString(out) ||
		!strings.Contains(out, "names BOXD_API_KEY in comments at lines 3 and 4. drop-keys") ||
		strings.Contains(out, "E2B_API_KEY in") || strings.Contains(out, "value-") {
		t.Errorf("want a warning naming the comment's line and no value:\n%s", out)
	}
}

// TestDropKeysLeavesTheFileWholeOnAFailedWrite stops a write before its move
func TestDropKeysLeavesTheFileWholeOnAFailedWrite(t *testing.T) {
	etc := dropEtc(t, dropEnv, stage5, "")
	out, _, err := dropKeys(t, etc, nil, `mv() { echo "mv refused" >&2; return 1; }`)
	if err == nil || !strings.Contains(out, "router.env was not changed") ||
		strings.Contains(out, "value-") {
		t.Fatalf("a failed move: err %v, want a refusal:\n%s", err, out)
	}
	if got := read(t, filepath.Join(etc, "router.env")); got != dropEnv {
		t.Errorf("router.env changed:\n%q", got)
	}
	if got := entries(t, etc); !slices.Equal(got, []string{"previous", "router.env",
		"router.toml"}) {
		t.Errorf("etc holds %v, want no temp file left", got)
	}
}

func TestInstallCertsMakesRemoteDir(t *testing.T) {
	body := `
etc=$T/etc here=$T/bundle opt=$T/opt certs_root=$T/certs version=v2
mkdir -p "$etc" "$here/maps" "$opt/certs/v2" "$certs_root/preview"
: >"$certs_root/preview/fullchain.pem"
: >"$here/maps/certs.toml"
: >"$here/maps/certs-staging.toml"
printf '%s\n' "PRODUCTION_CERT_DIRS=$certs_root/preview" \
	"REMOTE_CERT_DIRS=$certs_root/self-h1" "DEV_CERT_DIRS=" "STAGING_CERT_DIRS=" \
	>"$here/maps/deploy.env"
install_certs
stat -c 'mode %a' "$certs_root/self-h1"
`
	out, log, err := deployScript(t, installStubs,
		map[string]string{"REAL_INSTALL": realInstall(t)}, body)
	if err != nil || !strings.Contains(out, "mode 2750\n") {
		t.Fatalf("install_certs: err %v, want the remote directory setgid 2750:\n%s", err, out)
	}
	for _, re := range []string{
		`(?m)^install -d -o bugnet-certs -g bugnet-certs -m 2750 \S+/certs/self-h1$`,
		`(?m)^chown bugnet-certs:bugnet-certs \S+/certs/self-h1$`,
	} {
		if !regexp.MustCompile(re).MatchString(log) {
			t.Errorf("no line matches %s:\n%s", re, log)
		}
	}
	if regexp.MustCompile(`bugnet-edge \S+/self-h1`).MatchString(log) {
		t.Errorf("the remote directory took the edge's group:\n%s", log)
	}
}

// TestRouterWorkerReadsRemoteCerts checks router-worker alone reads the relay's pair (S33)
func TestRouterWorkerReadsRemoteCerts(t *testing.T) {
	groups := func(unit string) []string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join("systemd", unit))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for l := range strings.SplitSeq(string(b), "\n") {
			if v, ok := strings.CutPrefix(l, "SupplementaryGroups="); ok {
				out = append(out, strings.Fields(v)...)
			}
		}
		return out
	}
	if g := groups("router-worker.service"); !slices.Contains(g, "bugnet-certs") ||
		!slices.Contains(g, "valkey") {
		t.Errorf("router-worker's groups are %v, want valkey and bugnet-certs", g)
	}
	if g := groups("router-api@.service"); slices.Contains(g, "bugnet-certs") {
		t.Errorf("router-api's groups are %v, so it could read the relay's key", g)
	}
	b, err := os.ReadFile("deploy.sh")
	if err != nil {
		t.Fatal(err)
	}
	script := string(b)
	if regexp.MustCompile(`usermod[^\n]*bugnet-certs`).MatchString(script) {
		t.Error("deploy.sh adds a user to the certs group, which every unit of that user shares")
	}
	if !regexp.MustCompile(`service_users=\([^)]*\bbugnet-certs\b`).MatchString(script) {
		t.Error("deploy.sh no longer makes the bugnet-certs user and group")
	}
	_, body, ok := strings.Cut(script, "\ncmd_deploy() {")
	if !ok {
		t.Fatal("deploy.sh has no cmd_deploy")
	}
	// Only cmd_deploy's own body counts, so a step moved out of it fails the check
	if body, _, ok = strings.Cut(body, "\n}\n"); !ok {
		t.Fatal("deploy.sh's cmd_deploy has no end")
	}
	at := func(step string) int { return strings.Index(body, "\t"+step+"\n") }
	users, units := at("install_users"), at("install_units")
	certs, worker := at("install_certs"), at("restart_worker")
	if users < 0 || units < 0 || certs < 0 || worker < 0 || users > units || certs > worker {
		t.Errorf("cmd_deploy must make the users before the units and the certificate directory "+
			"before router-worker restarts: users %d, units %d, certs %d, worker %d",
			users, units, certs, worker)
	}
}

// TestRouterUnitsLoadSelfKey checks both router units load the self key router.toml names
func TestRouterUnitsLoadSelfKey(t *testing.T) {
	cfg, err := config.LoadFile("config/router.toml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Self.KeyCredential != "self_client_key" {
		t.Fatalf("router.toml names the self key %q, want self_client_key", cfg.Self.KeyCredential)
	}
	const want = "LoadCredential=self_client_key:/etc/bugnet/keys/self-client-key.pem"
	for _, unit := range []string{"router-api@.service", "router-worker.service"} {
		var found int
		for l := range strings.SplitSeq(read(t, filepath.Join("systemd", unit)), "\n") {
			if l == want {
				found++
			}
		}
		if found != 1 {
			t.Errorf("%s holds %q %d times, want once", unit, want, found)
		}
	}
}
