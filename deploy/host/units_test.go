package host

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// hostctl is the operator tool the patch window, heartbeat and release units run
const hostctl = "/opt/bugnet/host/current/bugnet-hostctl"

// windowOf reads host.toml's [window] day, at and max_wait
func windowOf(t *testing.T) (day, at string, maxWait time.Duration) {
	t.Helper()
	m := regexp.MustCompile(`(?m)^\[window\]\nday = "([a-z]+)"\nat = "([0-9]{2}:[0-9]{2})"\n` +
		`(?:#.*\n)*max_wait = "([0-9a-z]+)"$`).FindStringSubmatch(read(t, "host.toml"))
	if m == nil {
		t.Fatal("host.toml has no [window] day, at and max_wait")
	}
	d, err := time.ParseDuration(m[3])
	if err != nil {
		t.Fatal(err)
	}
	return m[1], m[2], d
}

// value is the one value of key in a unit's lines, empty for none
func value(t *testing.T, name string, lines []string, key string) string {
	t.Helper()
	var got []string
	for _, l := range lines {
		if v, ok := strings.CutPrefix(l, key+"="); ok {
			got = append(got, v)
		}
	}
	if len(got) > 1 {
		t.Errorf("%s sets %s %d times", name, key, len(got))
	}
	if len(got) == 0 {
		return ""
	}
	return got[0]
}

func TestWindowTimerIsTheWindow(t *testing.T) {
	day, at, maxWait := windowOf(t)
	timer := unitLines(t, "systemd/bugnet-host-window.timer")
	// systemd's calendar names a day by its first three letters, such as Tue
	cal := strings.ToUpper(day[:1]) + day[1:3] + " *-*-* " + at + ":00 UTC"
	wantLines(t, "bugnet-host-window.timer", timer, "OnCalendar="+cal, "AccuracySec=1s",
		"Unit=bugnet-host-window.service", "WantedBy=timers.target")
	// a missed window is never caught up at boot, which would reboot outside the window
	for _, key := range []string{"Persistent", "RandomizedDelaySec", "OnBootSec",
		"OnActiveSec", "OnStartupSec", "OnUnitActiveSec", "OnUnitInactiveSec"} {
		if v := value(t, "bugnet-host-window.timer", timer, key); v != "" && v != "false" {
			t.Errorf("bugnet-host-window.timer sets %s=%s", key, v)
		}
	}
	svc := unitLines(t, "systemd/bugnet-host-window.service")
	wantLines(t, "bugnet-host-window.service", svc, "Type=oneshot",
		"ExecStart="+hostctl+" window run")
	// systemd's 20min is Go's 20m
	limit, err := time.ParseDuration(strings.Replace(
		value(t, "bugnet-host-window.service", svc, "TimeoutStartSec"), "min", "m", 1))
	if err != nil || limit <= maxWait+time.Minute {
		t.Errorf("the window unit's start limit %v does not cover max_wait %v", limit, maxWait)
	}
}

func TestHeartbeatAndReleaseUnits(t *testing.T) {
	ping := unitLines(t, "systemd/bugnet-host-ping.service")
	wantLines(t, "bugnet-host-ping.service", ping, "Type=oneshot",
		"EnvironmentFile=/etc/bugnet-host/host.env", "ExecStart="+hostctl+" ping")
	wantLines(t, "bugnet-host-ping.timer", unitLines(t, "systemd/bugnet-host-ping.timer"),
		"OnCalendar=minutely", "AccuracySec=1s", "Unit=bugnet-host-ping.service",
		"WantedBy=timers.target")
	watch := unitLines(t, "systemd/bugnet-host-fcwatch.service")
	wantLines(t, "bugnet-host-fcwatch.service", watch, "Type=oneshot",
		"ExecStart="+hostctl+" fc-watch")
	wtimer := unitLines(t, "systemd/bugnet-host-fcwatch.timer")
	wantLines(t, "bugnet-host-fcwatch.timer", wtimer, "Persistent=true",
		"Unit=bugnet-host-fcwatch.service", "WantedBy=timers.target")
	if cal := value(t, "bugnet-host-fcwatch.timer", wtimer, "OnCalendar"); !regexp.
		MustCompile(`^(Mon|Tue|Wed|Thu|Fri|Sat|Sun) \*-\*-\* [0-9]{2}:[0-9]{2}:00 UTC$`).
		MatchString(cal) {
		t.Errorf("the release check runs %q, want once a week", cal)
	}
	for _, u := range []string{"bugnet-host-ping.service", "bugnet-host-window.service",
		"bugnet-host-fcwatch.service"} {
		lines := unitLines(t, "systemd/"+u)
		// root for the control socket, with no capability and no new privilege
		wantLines(t, u, lines, "NoNewPrivileges=yes", "CapabilityBoundingSet=",
			"AmbientCapabilities=", "ProtectSystem=strict", "ProtectHome=yes", "PrivateTmp=yes",
			"PrivateDevices=yes", "SystemCallFilter=@system-service")
		for _, l := range lines {
			// the heartbeat addresses are secrets, read from host.env alone
			if strings.Contains(l, "BUGNET_HOST_PING_URL") ||
				strings.Contains(l, "BUGNET_HOST_FAIL_URL") ||
				strings.HasPrefix(l, "Environment=") {
				t.Errorf("%s carries %q", u, l)
			}
			if strings.HasPrefix(l, "User=") || strings.HasPrefix(l, "PrivateUsers=") {
				t.Errorf("%s sets %q, the control socket answers root alone", u, l)
			}
		}
	}
	if !has(unitLines(t, "systemd/bugnet-host-window.service"), "PrivateNetwork=yes") {
		t.Error("the window unit reaches the network, it talks to the core alone")
	}
	// the ping unit keeps the lines it sent in a folder of its own, and neither it nor the
	// window unit sees the core's state folder, which holds the keys
	wantLines(t, "bugnet-host-ping.service", ping, "StateDirectory=bugnet-host-ping",
		"StateDirectoryMode=0700", "InaccessiblePaths=-/var/lib/bugnet-host")
	wantLines(t, "bugnet-host-window.service",
		unitLines(t, "systemd/bugnet-host-window.service"),
		"InaccessiblePaths=-/var/lib/bugnet-host")
	// fcwatch sees only its release folder, bound with no - prefix, so a missing one fails the unit
	wantLines(t, "bugnet-host-fcwatch.service", watch,
		"TemporaryFileSystem=/var/lib/bugnet-host:ro", "BindPaths=/var/lib/bugnet-host/release")
	for _, l := range watch {
		key, v, _ := strings.Cut(l, "=")
		switch key {
		case "ReadWritePaths", "ReadOnlyPaths", "InaccessiblePaths", "BindReadOnlyPaths",
			"StateDirectory", "RuntimeDirectory":
			t.Errorf("bugnet-host-fcwatch.service sets %q beside its one bound folder", l)
		case "BindPaths", "TemporaryFileSystem":
			for _, f := range strings.Fields(v) {
				if strings.HasPrefix(f, "-") {
					t.Errorf("bugnet-host-fcwatch.service skips a missing %s", f)
				}
			}
		}
	}
}

// TestCoreUnitKeepsTheHostsView keeps the host's mounts, users and namespaces in its unit (R32)
func TestCoreUnitKeepsTheHostsView(t *testing.T) {
	lines := unitLines(t, "systemd/bugnet-host.service")
	wantLines(t, "bugnet-host.service", lines,
		"ExecStart=/opt/bugnet/host/current/bugnet-host core -config /etc/bugnet-host/host.toml",
		"EnvironmentFile=/etc/bugnet-host/host.env", "Delegate=yes", "KillMode=process",
		"OOMScoreAdjust=-900")
	for _, key := range []string{"PrivateMounts", "ProtectSystem", "PrivateTmp",
		"NoNewPrivileges", "SystemCallFilter", "CapabilityBoundingSet", "RestrictNamespaces",
		"MountFlags"} {
		for _, l := range lines {
			if strings.HasPrefix(l, key+"=") {
				t.Errorf("bugnet-host.service sets %q, which takes the core's view of the host", l)
			}
		}
	}
	// the core is root, its helpers and pulls run in a group of their own outside its unit
	if v := value(t, "bugnet-host.service", lines, "User"); v != "" {
		t.Errorf("bugnet-host.service runs as %s", v)
	}
}

// serverMemTotalMiB is MemTotal on 62.210.129.131, which the VM slice's MemoryHigh share is of
const serverMemTotalMiB = 15958

// TestVMSliceHoldsTheFloor wants the VMs throttled before the floor is gone (Task 33 SELF22)
func TestVMSliceHoldsTheFloor(t *testing.T) {
	m := regexp.MustCompile(`(?m)^host_floor_mib = ([0-9]+)$`).FindStringSubmatch(
		read(t, "host.toml"))
	if m == nil {
		t.Fatal("host.toml has no host_floor_mib")
	}
	floor, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	lines := unitLines(t, "systemd/bugnet-vms.slice")
	wantLines(t, "bugnet-vms.slice", lines, "MemoryAccounting=yes")
	high := value(t, "bugnet-vms.slice", lines, "MemoryHigh")
	pct, err := strconv.Atoi(strings.TrimSuffix(high, "%"))
	if err != nil || !strings.HasSuffix(high, "%") || pct <= 0 || pct >= 100 {
		t.Fatalf("bugnet-vms.slice MemoryHigh=%q, want a share in percent", high)
	}
	if got := serverMemTotalMiB * pct / 100; got > serverMemTotalMiB-floor {
		t.Errorf("MemoryHigh=%s is %d MiB, past MemTotal %d less host_floor_mib %d", high, got,
			serverMemTotalMiB, floor)
	}
}
