package jail

import (
	"slices"
	"strings"
	"testing"
)

func spec7() Spec {
	return Spec{ID: "vm-0123456789abcdef0123", UID: 200007, GID: 200007,
		ChrootBase: "/run/bugnet-host/jail", NetNS: "bn7",
		ParentCgroup: "bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope/vmm",
		ExecFile:     "/opt/bugnet/host/current/firecracker"}
}

func TestJailerArgs(t *testing.T) {
	s := spec7()
	args := JailerArgs(s)
	line := strings.Join(args, " ")
	want := "--id vm-0123456789abcdef0123 --exec-file /opt/bugnet/host/current/firecracker " +
		"--uid 200007 --gid 200007 --chroot-base-dir /run/bugnet-host/jail " +
		"--netns /var/run/netns/bn7 --cgroup-version 2 " +
		"--parent-cgroup bugnet.slice/bugnet-vms.slice/bugnet-vm-s7.scope/vmm " +
		"--new-pid-ns --daemonize"
	if !strings.Contains(line, want) {
		t.Errorf("jailer args\n%s\nlack\n%s", line, want)
	}
	if slices.Contains(args, "--no-seccomp") || strings.Contains(line, "seccomp") {
		t.Errorf("jailer args turn seccomp off: %s", line)
	}
	if !strings.HasSuffix(line, " -- --api-sock /api.sock") {
		t.Errorf("Firecracker does not get its API socket at the jail root: %s", line)
	}
	if err := s.Check(); err != nil {
		t.Errorf("Check: %v", err)
	}
	if s.Root() != "/run/bugnet-host/jail/firecracker/vm-0123456789abcdef0123/root" {
		t.Errorf("Root %q", s.Root())
	}
	if s.PIDFile() != "firecracker.pid" {
		t.Errorf("PIDFile %q", s.PIDFile())
	}
}

func TestSpecCheckRefuses(t *testing.T) {
	for name, edit := range map[string]func(*Spec){
		"empty id":         func(s *Spec) { s.ID = "" },
		"id with a slash":  func(s *Spec) { s.ID = "a/b" },
		"id of 65":         func(s *Spec) { s.ID = strings.Repeat("a", 65) },
		"root uid":         func(s *Spec) { s.UID = 0 },
		"root gid":         func(s *Spec) { s.GID = 0 },
		"relative base":    func(s *Spec) { s.ChrootBase = "jail" },
		"netns path":       func(s *Spec) { s.NetNS = "/var/run/netns/bn7" },
		"absolute cgroup":  func(s *Spec) { s.ParentCgroup = "/sys/fs/cgroup/x" },
		"cgroup with ..":   func(s *Spec) { s.ParentCgroup = "bugnet.slice/../system.slice" },
		"relative fc":      func(s *Spec) { s.ExecFile = "firecracker" },
		"unclean fc":       func(s *Spec) { s.ExecFile = "/opt//firecracker" },
		"empty parent":     func(s *Spec) { s.ParentCgroup = "" },
		"id with a space":  func(s *Spec) { s.ID = "a b" },
		"netns with a dot": func(s *Spec) { s.NetNS = ".." },
	} {
		s := spec7()
		edit(&s)
		if err := s.Check(); err == nil {
			t.Errorf("%s: Check passed %+v", name, s)
		}
	}
}
