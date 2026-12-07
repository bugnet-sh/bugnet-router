//go:build linux

package jail

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// testUID is a jail uid at the end of the range, so a live test never shares one with a VM
const testUID = 200999

// TestMain runs this binary as the listener of TestPeerPIDMismatch when asked to
func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "listen" {
		os.Exit(listen(os.Args[2]))
	}
	os.Exit(m.Run())
}

// listen holds a Unix socket, says ready and keeps the first connection open until stdin ends
func listen(path string) int {
	l, err := net.Listen("unix", path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println("ready")
	c, err := l.Accept()
	if err != nil {
		return 1
	}
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	_ = c.Close()
	return 0
}

func live(t *testing.T) {
	t.Helper()
	if os.Getenv("BUGNET_HOST_LIVE") != "1" {
		t.Skip("live test, run through scripts/host-test.sh")
	}
	if os.Geteuid() != 0 {
		t.Fatal("live tests run as root")
	}
}

// asJailUID runs a tool as the jail uid, as a VMM that broke out of its guest would
func asJailUID(t *testing.T, argv ...string) {
	t.Helper()
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: testUID,
		Gid: testUID}}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v as uid %d: %v: %s", argv, testUID, err, out)
	}
}

func TestOpenBeneathRefusesSymlink(t *testing.T) {
	live(t)
	base, err := os.MkdirTemp("/var/tmp", "bugnet-jail-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0o711); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "root")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(dir, testUID, testUID); err != nil {
		t.Fatal(err)
	}
	asJailUID(t, "/usr/bin/ln", "-s", "/etc/shadow", filepath.Join(dir, "v.sock"))
	asJailUID(t, "/usr/bin/ln", "-s", "/etc", filepath.Join(dir, "etc"))
	asJailUID(t, "/usr/bin/touch", filepath.Join(dir, "firecracker.pid"))
	asJailUID(t, "/usr/bin/ln", "-s", "firecracker.pid", filepath.Join(dir, "near"))
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()

	for _, tc := range []struct {
		rel   string
		flags int
	}{
		{"v.sock", unix.O_RDONLY},
		{"etc/hostname", unix.O_RDONLY},
		{"etc", unix.O_RDONLY | unix.O_DIRECTORY},
		{"near", unix.O_RDONLY},
		{"v.sock", unix.O_WRONLY | unix.O_CREAT},
	} {
		f, err := OpenBeneath(root, tc.rel, tc.flags)
		if err == nil {
			_ = f.Close()
			t.Errorf("%s opened through a symlink", tc.rel)
			continue
		}
		if !errors.Is(err, unix.ELOOP) && !errors.Is(err, unix.EXDEV) {
			t.Errorf("%s: %v, want ELOOP or EXDEV", tc.rel, err)
		}
	}
	for _, rel := range []string{"../root/firecracker.pid", "/etc/hostname", ".."} {
		if f, err := OpenBeneath(root, rel, unix.O_RDONLY); !errors.Is(err, unix.EXDEV) {
			if f != nil {
				_ = f.Close()
			}
			t.Errorf("%s left the jail: %v, want EXDEV", rel, err)
		}
	}
	f, err := OpenBeneath(root, "firecracker.pid", unix.O_RDONLY)
	if err != nil {
		t.Fatalf("a plain file in the jail: %v", err)
	}
	if f.Name() != filepath.Join(dir, "firecracker.pid") {
		t.Errorf("name %q", f.Name())
	}
	_ = f.Close()
	asJailUID(t, "/usr/bin/mkdir", filepath.Join(dir, "d"))
	d, err := OpenBeneath(root, "d", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		t.Fatalf("a plain folder in the jail: %v", err)
	}
	_ = d.Close()
}

func TestPeerPIDMismatch(t *testing.T) {
	live(t)
	path := filepath.Join(t.TempDir(), "v.sock")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "listen", path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("listener said %q, %v", line, err)
	}
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	pid, err := PeerPID(c)
	if err != nil || pid != cmd.Process.Pid {
		t.Fatalf("PeerPID %d, %v, want the listener's %d", pid, err, cmd.Process.Pid)
	}
	if err := CheckPeer(c, cmd.Process.Pid); err != nil {
		t.Errorf("CheckPeer of the right pid: %v", err)
	}
	for _, want := range []int{os.Getpid(), 0, cmd.Process.Pid + 1} {
		if err := CheckPeer(c, want); !errors.Is(err, ErrPeerMismatch) {
			t.Errorf("CheckPeer(%d) of a socket held by pid %d: %v, want ErrPeerMismatch",
				want, cmd.Process.Pid, err)
		}
	}
}

// startListener runs this binary as a listener on path until the test ends, and gives its pid
func startListener(t *testing.T, path string) int {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "listen", path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// A listener nobody reached still blocks in Accept, so it is killed, never asked to end
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("listener said %q, %v", line, err)
	}
	return cmd.Process.Pid
}

func TestConnectChecksPathAndPeer(t *testing.T) {
	live(t)
	base, err := os.MkdirTemp("/var/tmp", "bugnet-jail-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if err := os.Chmod(base, 0o711); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "root")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(dir, testUID, testUID); err != nil {
		t.Fatal(err)
	}
	inside := startListener(t, filepath.Join(dir, APISocket))
	outside := startListener(t, filepath.Join(base, "outside.sock"))
	asJailUID(t, "/usr/bin/ln", "-s", filepath.Join(base, "outside.sock"),
		filepath.Join(dir, "evil.sock"))
	asJailUID(t, "/usr/bin/touch", filepath.Join(dir, "plain"))
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	ctx := context.Background()

	c, err := Connect(ctx, root, APISocket, inside)
	if err != nil {
		t.Fatalf("Connect to the listener's own socket: %v", err)
	}
	_ = c.Close()
	if _, err := Connect(ctx, root, APISocket, os.Getpid()); !errors.Is(err, ErrPeerMismatch) {
		t.Errorf("Connect with another pid: %v, want ErrPeerMismatch", err)
	}
	if _, err := Connect(ctx, root, APISocket, 0); err == nil || errors.Is(err, ErrPeerMismatch) {
		t.Errorf("Connect with no pid: %v, want a plain error", err)
	}
	if _, err := Connect(ctx, root, "evil.sock", outside); !errors.Is(err, unix.ELOOP) {
		t.Errorf("Connect through a symlink: %v, want ELOOP", err)
	}
	if _, err := Connect(ctx, root, "../outside.sock", outside); !errors.Is(err, unix.EXDEV) {
		t.Errorf("Connect out of the jail: %v, want EXDEV", err)
	}
	if _, err := Connect(ctx, root, "plain", inside); err == nil {
		t.Error("Connect to a plain file passed")
	}
}
