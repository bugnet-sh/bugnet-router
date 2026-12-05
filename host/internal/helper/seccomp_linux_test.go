//go:build linux && amd64 && !cgo

package helper

import (
	"encoding/binary"
	"testing"

	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

func TestSeccompFilterDecides(t *testing.T) {
	prog, err := program()
	if err != nil {
		t.Fatal(err)
	}
	vm, err := bpf.NewVM(prog)
	if err != nil {
		t.Fatal(err)
	}
	// decide runs the filter on seccomp_data, laid out big-endian as the VM loads words
	decide := func(arch, nr, arg0 uint32) uint32 {
		d := make([]byte, 64)
		binary.BigEndian.PutUint32(d[0:], nr)
		binary.BigEndian.PutUint32(d[4:], arch)
		binary.BigEndian.PutUint32(d[16:], arg0)
		got, err := vm.Run(d)
		if err != nil {
			t.Fatal(err)
		}
		return uint32(got)
	}
	thread := uint32(unix.CLONE_VM | unix.CLONE_FS | unix.CLONE_FILES | unix.CLONE_SIGHAND |
		unix.CLONE_SYSVSEM | unix.CLONE_THREAD)
	x86 := uint32(unix.AUDIT_ARCH_X86_64)
	for _, tc := range []struct {
		name          string
		arch, nr, arg uint32
		allow         bool
	}{
		{"read", x86, unix.SYS_READ, 0, true},
		{"write", x86, unix.SYS_WRITE, 0, true},
		{"writev", x86, unix.SYS_WRITEV, 0, true},
		{"futex", x86, unix.SYS_FUTEX, 0, true},
		{"epoll_pwait", x86, unix.SYS_EPOLL_PWAIT, 0, true},
		{"mmap", x86, unix.SYS_MMAP, 0, true},
		{"a thread", x86, unix.SYS_CLONE, thread, true},
		{"naming a mapping", x86, unix.SYS_PRCTL, unix.PR_SET_VMA, true},
		{"exit_group", x86, unix.SYS_EXIT_GROUP, 0, true},
		{"execve", x86, unix.SYS_EXECVE, 0, false},
		{"execveat", x86, unix.SYS_EXECVEAT, 0, false},
		{"socket", x86, unix.SYS_SOCKET, unix.AF_INET, false},
		{"connect", x86, unix.SYS_CONNECT, 0, false},
		{"openat", x86, unix.SYS_OPENAT, 0, false},
		{"open", x86, unix.SYS_OPEN, 0, false},
		{"a fork", x86, unix.SYS_CLONE, uint32(unix.SIGCHLD), false},
		{"clone3", x86, unix.SYS_CLONE3, 0, false},
		{"another prctl", x86, unix.SYS_PRCTL, unix.PR_SET_SECCOMP, false},
		{"ptrace", x86, unix.SYS_PTRACE, 0, false},
		{"kill", x86, unix.SYS_KILL, 0, false},
		{"i386 read", unix.AUDIT_ARCH_I386, 3, 0, false},
		{"x32 read", x86, unix.SYS_READ | 0x40000000, 0, false},
		{"a number past the table", x86, 1 << 20, 0, false},
	} {
		got := decide(tc.arch, tc.nr, tc.arg)
		want := uint32(unix.SECCOMP_RET_KILL_PROCESS)
		if tc.allow {
			want = unix.SECCOMP_RET_ALLOW
		}
		if got != want {
			t.Errorf("%s: the filter returned %#x, want %#x", tc.name, got, want)
		}
	}
}
