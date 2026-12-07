//go:build linux && amd64 && !cgo

package helper

import (
	"fmt"
	"runtime"
	"unsafe"

	"golang.org/x/net/bpf"
	"golang.org/x/sys/unix"
)

// allowed are the calls the runtime and the relay make under the filter, no open, socket or exec
var allowed = []uint32{
	unix.SYS_READ, unix.SYS_WRITE, unix.SYS_READV, unix.SYS_WRITEV, unix.SYS_PREAD64,
	unix.SYS_CLOSE, unix.SYS_MMAP, unix.SYS_MUNMAP, unix.SYS_MPROTECT, unix.SYS_MADVISE,
	unix.SYS_RT_SIGACTION, unix.SYS_RT_SIGPROCMASK, unix.SYS_RT_SIGRETURN,
	unix.SYS_SIGALTSTACK, unix.SYS_SCHED_YIELD, unix.SYS_SCHED_GETAFFINITY,
	unix.SYS_NANOSLEEP, unix.SYS_CLOCK_NANOSLEEP, unix.SYS_CLOCK_GETTIME,
	unix.SYS_GETTIMEOFDAY, unix.SYS_FUTEX, unix.SYS_GETPID, unix.SYS_GETTID, unix.SYS_TGKILL,
	unix.SYS_ARCH_PRCTL, unix.SYS_EXIT, unix.SYS_EXIT_GROUP, unix.SYS_EPOLL_WAIT,
	unix.SYS_EPOLL_PWAIT, unix.SYS_EPOLL_PWAIT2, unix.SYS_EPOLL_CTL, unix.SYS_GETRANDOM,
	unix.SYS_RESTART_SYSCALL,
}

// x32Bit marks the x32 system call numbers, which share the x86-64 audit arch
const x32Bit = 0x40000000

// program kills the process on any call but the allowed ones, a thread's clone and PR_SET_VMA
func program() ([]bpf.Instruction, error) {
	n := len(allowed)
	cloneAt, prctlAt, kill, allow := 7+n, 9+n, 11+n, 12+n
	if allow-1 > 255 {
		return nil, fmt.Errorf("helper: %d allowed calls are too many for one jump", n)
	}
	skip := func(from, to int) uint8 { return uint8(to - from - 1) }
	p := []bpf.Instruction{
		bpf.LoadAbsolute{Off: 4, Size: 4},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.AUDIT_ARCH_X86_64, SkipFalse: skip(1, kill)},
		bpf.LoadAbsolute{Off: 0, Size: 4},
		bpf.JumpIf{Cond: bpf.JumpGreaterOrEqual, Val: x32Bit, SkipTrue: skip(3, kill)},
	}
	for i, nr := range allowed {
		p = append(p, bpf.JumpIf{Cond: bpf.JumpEqual, Val: nr, SkipTrue: skip(4+i, allow)})
	}
	p = append(p,
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.SYS_CLONE, SkipTrue: skip(4+n, cloneAt)},
		// The runtime names each new heap mapping with prctl
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.SYS_PRCTL, SkipTrue: skip(5+n, prctlAt)},
		bpf.RetConstant{Val: unix.SECCOMP_RET_KILL_PROCESS},
		// The low word of clone's flags, a thread having CLONE_THREAD and a fork not
		bpf.LoadAbsolute{Off: 16, Size: 4},
		bpf.JumpIf{Cond: bpf.JumpBitsSet, Val: unix.CLONE_THREAD, SkipTrue: skip(8+n, allow),
			SkipFalse: skip(8+n, kill)},
		// prctl's option, an int in the low word
		bpf.LoadAbsolute{Off: 16, Size: 4},
		bpf.JumpIf{Cond: bpf.JumpEqual, Val: unix.PR_SET_VMA, SkipTrue: skip(10+n, allow),
			SkipFalse: skip(10+n, kill)},
		bpf.RetConstant{Val: unix.SECCOMP_RET_KILL_PROCESS},
		bpf.RetConstant{Val: unix.SECCOMP_RET_ALLOW},
	)
	if len(p) != allow+1 {
		return nil, fmt.Errorf("helper: the filter has %d instructions, not %d", len(p), allow+1)
	}
	return p, nil
}

// harden ends dumps and new privileges, then filters every thread at once by seccomp's TSYNC
func harden() error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("helper: PR_SET_DUMPABLE: %w", err)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("helper: PR_SET_NO_NEW_PRIVS: %w", err)
	}
	insts, err := program()
	if err != nil {
		return err
	}
	raw, err := bpf.Assemble(insts)
	if err != nil {
		return fmt.Errorf("helper: assemble the filter: %w", err)
	}
	filter := make([]unix.SockFilter, len(raw))
	for i, r := range raw {
		filter[i] = unix.SockFilter{Code: r.Op, Jt: r.Jt, Jf: r.Jf, K: r.K}
	}
	prog := unix.SockFprog{Len: uint16(len(filter)), Filter: &filter[0]}
	// prctl's PR_SET_SECCOMP would filter the calling thread alone of the runtime's threads
	r, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER,
		unix.SECCOMP_FILTER_FLAG_TSYNC, uintptr(unsafe.Pointer(&prog)))
	runtime.KeepAlive(filter)
	if errno != 0 {
		return fmt.Errorf("helper: seccomp: %w", errno)
	}
	if r != 0 {
		return fmt.Errorf("helper: thread %d could not take the filter", r)
	}
	return nil
}
