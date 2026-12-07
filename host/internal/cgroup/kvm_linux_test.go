//go:build linux

package cgroup

import (
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A user process that names itself as a KVM thread never joins a VM's group on a create
func TestKVMThreadsLeaveOutUserProcesses(t *testing.T) {
	cmd := exec.Command("sh", "-c",
		"printf kvm-pit/4242 > /proc/self/comm; while :; do sleep 1; done")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	pid := cmd.Process.Pid
	comm := "/proc/" + strconv.Itoa(pid) + "/comm"
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, _ := os.ReadFile(comm)
		if strings.TrimSpace(string(b)) == "kvm-pit/4242" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the child never took the name, %s reads %q", comm, b)
		}
		time.Sleep(10 * time.Millisecond)
	}
	got, err := KVMThreads()
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(got, pid) {
		t.Errorf("KVMThreads lists the user process %d named kvm-pit/4242: %v", pid, got)
	}
}
