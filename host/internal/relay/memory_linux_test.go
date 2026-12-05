//go:build linux

package relay

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

func TestMemorySourceReadsTheRealCgroup(t *testing.T) {
	dir, err := cgroupDir(selfCgroup, cgroupRoot)
	if err != nil {
		t.Skipf("no cgroup v2 here: %v", err)
	}
	cur, err := readCount(filepath.Join(dir, "memory.current"))
	if err != nil {
		t.Skipf("the cgroup names no memory.current: %v", err)
	}
	used, line, from := newMemorySource(selfCgroup, cgroupRoot).read()
	limit, err := readCount(filepath.Join(dir, "memory.max"))
	if err != nil {
		// a cgroup with no limit leaves Go's own count
		if from != "Go's own count" || line != MemoryLimit {
			t.Errorf("with no memory.max the source read %d past %d from %q", used, line, from)
		}
		return
	}
	if from != filepath.Join(dir, "memory.current") || line != limit-memoryMargin {
		t.Errorf("the source read %d past %d from %q, want %s past %d", used, line, from,
			filepath.Join(dir, "memory.current"), limit-memoryMargin)
	}
	// both reads are of one cgroup, which grows little between them
	if used < cur/2 || used > 2*cur {
		t.Errorf("the source read %d bytes where the file held %d", used, cur)
	}
	t.Logf("%s holds %d MiB of %d MiB, new requests get 503 past %d MiB", from, used>>20,
		limit>>20, line>>20)
}

// sockMemory is what the kernel holds for a socket, its queues and what it set aside for them
func sockMemory(raw syscall.RawConn) int64 {
	var m [unix.SK_MEMINFO_VARS]uint32
	n := uint32(unsafe.Sizeof(m))
	var errno syscall.Errno
	// a closed socket gives its memory back, so it counts nothing
	if err := raw.Control(func(fd uintptr) {
		_, _, errno = unix.Syscall6(unix.SYS_GETSOCKOPT, fd, unix.SOL_SOCKET, unix.SO_MEMINFO,
			uintptr(unsafe.Pointer(&m[0])), uintptr(unsafe.Pointer(&n)), 0)
	}); err != nil || errno != 0 {
		return 0
	}
	return int64(m[unix.SK_MEMINFO_RMEM_ALLOC]) + int64(m[unix.SK_MEMINFO_WMEM_QUEUED]) +
		int64(m[unix.SK_MEMINFO_FWD_ALLOC])
}

// stuckGate reads a request's header alone, then answers without end, upgrades or does nothing
func stuckGate(t *testing.T) string {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	held := &conns{}
	t.Cleanup(func() {
		_ = ln.Close()
		for _, c := range held.all() {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held.add(c)
			go func() {
				var head []byte
				b := make([]byte, 1)
				for !strings.HasSuffix(string(head), "\r\n\r\n") {
					if _, err := c.Read(b); err != nil {
						return
					}
					head = append(head, b[0])
				}
				answer := "HTTP/1.1 200 OK\r\nBugnet-Gate-Response: 1\r\n" +
					"Content-Length: 100000000000\r\n\r\n"
				switch {
				case strings.HasPrefix(string(head), "POST"):
					return
				case strings.Contains(string(head), "Upgrade: websocket"):
					answer = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n" +
						"Upgrade: websocket\r\n\r\n"
				}
				buf := make([]byte, 64<<10)
				if _, err := io.WriteString(c, answer); err != nil {
					return
				}
				for {
					if _, err := c.Write(buf); err != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// TestSocketsStayInTheirCharge stalls requests on loopback, whose packets reach 64 KiB
func TestSocketsStayInTheirCharge(t *testing.T) {
	if testing.Short() {
		t.Skip("fills the kernel's buffers of 8 requests for each of three shapes")
	}
	const n = 8
	for _, c := range []struct {
		name, req string
		// charge is the part of each request's charge that covers the kernel's buffers
		charge int64
	}{
		{"an upload the gate does not take", "POST /up HTTP/1.1\r\n%sContent-Length: " +
			"100000000000\r\n\r\n", downloadCost + uploadCost},
		{"an answer the edge does not take", "GET /down HTTP/1.1\r\n%s\r\n", downloadCost},
		{"a WebSocket neither end reads", "GET /ws HTTP/1.1\r\n%sConnection: Upgrade\r\n" +
			"Upgrade: websocket\r\n\r\n", downloadCost + uploadCost},
	} {
		t.Run(c.name, func(t *testing.T) {
			rc, tokA, _ := twoVMs(t)
			dialed := &conns{}
			held := newBudget(heldBudget, vmBudget)
			ln, edge, cfg := servedRelay(t, newHandler(rc, tcpGate(stuckGate(t), dialed), held))
			req := fmt.Sprintf(c.req, "Host: h1.hosts.bugnet.sh\r\nBugnet-Vm: "+vmA+
				"\r\nBugnet-Route-Token: "+tokA+"\r\n")
			clients := &conns{}
			t.Cleanup(func() {
				for _, k := range clients.all() {
					_ = k.Close()
				}
			})
			for range n {
				k, err := tls.Dial("tcp", ln.Addr().String(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				clients.add(k)
				if _, err := io.WriteString(k, req); err != nil {
					t.Fatal(err)
				}
				if strings.HasPrefix(req, "GET /down") {
					// the visitor reads nothing of the answer
					continue
				}
				if strings.HasPrefix(req, "GET /ws") {
					_ = k.SetReadDeadline(time.Now().Add(10 * time.Second))
					line, err := bufio.NewReader(k).ReadString('\n')
					if err != nil || !strings.HasPrefix(line, "HTTP/1.1 101 ") {
						t.Fatalf("the upgrade gave %q (%v)", line, err)
					}
				}
				go func() {
					buf := make([]byte, 64<<10)
					for {
						if _, err := k.Write(buf); err != nil {
							return
						}
					}
				}()
			}
			total := func() (sum, most int64) {
				for _, k := range append(edge.all(), dialed.all()...) {
					m := sockMemory(rawTCP(t, k))
					sum, most = sum+m, max(most, m)
				}
				return sum, most
			}
			// the buffers fill within a moment on loopback, and then stay as they are
			last, since := int64(-1), time.Now()
			for end := time.Now().Add(15 * time.Second); time.Now().Before(end); {
				if v, _ := total(); v != last {
					last, since = v, time.Now()
				} else if time.Since(since) > time.Second {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			sum, most := total()
			t.Logf("%s: %d requests over %d and %d connections hold %d KiB, %d KiB a request, "+
				"%d KiB the most in one socket, charged %d KiB a request", c.name, n,
				len(edge.all()), len(dialed.all()), sum>>10, sum/n>>10, most>>10, c.charge>>10)
			if len(edge.all()) != n || len(dialed.all()) != n {
				t.Fatalf("%d requests came over %d edge and %d gate connections", n,
					len(edge.all()), len(dialed.all()))
			}
			// a stall that filled nothing would pass any bound
			if sum < n*32<<10 {
				t.Errorf("the stalled requests hold %d KiB, too little to be stalled", sum>>10)
			}
			if sum > n*c.charge {
				t.Errorf("%d requests hold %d KiB of the kernel's memory, past their charges of "+
					"%d KiB", n, sum>>10, n*c.charge>>10)
			}
		})
	}
}
