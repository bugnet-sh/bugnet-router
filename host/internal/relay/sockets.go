package relay

import (
	"net"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// The kernel buffers of a request's two connections, fixed so a request's charge can cover them
const (
	// edgeReadBuffer bounds an upload the gate does not take, as the kernel doubles it
	edgeReadBuffer = 128 << 10
	// edgeUnsent bounds an answer the edge does not take, while the window toward it is autotuned
	edgeUnsent = 16 << 10
	// gateBuffer bounds each way of a gate connection, as the guest controls the far end
	gateBuffer = 32 << 10
	// streamCloseWait bounds how long a stream's gate connection keeps bytes past the relay's close
	streamCloseWait = 10 * time.Second
)

// What the kernel may hold of a request, each way of a socket twice its buffer and one packet
const (
	// packetCost is one 64 KiB packet of GSO or GRO, which the kernel queues before a limit check
	packetCost = 68 << 10
	// downloadCost is an answer the edge does not take, in the gate connection and toward the edge
	downloadCost = 2*gateBuffer + packetCost + edgeUnsent + packetCost
	// uploadCost is an upload the gate does not take, from the edge and toward the gate
	uploadCost = 2*edgeReadBuffer + packetCost + 2*gateBuffer + packetCost
	// idleCost is a connection between requests, whose last answer the edge may not have taken
	idleCost = connCost + edgeUnsent + packetCost
)

// uploadHeld is what the kernel may hold of an upload of n bytes, where -1 is a length not given
func uploadHeld(n int64) int64 {
	if n == 0 {
		return 0
	}
	if n < 0 || n > uploadCost {
		return uploadCost
	}
	// a packet's memory is at most about four times its bytes, and two packets may be partly full
	return min(uploadCost, 4*n+16<<10)
}

// capListener fixes the receive buffer of connections from the edge before they are accepted
func capListener(ln net.Listener) error {
	tl, ok := ln.(*net.TCPListener)
	if !ok {
		return nil
	}
	raw, err := tl.SyscallConn()
	if err != nil {
		return err
	}
	// Linux takes a connection's largest window from the listener's buffer as it accepts
	return setBuffers(raw, edgeReadBuffer, 0)
}

// capEdge fixes what the kernel may hold of a connection from the edge
func capEdge(c net.Conn) error {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return nil
	}
	// a connection queued before the listener was capped gets its bound here
	if err := tc.SetReadBuffer(edgeReadBuffer); err != nil {
		return err
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return err
	}
	var serr error
	if err := raw.Control(func(fd uintptr) {
		serr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, edgeUnsent)
	}); err != nil {
		return err
	}
	return serr
}

// capGate fixes what the kernel may hold of a connection to a gate, whoever dialed it
func capGate(c net.Conn) error {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return nil
	}
	if err := tc.SetReadBuffer(gateBuffer); err != nil {
		return err
	}
	return tc.SetWriteBuffer(gateBuffer)
}

// endGate closes a gate connection, abortively unless it carries an upgraded stream
func endGate(c net.Conn, stream bool) error {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = lingerGate(tc, stream)
	}
	return c.Close()
}

// lingerGate sets what a gate connection's close does with bytes the gate has not read
func lingerGate(c *net.TCPConn, stream bool) error {
	if !stream {
		// a reset drops them, so no closed socket keeps an upload's queue past its charge
		return c.SetLinger(0)
	}
	// a stream's last bytes reach a gate that reads, and a zero window keeps them 10 s at most
	return setUserTimeout(c, streamCloseWait)
}

// setBuffers sets a socket's receive and send buffers, where 0 leaves one to the kernel
func setBuffers(raw syscall.RawConn, rcv, snd int) error {
	var serr error
	err := raw.Control(func(fd uintptr) {
		if rcv > 0 {
			serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, rcv)
		}
		if serr == nil && snd > 0 {
			serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF, snd)
		}
	})
	if err != nil {
		return err
	}
	return serr
}
