package relay

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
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
	// drainEvery is how often the relay asks whether a closed stream's gate took its last bytes
	drainEvery = 100 * time.Millisecond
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

// closeLines carries the lines about gate sockets whose close the kernel would not set up
var closeLines atomic.Pointer[lineLimit]

func init() { closeLines.Store(newCloseLines()) }

// newCloseLines is a limit for lines about gate sockets, writing to the relay's writer of the time
func newCloseLines() *lineLimit {
	l := newLineLimit(time.Now, "gate sockets")
	l.write = nil
	return l
}

// endGate closes a gate connection, abortively unless it carries an upgraded stream
func endGate(c net.Conn, stream bool) error {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return c.Close()
	}
	if err := lingerGate(tc, stream); err != nil {
		closeLines.Load().logf("relay: a gate socket's close options: %v", err)
	}
	if !stream {
		return tc.Close()
	}
	// the stream's last bytes and its end go to the gate, which takes them while the socket stays
	if err := tc.CloseWrite(); err != nil {
		// the gate has ended the connection already, so nothing queued can reach it
		_ = tc.SetLinger(0)
		return tc.Close()
	}
	// the proxy is done with the stream, so a read still waiting on the gate stops now
	_ = tc.SetReadDeadline(time.Unix(1, 0))
	gateDrains.add(tc, time.Now().Add(streamCloseWait))
	return nil
}

// lingerGate sets what a gate connection's close does with bytes the gate has not read
func lingerGate(c *net.TCPConn, stream bool) error {
	if !stream {
		// a reset drops them, so no closed socket keeps an upload's queue past its charge
		return c.SetLinger(0)
	}
	// a zero window's probes stop at the user timeout, should the drain fail to read the queue
	return setUserTimeout(c, streamCloseWait)
}

// drainer closes stream gate sockets once their gates took every byte, or resets them in time
type drainer struct {
	mu      sync.Mutex
	socks   []draining
	running bool
}

// draining is a stream gate socket the relay half closed, and when it resets it at the latest
type draining struct {
	c     *net.TCPConn
	until time.Time
}

// gateDrains holds the half closed stream gate sockets, one goroutine asking each in turn
var gateDrains = &drainer{}

func (d *drainer) add(c *net.TCPConn, until time.Time) {
	d.mu.Lock()
	d.socks = append(d.socks, draining{c: c, until: until})
	start := !d.running
	d.running = true
	d.mu.Unlock()
	if start {
		go d.run()
	}
}

// run asks every socket each drainEvery, and ends once none is left
func (d *drainer) run() {
	for {
		time.Sleep(drainEvery)
		d.mu.Lock()
		socks := d.socks
		d.socks = nil
		d.mu.Unlock()
		now := time.Now()
		var left []draining
		for _, s := range socks {
			if !s.done(now) {
				left = append(left, s)
			}
		}
		d.mu.Lock()
		d.socks = append(left, d.socks...)
		if len(d.socks) == 0 {
			d.running = false
			d.mu.Unlock()
			return
		}
		d.mu.Unlock()
	}
}

// done closes the socket once its gate took every byte, and resets it once its time is up
func (s draining) done(now time.Time) bool {
	n, err := unacked(s.c)
	switch {
	case err != nil:
		// the user timeout alone bounds a socket whose queue cannot be read
		if !errors.Is(err, net.ErrClosed) {
			closeLines.Load().logf("relay: a stream gate socket's queue: %v", err)
		}
	case n > 0 && now.Before(s.until):
		return false
	case n > 0:
		// a gate that opens its window a little at a time would keep the queue for minutes
		_ = s.c.SetLinger(0)
	}
	_ = s.c.Close()
	return true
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
