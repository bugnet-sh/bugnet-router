package netslot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// ctnetlink's numbers, from linux/netfilter/nfnetlink.h and nfnetlink_conntrack.h
const (
	nfnlSubsysCtnetlink = 1
	ctMsgGet            = 1
	ctMsgDelete         = 2
	ctaTupleOrig        = 1
	ctaTupleReply       = 2
	ctaZone             = 18
	ctaTupleIP          = 1
	ctaIPv4Src          = 1
	ctaIPv4Dst          = 2
	nlaNested           = 0x8000
	nlaTypeMask         = 0x3fff
	nfnlHeader          = 4
)

// conntrackWait bounds the flush of one slot's entries
const conntrackWait = 10 * time.Second

// ctEntry is one host conntrack entry as a delete names it, its original tuple and its zone
type ctEntry struct {
	orig, zone []byte
}

// attr is one netlink attribute, its type with the flags cut and its payload
type attr struct {
	typ  uint16
	data []byte
}

// attrs splits a run of netlink attributes, refusing one that runs past the end
func attrs(b []byte) ([]attr, error) {
	var out []attr
	for len(b) >= 4 {
		n := int(binary.NativeEndian.Uint16(b[0:2]))
		if n < 4 || n > len(b) {
			return nil, fmt.Errorf("netslot: a netlink attribute of %d bytes in %d", n, len(b))
		}
		out = append(out, attr{typ: binary.NativeEndian.Uint16(b[2:4]) & nlaTypeMask,
			data: b[4:n]})
		b = b[min(len(b), (n+3)&^3):]
	}
	return out, nil
}

// tupleAddrs reads a tuple's IPv4 source and destination
func tupleAddrs(tuple []byte) ([]netip.Addr, error) {
	top, err := attrs(tuple)
	if err != nil {
		return nil, err
	}
	var out []netip.Addr
	for _, a := range top {
		if a.typ != ctaTupleIP {
			continue
		}
		ip, err := attrs(a.data)
		if err != nil {
			return nil, err
		}
		for _, x := range ip {
			if (x.typ == ctaIPv4Src || x.typ == ctaIPv4Dst) && len(x.data) == 4 {
				out = append(out, netip.AddrFrom4([4]byte(x.data)))
			}
		}
	}
	return out, nil
}

// matching keeps the entries of one dump message whose tuples hold one of addrs
func matching(payload []byte, addrs []netip.Addr) (ctEntry, bool, error) {
	if len(payload) < nfnlHeader {
		return ctEntry{}, false, errors.New("netslot: a conntrack message with no header")
	}
	top, err := attrs(payload[nfnlHeader:])
	if err != nil {
		return ctEntry{}, false, err
	}
	var e ctEntry
	hit := false
	for _, a := range top {
		switch a.typ {
		case ctaTupleOrig, ctaTupleReply:
			if a.typ == ctaTupleOrig {
				e.orig = a.data
			}
			as, err := tupleAddrs(a.data)
			if err != nil {
				return ctEntry{}, false, err
			}
			for _, x := range as {
				hit = hit || slices.Contains(addrs, x)
			}
		case ctaZone:
			e.zone = a.data
		}
	}
	return e, hit && e.orig != nil, nil
}

// putAttr appends one attribute, padded to four bytes
func putAttr(b []byte, typ uint16, data []byte) []byte {
	var h [4]byte
	binary.NativeEndian.PutUint16(h[0:2], uint16(4+len(data)))
	binary.NativeEndian.PutUint16(h[2:4], typ)
	b = append(append(b, h[:]...), data...)
	for len(b)%4 != 0 {
		b = append(b, 0)
	}
	return b
}

// request is one ctnetlink message for IPv4 with its attributes
func request(msg uint16, flags uint16, seq uint32, body []byte) []byte {
	b := make([]byte, unix.NLMSG_HDRLEN, unix.NLMSG_HDRLEN+nfnlHeader+len(body))
	binary.NativeEndian.PutUint16(b[4:6], nfnlSubsysCtnetlink<<8|msg)
	binary.NativeEndian.PutUint16(b[6:8], flags)
	binary.NativeEndian.PutUint32(b[8:12], seq)
	b = append(b, unix.AF_INET, 0, 0, 0)
	b = append(b, body...)
	binary.NativeEndian.PutUint32(b[0:4], uint32(len(b)))
	return b
}

// ctConn is a netlink socket to ctnetlink in the core's own netns
type ctConn struct {
	fd  int
	seq uint32
}

func dialConntrack() (*ctConn, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC,
		unix.NETLINK_NETFILTER)
	if err != nil {
		return nil, fmt.Errorf("netslot: ctnetlink socket: %w", err)
	}
	tv := unix.NsecToTimeval(conntrackWait.Nanoseconds())
	if err := unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &tv); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("netslot: ctnetlink bind: %w", err)
	}
	return &ctConn{fd: fd}, nil
}

func (c *ctConn) close() { _ = unix.Close(c.fd) }

// exchange sends one request and hands each answer to fn until done or the kernel's ack
func (c *ctConn) exchange(req []byte, fn func(syscall.NetlinkMessage) error) error {
	kernel := &unix.SockaddrNetlink{Family: unix.AF_NETLINK}
	if err := unix.Sendto(c.fd, req, 0, kernel); err != nil {
		return err
	}
	seq := binary.NativeEndian.Uint32(req[8:12])
	buf := make([]byte, 1<<16)
	for {
		n, _, err := unix.Recvfrom(c.fd, buf, 0)
		if err != nil {
			return err
		}
		msgs, err := syscall.ParseNetlinkMessage(buf[:n])
		if err != nil {
			return err
		}
		for _, m := range msgs {
			if m.Header.Seq != seq {
				continue
			}
			switch m.Header.Type {
			case unix.NLMSG_DONE:
				return nil
			case unix.NLMSG_ERROR:
				if len(m.Data) < 4 {
					return errors.New("netslot: a short netlink error")
				}
				if code := int32(binary.NativeEndian.Uint32(m.Data[0:4])); code != 0 {
					return syscall.Errno(-code)
				}
				return nil
			}
			if err := fn(m); err != nil {
				return err
			}
		}
	}
}

// flushConntrack deletes every host conntrack entry whose tuples name one of addrs (R28)
func flushConntrack(addrs ...netip.Addr) (int, error) {
	c, err := dialConntrack()
	if err != nil {
		return 0, err
	}
	defer c.close()
	var found []ctEntry
	c.seq++
	err = c.exchange(request(ctMsgGet, unix.NLM_F_REQUEST|unix.NLM_F_DUMP, c.seq, nil),
		func(m syscall.NetlinkMessage) error {
			e, ok, err := matching(m.Data, addrs)
			if ok {
				found = append(found, ctEntry{orig: slices.Clone(e.orig),
					zone: slices.Clone(e.zone)})
			}
			return err
		})
	if err != nil {
		return 0, fmt.Errorf("netslot: conntrack dump: %w", err)
	}
	n := 0
	for _, e := range found {
		body := putAttr(nil, ctaTupleOrig|nlaNested, e.orig)
		if e.zone != nil {
			body = putAttr(body, ctaZone, e.zone)
		}
		c.seq++
		err := c.exchange(request(ctMsgDelete, unix.NLM_F_REQUEST|unix.NLM_F_ACK, c.seq, body),
			func(syscall.NetlinkMessage) error { return nil })
		switch {
		case err == nil:
			n++
		case errors.Is(err, unix.ENOENT):
			// the entry timed out between the dump and the delete
		default:
			return n, fmt.Errorf("netslot: conntrack delete: %w", err)
		}
	}
	return n, nil
}

// countConntrack counts the host conntrack entries whose tuples name one of addrs
func countConntrack(addrs ...netip.Addr) (int, error) {
	c, err := dialConntrack()
	if err != nil {
		return 0, err
	}
	defer c.close()
	n := 0
	c.seq++
	err = c.exchange(request(ctMsgGet, unix.NLM_F_REQUEST|unix.NLM_F_DUMP, c.seq, nil),
		func(m syscall.NetlinkMessage) error {
			_, ok, err := matching(m.Data, addrs)
			if ok {
				n++
			}
			return err
		})
	return n, err
}
