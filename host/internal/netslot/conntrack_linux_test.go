package netslot

import (
	"bytes"
	"encoding/binary"
	"net/netip"
	"testing"

	"golang.org/x/sys/unix"
)

// tuple writes a conntrack tuple of src and dst as the kernel nests it
func tuple(src, dst string) []byte {
	s, d := netip.MustParseAddr(src).As4(), netip.MustParseAddr(dst).As4()
	ip := putAttr(putAttr(nil, ctaIPv4Src, s[:]), ctaIPv4Dst, d[:])
	proto := putAttr(nil, 1, []byte{6})
	return putAttr(putAttr(nil, ctaTupleIP|nlaNested, ip), 2|nlaNested, proto)
}

func TestConntrackMatching(t *testing.T) {
	g := netip.MustParseAddr("10.12.3.255")
	h := netip.MustParseAddr("10.12.3.254")
	orig := tuple("10.12.3.255", "1.1.1.1")
	msg := []byte{unix.AF_INET, 0, 0, 0}
	msg = putAttr(msg, ctaTupleOrig|nlaNested, orig)
	msg = putAttr(msg, ctaTupleReply|nlaNested, tuple("1.1.1.1", "62.210.129.131"))
	msg = putAttr(msg, ctaZone, []byte{0, 7})
	e, ok, err := matching(msg, []netip.Addr{h, g})
	if err != nil || !ok {
		t.Fatalf("an entry from G(N) reads %v %v", ok, err)
	}
	if !bytes.Equal(e.orig, orig) || !bytes.Equal(e.zone, []byte{0, 7}) {
		t.Errorf("the entry keeps %x and zone %x, want its original tuple and zone", e.orig, e.zone)
	}
	// The relay's flow to the gate names G(N) only in its original destination
	gate := putAttr([]byte{unix.AF_INET, 0, 0, 0}, ctaTupleOrig|nlaNested,
		tuple("10.12.3.254", "10.12.3.255"))
	if _, ok, _ := matching(gate, []netip.Addr{g}); !ok {
		t.Error("an entry to G(N) is missed")
	}
	other := putAttr([]byte{unix.AF_INET, 0, 0, 0}, ctaTupleOrig|nlaNested,
		tuple("10.12.0.1", "1.1.1.1"))
	if _, ok, _ := matching(other, []netip.Addr{h, g}); ok {
		t.Error("another slot's entry matched")
	}
	cut := append([]byte{unix.AF_INET, 0, 0, 0}, 40, 0, 1, 0)
	if _, _, err := matching(cut, []netip.Addr{g}); err == nil {
		t.Error("an attribute running past its message parsed")
	}
}

func TestConntrackDeleteRequest(t *testing.T) {
	body := putAttr(nil, ctaTupleOrig|nlaNested, tuple("10.12.0.1", "1.1.1.1"))
	req := request(ctMsgDelete, unix.NLM_F_REQUEST|unix.NLM_F_ACK, 9, body)
	if got := binary.NativeEndian.Uint32(req[0:4]); int(got) != len(req) {
		t.Errorf("length %d for %d bytes", got, len(req))
	}
	if got := binary.NativeEndian.Uint16(req[4:6]); got != 1<<8|2 {
		t.Errorf("type %#x, want ctnetlink's delete", got)
	}
	if req[unix.NLMSG_HDRLEN] != unix.AF_INET || len(req)%4 != 0 {
		t.Errorf("header %x", req[:unix.NLMSG_HDRLEN+4])
	}
}
