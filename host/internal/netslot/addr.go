// Package netslot builds each VM's network slot and the host table around them (spec 3.7)
// A slot is a netns with tap0 for the guest and a veth to the host, its own nftables table inside
package netslot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// TapMAC is tap0's own address in every slot, fixed so a restored guest's cached gateway holds
const TapMAC = "06:00:ac:10:00:01"

// GatePort is the guest gate's TCP port, the only way in from the host end of the veth
const GatePort = 29417

// slotBase is the first address of 10.12.0.0/16, whose N-th /31 is slot N's veth pair
var slotBase = netip.MustParseAddr("10.12.0.0")

// Slot names one slot's netns, veth ends, addresses and source port block
type Slot struct {
	N                    int
	NS, HostVeth, NSVeth string
	H, G                 netip.Addr
	PortLo, PortHi       int
	UID                  int // owns tap0, the jail uid the slot's VMM runs as
}

// Addr returns slot n's veth addresses, H the even one on the host and G the odd one in the netns
func Addr(n int) (h, g netip.Addr) {
	b := slotBase.As4()
	binary.BigEndian.PutUint32(b[:], binary.BigEndian.Uint32(b[:])+2*uint32(n))
	h = netip.AddrFrom4(b)
	return h, h.Next()
}

// blockSize is how many source ports each of maxVMs slots holds
func blockSize(maxVMs int) int {
	return hostcfg.PortSpan / maxVMs
}

// PortBlock returns slot n's source ports on eno1, for 0 <= n < maxVMs
func PortBlock(n, maxVMs int) (lo, hi int) {
	b := blockSize(maxVMs)
	lo = hostcfg.PortFirst + b*n
	return lo, lo + b - 1
}

// SlotOfPort names the slot whose block holds a source port on eno1
func SlotOfPort(port, maxVMs int) (int, bool) {
	if maxVMs < 1 || maxVMs > hostcfg.PortSpan/hostcfg.MinPortBlock || port < hostcfg.PortFirst {
		return 0, false
	}
	n := (port - hostcfg.PortFirst) / blockSize(maxVMs)
	if n >= maxVMs {
		return 0, false
	}
	return n, true
}

// New returns slot n of maxVMs, its UID left for the caller to set
func New(n, maxVMs int) Slot {
	h, g := Addr(n)
	lo, hi := PortBlock(n, maxVMs)
	return Slot{N: n, NS: fmt.Sprintf("bn%d", n), HostVeth: fmt.Sprintf("vh%d", n),
		NSVeth: fmt.Sprintf("vn%d", n), H: h, G: g, PortLo: lo, PortHi: hi}
}

// checkNames refuses a slot whose names or addresses are not slot N's
func (s Slot) checkNames() error {
	if s.N < 0 || s.N >= hostcfg.PortSpan/hostcfg.MinPortBlock {
		return fmt.Errorf("netslot: slot %d is out of range", s.N)
	}
	want := New(s.N, s.N+1)
	if s.NS != want.NS || s.HostVeth != want.HostVeth || s.NSVeth != want.NSVeth ||
		s.H != want.H || s.G != want.G {
		return fmt.Errorf("netslot: slot %d is named %s %s %s at %s and %s, not as slot %d", s.N,
			s.NS, s.HostVeth, s.NSVeth, s.H, s.G, s.N)
	}
	return nil
}

// check is checkNames and an owner for tap0 other than root
func (s Slot) check() error {
	if err := s.checkNames(); err != nil {
		return err
	}
	if s.UID < 1 {
		return errors.New("netslot: tap0 needs the jail uid as its owner, not root")
	}
	return nil
}
