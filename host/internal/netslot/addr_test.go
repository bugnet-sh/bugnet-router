package netslot

import (
	"net/netip"
	"testing"
)

func TestAddr(t *testing.T) {
	for _, tc := range []struct {
		n    int
		h, g string
	}{
		{0, "10.12.0.0", "10.12.0.1"},
		{1, "10.12.0.2", "10.12.0.3"},
		{127, "10.12.0.254", "10.12.0.255"},
		{128, "10.12.1.0", "10.12.1.1"},
		{255, "10.12.1.254", "10.12.1.255"},
		{511, "10.12.3.254", "10.12.3.255"},
	} {
		h, g := Addr(tc.n)
		if h != netip.MustParseAddr(tc.h) || g != netip.MustParseAddr(tc.g) {
			t.Errorf("Addr(%d) is %s and %s, want %s and %s", tc.n, h, g, tc.h, tc.g)
		}
	}
}

func TestPortBlock(t *testing.T) {
	if lo, hi := PortBlock(0, 512); lo != 10000 || hi != 10107 {
		t.Errorf("PortBlock(0, 512) is %d to %d, want 10000 to 10107", lo, hi)
	}
	if lo, hi := PortBlock(511, 512); lo != 10000+108*511 || hi > 65535 || hi != lo+107 {
		t.Errorf("PortBlock(511, 512) is %d to %d", lo, hi)
	}
	for _, tc := range []struct {
		port, slot int
		ok         bool
	}{
		{10108, 1, true},
		{10000, 0, true},
		{10107, 0, true},
		{9999, 0, false},
		{10000 + 108*511 + 107, 511, true},
		{10000 + 108*512, 0, false},
		{65535, 0, false},
		{0, 0, false},
	} {
		n, ok := SlotOfPort(tc.port, 512)
		if ok != tc.ok || (ok && n != tc.slot) {
			t.Errorf("SlotOfPort(%d, 512) is %d %v, want %d %v", tc.port, n, ok, tc.slot, tc.ok)
		}
	}
	for _, max := range []int{1, 7, 512, 3471} {
		next := 10000
		for n := range max {
			lo, hi := PortBlock(n, max)
			if lo != next || hi < lo || hi > 65535 {
				t.Fatalf("PortBlock(%d, %d) is %d to %d, want it to start at %d", n, max, lo,
					hi, next)
			}
			for _, p := range []int{lo, hi} {
				if got, ok := SlotOfPort(p, max); !ok || got != n {
					t.Fatalf("SlotOfPort(%d, %d) is %d %v, want %d", p, max, got, ok, n)
				}
			}
			next = hi + 1
		}
	}
	if _, ok := SlotOfPort(10000, 0); ok {
		t.Error("SlotOfPort names a slot for max_vms 0")
	}
}

func TestNew(t *testing.T) {
	s := New(5, 512)
	want := Slot{N: 5, NS: "bn5", HostVeth: "vh5", NSVeth: "vn5",
		H: netip.MustParseAddr("10.12.0.10"), G: netip.MustParseAddr("10.12.0.11"),
		PortLo: 10540, PortHi: 10647}
	if s != want {
		t.Errorf("New(5, 512) is %+v, want %+v", s, want)
	}
}

func TestSlotCheck(t *testing.T) {
	good := New(3, 512)
	good.UID = 200003
	if err := good.check(); err != nil {
		t.Fatalf("a slot from New with a uid fails its check: %v", err)
	}
	for name, mutate := range map[string]func(*Slot){
		"no uid":         func(s *Slot) { s.UID = 0 },
		"root uid":       func(s *Slot) { s.UID = -1 },
		"negative slot":  func(s *Slot) { s.N = -1 },
		"other netns":    func(s *Slot) { s.NS = "bn4" },
		"other host end": func(s *Slot) { s.HostVeth = "eno1" },
		"other ns end":   func(s *Slot) { s.NSVeth = "vn4" },
		"other address":  func(s *Slot) { s.G = netip.MustParseAddr("10.12.0.9") },
	} {
		s := good
		mutate(&s)
		if err := s.check(); err == nil {
			t.Errorf("%s passes the check: %+v", name, s)
		}
	}
}
