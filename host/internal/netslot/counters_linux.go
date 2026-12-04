package netslot

import "fmt"

// Read reads slot s's counters and its 5-minute destinations from inside its netns
func Read(s Slot) (Counters, error) {
	if err := s.checkNames(); err != nil {
		return Counters{}, err
	}
	var counters, seen string
	err := inNetns(s.NS, func() error {
		var err error
		counters, err = tool("", nftBin, "-j", "list", "counters", "table", "inet", SlotTable)
		if err != nil {
			return err
		}
		seen, err = tool("", nftBin, "-j", "list", "set", "inet", SlotTable, seenSet)
		return err
	})
	if err != nil {
		return Counters{}, fmt.Errorf("netslot: read slot %d: %w", s.N, err)
	}
	return parseCounters([]byte(counters), []byte(seen))
}

// ReadInbound reads every slot's inbound packet counter from bugnet_host in one `nft -j` call
func ReadInbound() (map[int]uint64, error) {
	out, err := tool("", nftBin, "-j", "list", "counters", "table", "inet", HostTable)
	if err != nil {
		return nil, fmt.Errorf("netslot: read the host counters: %w", err)
	}
	return parseInbound([]byte(out))
}
