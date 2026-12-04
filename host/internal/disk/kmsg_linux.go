package disk

import (
	"context"
	"errors"
	"os"
	"slices"
	"syscall"
)

// Run feeds every /dev/kmsg record since boot to w until ctx ends
func (w *KmsgWatcher) Run(ctx context.Context) error {
	// O_NONBLOCK puts the file under Go's poller, so the close at ctx's end ends a waiting read
	f, err := os.OpenFile("/dev/kmsg", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = f.Close() })
	defer stop()
	defer func() { _ = f.Close() }()
	buf := make([]byte, 8192)
	for {
		n, err := f.Read(buf)
		switch {
		case err == nil:
			w.Feed(string(buf[:n]))
		case errors.Is(err, syscall.EPIPE):
			// the ring overwrote records before this read, the next read goes on from the oldest
		case ctx.Err() != nil:
			return nil
		default:
			return err
		}
	}
}

// DiskNames lists the kernel names of the pool's devices and the whole disks under them
func (p *Pool) DiskNames() ([]string, error) {
	var out []string
	for _, dev := range []string{p.st.MetaDev, p.st.DataDev} {
		name, err := blockName(dev)
		if err != nil {
			return nil, err
		}
		under, err := disksUnder(name, 0)
		if err != nil {
			return nil, err
		}
		for _, n := range append([]string{name}, under...) {
			if !slices.Contains(out, n) {
				out = append(out, n)
			}
		}
	}
	return out, nil
}
