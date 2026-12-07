package disk

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
)

// ioErrors sums ioerr_cnt over the whole disks under devs, a disk without one adds nothing
func (sysDM) ioErrors(devs ...string) (int64, error) {
	var disks []string
	for _, dev := range devs {
		name, err := blockName(dev)
		if err != nil {
			return 0, err
		}
		under, err := disksUnder(name, 0)
		if err != nil {
			return 0, err
		}
		for _, d := range under {
			if !slices.Contains(disks, d) {
				disks = append(disks, d)
			}
		}
	}
	var total int64
	for _, d := range disks {
		s, err := readSys(filepath.Join(sysBlock, d, "device", "ioerr_cnt"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		n, err := parseCount(s)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// disksUnder walks from a block device to the whole disks under it, through slaves and partitions
func disksUnder(name string, depth int) ([]string, error) {
	if depth > 8 {
		return nil, fmt.Errorf("disk: %s sits too deep in device stacks", name)
	}
	dir := filepath.Join(sysClassBlock, name)
	slaves, err := os.ReadDir(filepath.Join(dir, "slaves"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if len(slaves) > 0 {
		var out []string
		for _, s := range slaves {
			under, err := disksUnder(s.Name(), depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, under...)
		}
		return out, nil
	}
	if _, err := os.Stat(filepath.Join(dir, "partition")); err == nil {
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return nil, err
		}
		return []string{filepath.Base(filepath.Dir(resolved))}, nil
	}
	return []string{name}, nil
}
