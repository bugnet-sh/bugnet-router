//go:build !linux

package netslot

import "errors"

var errLinux = errors.New("netslot: network slots need Linux")

// Setup fails off Linux, which alone has network namespaces and nftables
func Setup(Slot, Policy) error { return errLinux }

// Teardown fails off Linux
func Teardown(Slot) error { return errLinux }

// Read fails off Linux
func Read(Slot) (Counters, error) { return Counters{}, errLinux }

// ReadInbound fails off Linux
func ReadInbound() (map[int]uint64, error) { return nil, errLinux }

// HostHash fails off Linux
func HostHash() (string, error) { return "", errLinux }

// SlotHash fails off Linux
func SlotHash(Slot) (string, error) { return "", errLinux }

// HostRulesHash fails off Linux
func HostRulesHash(string) (string, error) { return "", errLinux }
