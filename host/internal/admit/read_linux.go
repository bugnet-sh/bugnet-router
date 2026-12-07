package admit

import (
	"os"
	"time"
)

// ReadHost reads MemTotal, MemAvailable and CPU pressure, the fields the core fills left zero
func ReadHost() (Reading, error) {
	at := time.Now()
	meminfo, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return Reading{}, err
	}
	pressure, err := os.ReadFile("/proc/pressure/cpu")
	if err != nil {
		return Reading{}, err
	}
	return readHost(meminfo, pressure, at)
}
