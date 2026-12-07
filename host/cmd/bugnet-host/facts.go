package main

import (
	"bufio"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/recovery"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

var _ core.Facts = hostFacts{}

// hostFacts reads what the self host says of itself, each a problem line source (spec 8.3)
type hostFacts struct {
	window.Files
	// smartLog is where smartd's run.d hook appends each warning
	smartLog string
	// certs names each certificate the host serves by its file
	certs map[string]string
	// tableHash is the shipped host rules' hash, which bugnet_host must read (S18)
	tableHash string
	tableErr  error
	kmsg      *disk.KmsgWatcher
	bootIDs   string
}

// The caps of what a fact reads, a SMART log of many lines keeping its last
const (
	maxSmartLines = 20
	maxSmartBytes = 1 << 20
	maxCertBytes  = 64 << 10
)

// ClockSynced is timedatectl's NTPSynchronized
func (hostFacts) ClockSynced() (bool, error) { return recovery.ClockSynced() }

// SMARTWarnings are the last lines of the SMART log, which the operator clears once handled
func (f hostFacts) SMARTWarnings() ([]string, error) {
	file, err := os.OpenFile(f.smartLog, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	var lines []string
	s := bufio.NewScanner(io.LimitReader(file, maxSmartBytes))
	for s.Scan() {
		if l := strings.TrimSpace(s.Text()); l != "" {
			lines = append(lines, l)
		}
		if len(lines) > maxSmartLines {
			lines = lines[1:]
		}
	}
	return lines, s.Err()
}

// CertExpiries reads each certificate's end of validity, a missing file being an error
func (f hostFacts) CertExpiries() (map[string]time.Time, error) {
	out := map[string]time.Time{}
	var errs []error
	for name, path := range f.certs {
		end, err := certEnd(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
			continue
		}
		out[name] = end
	}
	return out, errors.Join(errs...)
}

// certEnd is the first certificate's NotAfter in a PEM file
func certEnd(path string) (time.Time, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return time.Time{}, err
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxCertBytes))
	if err != nil {
		return time.Time{}, err
	}
	for rest := b; ; {
		var blk *pem.Block
		if blk, rest = pem.Decode(rest); blk == nil {
			return time.Time{}, fmt.Errorf("%s holds no certificate", path)
		}
		if blk.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(blk.Bytes)
		if err != nil {
			return time.Time{}, err
		}
		return c.NotAfter, nil
	}
}

// HostTable is nil while bugnet_host reads with the shipped rules' hash (S18)
func (f hostFacts) HostTable() error {
	if f.tableErr != nil {
		return fmt.Errorf("the shipped rules' hash is unknown: %w", f.tableErr)
	}
	got, err := netslot.HostHash()
	if err != nil {
		return err
	}
	if got != f.tableHash {
		return fmt.Errorf("bugnet_host reads %s, the shipped rules %s", got, f.tableHash)
	}
	return nil
}

// DiskIOError is the first kernel line naming an I/O error on a pool disk (R25)
func (f hostFacts) DiskIOError() (string, bool) {
	if f.kmsg == nil {
		return "", false
	}
	return f.kmsg.Seen()
}

// BootID is the kernel's boot id, new after each reboot
func (f hostFacts) BootID() (string, error) {
	b, err := os.ReadFile(f.bootIDs)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", errors.New("the kernel's boot id is empty")
	}
	return id, nil
}

// hostReader is admit.ReadHost, the host's memory and CPU pressure
type hostReader struct{}

func (hostReader) Read() (admit.Reading, error) { return admit.ReadHost() }
