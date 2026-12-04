package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/hostname"
)

// Self holds the self adapter's settings beside those every provider table holds
type Self struct {
	// Addr is the daemon's API as host and port, ServerName the name its certificate carries
	Addr, ServerName string
	// GateHost is the relay's name, so a gate route is https://GateHost
	GateHost string
	// CAFile is the daemon's CA and CertFile the router's client certificate, both PEM
	CAFile, CertFile string
	// KeyCredential names the client key's file under $CREDENTIALS_DIRECTORY, never a path
	KeyCredential string
	// VCPUHourPriceMicros and GiBHourPriceMicros are the user's prices an hour, before the markup
	VCPUHourPriceMicros, GiBHourPriceMicros int64
	// MinOrderMicros is the least price of a start, a window or an extension, 0 for none
	MinOrderMicros int64
	// MaxLifetime is the longest a placement may run with its extensions
	MaxLifetime time.Duration
	// Sizes are the sizes sold, each one template on the daemon, none until the file names them
	Sizes []SelfSize
	// CertDir holds the gate relay's pair bugnet-certs keeps, fullchain.pem and key.pem
	CertDir string
}

// SelfSize is one size the server sells
type SelfSize struct {
	Name      string `toml:"name"`
	VCPU      int    `toml:"vcpu"`
	MemoryMiB int    `toml:"memory_mib"`
	DiskGiB   int    `toml:"disk_gib"`
}

type selfFile struct {
	Addr                string     `toml:"addr"`
	ServerName          string     `toml:"server_name"`
	GateHost            string     `toml:"gate_host"`
	CAFile              string     `toml:"ca_file"`
	CertFile            string     `toml:"cert_file"`
	KeyCredential       string     `toml:"key_credential"`
	VCPUHourPriceMicros int64      `toml:"vcpu_hour_price_micros"`
	GiBHourPriceMicros  int64      `toml:"gib_hour_price_micros"`
	MinOrderMicros      int64      `toml:"min_order_micros"`
	MaxLifetime         string     `toml:"max_lifetime"`
	MaxConcurrent       int64      `toml:"max_concurrent"`
	CreatesPerSec       int64      `toml:"creates_per_second"`
	OpsPerSecond        int64      `toml:"ops_per_second"`
	ReadyTimeout        string     `toml:"ready_timeout"`
	HardenRequired      bool       `toml:"harden_required"`
	HardenNoGateway     bool       `toml:"harden_no_gateway"`
	HardenAllow         []string   `toml:"harden_allow"`
	Sizes               []SelfSize `toml:"sizes"`
	CertDir             string     `toml:"cert_dir"`
}

// Bounds of the [self] numbers, which keep HourlyCostMicros inside 64 bits at any markup
const (
	maxSelfPriceMicros = 100_000_000
	maxSelfVCPU        = 256
	maxSelfMemoryMiB   = 1 << 20
	maxSelfDiskGiB     = 1 << 16
)

// credentialName is a file name systemd's LoadCredential takes, no path and no leading dot
var credentialName = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,254}$`)

// defaultSelf holds 12.1 b's prices, 12.5 c's lifetime and the pair's directory, no daemon or size
func defaultSelf() selfFile {
	return selfFile{
		KeyCredential: "self_client_key", VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700,
		MinOrderMicros: 1000, MaxLifetime: "24h7m", MaxConcurrent: 512, CreatesPerSec: 2,
		OpsPerSecond: 20, ReadyTimeout: "60s", HardenRequired: true, HardenNoGateway: true,
		CertDir: "/var/lib/bugnet-certs/self-h1",
	}
}

// read checks the [self] keys only self has, d holding the defaults
func (f selfFile) read(d selfFile) (Self, error) {
	s := Self{
		Addr: f.Addr, ServerName: f.ServerName, GateHost: f.GateHost, CAFile: f.CAFile,
		CertFile: f.CertFile, KeyCredential: cmp.Or(f.KeyCredential, d.KeyCredential),
		VCPUHourPriceMicros: f.VCPUHourPriceMicros, GiBHourPriceMicros: f.GiBHourPriceMicros,
		MinOrderMicros: f.MinOrderMicros, CertDir: cmp.Or(f.CertDir, d.CertDir),
	}
	if !f.HardenRequired {
		return Self{}, errors.New("self.harden_required must stay true, so a VM whose harden " +
			"fails never serves and the order goes to the next provider")
	}
	if !f.HardenNoGateway {
		return Self{}, errors.New("self.harden_no_gateway must stay true, a VM's gateway is the " +
			"host, whose services a renter must not reach")
	}
	if s.Addr != "" && !isHostPort(s.Addr) {
		return Self{}, errors.New("self.addr must be host:port with a port from 1 to 65535, " +
			"such as 62.210.129.131:7443")
	}
	if err := checkSelfAllow(f.HardenAllow, s.Addr); err != nil {
		return Self{}, err
	}
	for _, h := range []struct{ key, name string }{
		{"self.server_name", s.ServerName}, {"self.gate_host", s.GateHost},
	} {
		if h.name != "" && !hostname.Valid(h.name) {
			return Self{}, fmt.Errorf("%s must be a lowercase host name such as "+
				"h1.hosts.bugnet.sh, with no scheme, port or final dot", h.key)
		}
	}
	if !credentialName.MatchString(s.KeyCredential) {
		return Self{}, errors.New("self.key_credential must be a credential name of letters, " +
			"digits, dots, underscores or hyphens, not starting with a dot")
	}
	for _, p := range []struct {
		key      string
		v, least int64
	}{
		{"vcpu_hour_price_micros", s.VCPUHourPriceMicros, 1},
		{"gib_hour_price_micros", s.GiBHourPriceMicros, 1},
		{"min_order_micros", s.MinOrderMicros, 0},
	} {
		if p.v < p.least || p.v > maxSelfPriceMicros {
			return Self{}, fmt.Errorf("self.%s must be %d to %d", p.key, p.least,
				maxSelfPriceMicros)
		}
	}
	err := readDurations("self", []durationKey{
		{"max_lifetime", f.MaxLifetime, d.MaxLifetime, time.Second, &s.MaxLifetime},
	})
	if err != nil {
		return Self{}, err
	}
	for i, z := range f.Sizes {
		if err := checkSelfSize(i, z, s.Sizes); err != nil {
			return Self{}, err
		}
		s.Sizes = append(s.Sizes, z)
	}
	return s, nil
}

// selfGatewayRange holds a VM's gateway, the host end of its tap at 169.254.0.22 (spec 3.7)
var selfGatewayRange = netip.MustParsePrefix("169.254.0.0/16")

// selfSlotRange holds every slot's veth pair, whose even end is an address of the host (spec 3.7)
var selfSlotRange = netip.MustParsePrefix("10.12.0.0/16")

// checkSelfAllow refuses an entry reaching the host, as harden accepts every allow before any block
func checkSelfAllow(allow []string, addr string) error {
	closed := []netip.Prefix{selfGatewayRange, selfSlotRange}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		if a, err := netip.ParseAddr(host); err == nil {
			a = a.WithZone("").Unmap()
			closed = append(closed, netip.PrefixFrom(a, a.BitLen()))
		}
	}
	for i, e := range allow {
		// prefixes names an entry that is not an address or a CIDR
		p, ok := parsePrefix(e)
		if !ok {
			continue
		}
		for _, c := range closed {
			if p.Overlaps(c) {
				return fmt.Errorf("self.harden_allow entry %d overlaps %s, where a VM reaches "+
					"the host, whose services a renter must not reach", i+1, c)
			}
		}
	}
	return nil
}

// checkSelfSize checks self.sizes entry i against the entries before it
func checkSelfSize(i int, z SelfSize, before []SelfSize) error {
	entry := fmt.Sprintf("self.sizes entry %d", i+1)
	switch {
	case !sizeName.MatchString(z.Name):
		return fmt.Errorf("%s name must be 1 to 32 lowercase letters, digits or hyphens", entry)
	case z.VCPU < 1 || z.VCPU > maxSelfVCPU:
		return fmt.Errorf("%s vcpu must be 1 to %d", entry, maxSelfVCPU)
	case z.MemoryMiB < 1 || z.MemoryMiB > maxSelfMemoryMiB:
		return fmt.Errorf("%s memory_mib must be 1 to %d", entry, maxSelfMemoryMiB)
	case z.DiskGiB < 1 || z.DiskGiB > maxSelfDiskGiB:
		return fmt.Errorf("%s disk_gib must be 1 to %d", entry, maxSelfDiskGiB)
	}
	if j := slices.IndexFunc(before, func(b SelfSize) bool { return b.Name == z.Name }); j >= 0 {
		return fmt.Errorf("%s repeats the name of entry %d", entry, j+1)
	}
	return nil
}

// checkSelf refuses a listed self with no daemon to reach or no size to sell
func (c *Config) checkSelf() error {
	if !slices.Contains(c.Providers, "self") {
		return nil
	}
	for _, k := range []struct{ key, v string }{
		{"addr", c.Self.Addr}, {"server_name", c.Self.ServerName},
		{"gate_host", c.Self.GateHost}, {"ca_file", c.Self.CAFile},
		{"cert_file", c.Self.CertFile},
	} {
		if k.v == "" {
			return fmt.Errorf("self.%s is required while providers lists self", k.key)
		}
	}
	if len(c.Self.Sizes) == 0 {
		return errors.New("self.sizes must name at least one size while providers lists self")
	}
	return nil
}
