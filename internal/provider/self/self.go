// Package self places sandboxes on Bugnet's own server through its bugnet-host daemon
package self

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

const (
	providerName = "self"
	arch         = "amd64"

	defaultMaxLifetime  = 24*time.Hour + 7*time.Minute
	defaultReadyTimeout = 60 * time.Second
	defaultPollEvery    = 5 * time.Second
	defaultMaxSkew      = 2 * time.Second

	// readIdleTimeout is how long a quiet connection waits before it sends a ping
	readIdleTimeout = 30 * time.Second
	// pingTimeout is how long a ping may go unanswered before the connection closes
	pingTimeout = 15 * time.Second
	dialTimeout = 10 * time.Second
	// maxMessage bounds one message from the daemon
	maxMessage = 16 << 20
)

// Settings are the [self] table, with the router's markup and image version beside it
type Settings struct {
	// Addr is the daemon's API as host and port, ServerName the name its certificate carries
	Addr, ServerName string
	// GateHost is the relay's name, so a gate route is https://GateHost
	GateHost string
	// CAFile and CertFile are PEM files of the daemon's CA and the router's client certificate
	CAFile, CertFile string
	// KeyFile is the client key's path, the key_credential file under $CREDENTIALS_DIRECTORY
	KeyFile string
	// ImageVersion is [images.self] version, sent as CreateVM's and Host's image_version
	ImageVersion string
	// VCPUHourPriceMicros and GiBHourPriceMicros are the user's prices before the markup
	VCPUHourPriceMicros, GiBHourPriceMicros int64
	// MinOrderMicros is the least price of a start, a window or an extension, 0 for none
	MinOrderMicros int64
	// MarkupBP is the router's markup in basis points, which HourlyCostMicros divides out
	MarkupBP int64
	// MaxLifetime, ReadyTimeout, PollEvery and MaxSkew default to 24h7m, 60s, 5s and 2s
	MaxLifetime, ReadyTimeout, PollEvery, MaxSkew time.Duration
	Sizes                                         []provider.Size
}

// Option changes how New builds the adapter
type Option func(*options)

type options struct {
	client hostv1connect.HostServiceClient
	now    func() time.Time
	// noPoll keeps the Host poller from starting, for tests that read the daemon by hand
	noPoll bool
}

// WithClient reaches the daemon through c in place of a mutual TLS client built from Settings
func WithClient(c hostv1connect.HostServiceClient) Option {
	return func(o *options) { o.client = c }
}

// WithClock reads the router's time from now in place of time.Now
func WithClock(now func() time.Time) Option {
	return func(o *options) { o.now = now }
}

// pollOff keeps the Host poller from starting
func pollOff() Option {
	return func(o *options) { o.noPoll = true }
}

// Provider is the self adapter, one client of one daemon
type Provider struct {
	s     Settings
	api   hostv1connect.HostServiceClient
	now   func() time.Time
	sizes []provider.Size

	// kick asks the poller for a reading now
	kick      chan struct{}
	stop      context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once

	mu sync.Mutex
	// last is the newest reading that reached the daemon, nil before the first
	last *reading
	// reached is whether the newest read reached the daemon
	reached bool
}

var (
	_ provider.Provider       = (*Provider)(nil)
	_ provider.Sizer          = (*Provider)(nil)
	_ provider.LimitsReader   = (*Provider)(nil)
	_ provider.Gater          = (*Provider)(nil)
	_ provider.Admitter       = (*Provider)(nil)
	_ provider.MinPricer      = (*Provider)(nil)
	_ provider.MaxUntiler     = (*Provider)(nil)
	_ provider.HostReporter   = (*Provider)(nil)
	_ provider.GateCertPusher = (*Provider)(nil)
	_ io.Closer               = (*Provider)(nil)
)

// New checks s, builds the daemon's client and starts the Host poller, which Close stops
func New(s Settings, opts ...Option) (*Provider, error) {
	o := options{now: time.Now}
	for _, opt := range opts {
		opt(&o)
	}
	s.MaxLifetime = cmp.Or(s.MaxLifetime, defaultMaxLifetime)
	s.ReadyTimeout = cmp.Or(s.ReadyTimeout, defaultReadyTimeout)
	s.PollEvery = cmp.Or(s.PollEvery, defaultPollEvery)
	s.MaxSkew = cmp.Or(s.MaxSkew, defaultMaxSkew)
	if err := check(s); err != nil {
		return nil, fmt.Errorf("self: %w", err)
	}
	api := o.client
	if api == nil {
		if err := checkTLS(s); err != nil {
			return nil, fmt.Errorf("self: %w", err)
		}
		c, err := httpClient(s)
		if err != nil {
			return nil, fmt.Errorf("self: %w", err)
		}
		api = hostv1connect.NewHostServiceClient(c, "https://"+s.Addr,
			connect.WithReadMaxBytes(maxMessage))
	}
	p := &Provider{
		s: s, api: api, now: o.now, sizes: sortedSizes(s),
		kick: make(chan struct{}, 1), done: make(chan struct{}),
	}
	ctx, stop := context.WithCancel(context.Background())
	p.stop = stop
	if o.noPoll {
		close(p.done)
		return p, nil
	}
	go p.poll(ctx)
	return p, nil
}

// check refuses settings no price, size or route can come from
func check(s Settings) error {
	switch {
	case s.VCPUHourPriceMicros <= 0 || s.GiBHourPriceMicros <= 0:
		return errors.New("vcpu_hour_price_micros and gib_hour_price_micros must be above 0")
	case s.MinOrderMicros < 0:
		return errors.New("min_order_micros must not be negative")
	case s.MarkupBP < 0:
		return errors.New("the markup must not be negative")
	case s.MaxLifetime < 0 || s.ReadyTimeout < 0 || s.PollEvery < 0 || s.MaxSkew < 0:
		return errors.New("max_lifetime, ready_timeout, the poll interval and the skew limit " +
			"must not be negative")
	case s.GateHost == "" || strings.ContainsAny(s.GateHost, "/:@?# "):
		return fmt.Errorf("gate_host %q is not a host name", s.GateHost)
	case len(s.Sizes) == 0:
		return errors.New("no sizes")
	}
	seen := map[string]bool{}
	for _, z := range s.Sizes {
		r := z.Resources
		switch {
		case z.Name == "" || seen[z.Name]:
			return fmt.Errorf("size name %q is empty or repeated", z.Name)
		case r.VCPU < 1 || r.MemoryMiB < 1 || r.DiskGiB < 0:
			return fmt.Errorf("size %s needs a vCPU and memory", z.Name)
		case r.GPUCount != 0 || r.GPUMemoryGiB != 0 || r.GPUModel != "":
			return fmt.Errorf("size %s has a GPU", z.Name)
		}
		seen[z.Name] = true
	}
	return nil
}

// checkTLS refuses settings the mutual TLS client cannot dial with
func checkTLS(s Settings) error {
	if _, port, err := net.SplitHostPort(s.Addr); err != nil || port == "" {
		return fmt.Errorf("addr %q is not a host and port", s.Addr)
	}
	switch {
	case s.ServerName == "":
		return errors.New("server_name is empty")
	case s.CAFile == "" || s.CertFile == "" || s.KeyFile == "":
		return errors.New("the CA, client certificate and client key files must all be set")
	}
	return nil
}

// httpClient is one HTTP/2 client with the router's certificate, trusting the daemon's CA alone
func httpClient(s Settings) (*http.Client, error) {
	ca, err := os.ReadFile(s.CAFile)
	if err != nil {
		return nil, fmt.Errorf("read the daemon CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("the daemon CA file %s holds no certificate", s.CAFile)
	}
	pair, err := tls.LoadX509KeyPair(s.CertFile, s.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load the client certificate and key: %w", err)
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	return &http.Client{
		Transport: &http.Transport{
			Protocols: protocols,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: s.ServerName,
				Certificates: []tls.Certificate{pair},
			},
			DialContext:         (&net.Dialer{Timeout: dialTimeout}).DialContext,
			TLSHandshakeTimeout: dialTimeout,
			HTTP2: &http.HTTP2Config{
				SendPingTimeout: readIdleTimeout, PingTimeout: pingTimeout,
			},
		},
		CheckRedirect: provider.NoRedirect,
	}, nil
}

// sortedSizes are the sizes cheapest first, the order SizeFor tries them in
func sortedSizes(s Settings) []provider.Size {
	sizes := slices.Clone(s.Sizes)
	slices.SortStableFunc(sizes, func(a, b provider.Size) int {
		return cmp.Or(cmp.Compare(hourly(s, a), hourly(s, b)), cmp.Compare(a.Name, b.Name))
	})
	return sizes
}

// Close stops the Host poller and waits for it to end
func (p *Provider) Close() error {
	p.closeOnce.Do(func() {
		p.stop()
		<-p.done
	})
	return nil
}

// Name is self
func (p *Provider) Name() string { return providerName }

// Capabilities are fixed but MaxLifetime, which comes from the settings
func (p *Provider) Capabilities() provider.Capabilities {
	return provider.Capabilities{
		NeedsRunnerUpload: true,
		MaxLifetime:       p.s.MaxLifetime,
		Arch:              arch,
		OneSandboxPerKey:  true,
	}
}

// Sizes lists the sizes cheapest first
func (p *Provider) Sizes() []provider.Size { return slices.Clone(p.sizes) }

// SizeFor is the cheapest size that covers every field of floor, none for a GPU floor
func (p *Provider) SizeFor(floor provider.Resources) (provider.Size, bool) {
	if floor.GPUCount > 0 || floor.GPUMemoryGiB > 0 || floor.GPUModel != "" {
		return provider.Size{}, false
	}
	for _, s := range p.sizes {
		r := s.Resources
		if r.VCPU >= floor.VCPU && r.MemoryMiB >= floor.MemoryMiB && r.DiskGiB >= floor.DiskGiB {
			return s, true
		}
	}
	return provider.Size{}, false
}

// sizeNamed finds one of the settings' sizes by name
func (p *Provider) sizeNamed(name string) (provider.Size, bool) {
	for _, s := range p.sizes {
		if s.Name == name {
			return s, true
		}
	}
	return provider.Size{}, false
}

// HourlyCostMicros is the size's user price an hour with the router's markup divided out
func (p *Provider) HourlyCostMicros(size provider.Size) int64 { return hourly(p.s, size) }

func hourly(s Settings, size provider.Size) int64 {
	r := size.Resources
	return HourlyCost(r.VCPU, r.MemoryMiB, s.VCPUHourPriceMicros, s.GiBHourPriceMicros, s.MarkupBP)
}

// HourlyCost is the user's hourly price of a shape with markupBP divided out, rounded down, never 0
func HourlyCost(vcpu, memoryMiB int, vcpuPrice, gibPrice, markupBP int64) int64 {
	num := (int64(vcpu)*vcpuPrice*1024 + int64(memoryMiB)*gibPrice) * 10_000
	return max(num/(1024*(10_000+markupBP)), 1)
}

// BillingIncrement is a second
func (p *Provider) BillingIncrement() time.Duration { return time.Second }

// MinPriceMicros is min_order_micros, the least price of a start, a window or an extension
func (p *Provider) MinPriceMicros() int64 { return p.s.MinOrderMicros }
