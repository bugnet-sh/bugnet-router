package providers

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/valkey-io/valkey-go"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/traced"
	"github.com/bugnet-sh/bugnet-router/internal/telemetry"
)

// Unlisted builds, once each, the providers the settings leave out of providers, for the sweeps
type Unlisted struct {
	cfg config.Config
	vk  valkey.Client
	tel *telemetry.Telemetry

	mu     sync.Mutex
	built  map[string]provider.Provider
	failed map[string]error
	closed bool
}

// NewUnlisted builds nothing until Get asks for a provider
func NewUnlisted(cfg config.Config, vk valkey.Client, tel *telemetry.Telemetry) *Unlisted {
	return &Unlisted{
		cfg: cfg, vk: vk, tel: tel,
		built: map[string]provider.Provider{}, failed: map[string]error{},
	}
}

// Get returns the adapter of name built from the settings, the same answer every time until Close
func (u *Unlisted) Get(name string) (provider.Provider, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	// Close closed what it built, so neither a closed adapter nor a new one goes out after it
	if u.closed {
		return nil, errors.New("providers: the unlisted providers are closed")
	}
	if p, ok := u.built[name]; ok {
		return p, nil
	}
	if err, ok := u.failed[name]; ok {
		return nil, err
	}
	p, err := u.build(name)
	if err != nil {
		u.failed[name] = err
		return nil, err
	}
	u.built[name] = p
	return p, nil
}

// build makes name's adapter, refusing a listed one, which the registry already holds
func (u *Unlisted) build(name string) (provider.Provider, error) {
	if slices.Contains(u.cfg.Providers, name) {
		return nil, fmt.Errorf("providers: %s is in providers, so the registry holds it", name)
	}
	p, err := build(u.cfg, name, u.vk, options{sweepOnly: true})
	if err != nil {
		return nil, fmt.Errorf("providers: %w", err)
	}
	if u.tel.Enabled() {
		p = traced.Wrap(p, u.tel.Tracer("bugnet-router/provider"), u.tel.SandboxHash)
	}
	return p, nil
}

// Close closes every adapter Get built, and Get builds none after it
func (u *Unlisted) Close() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.closed = true
	closeAll(slices.Collect(maps.Values(u.built)))
	return nil
}
