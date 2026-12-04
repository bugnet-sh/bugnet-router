// Package core is the bugnet-host core, its HostService over mutual TLS and the VMs behind it
// Each call is known by a pinned client certificate and its source address (spec 7.4)
package core

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// The production router's identity and deployment, the one caller with host-wide rights (7.4)
const (
	SelfClient     = "self-client"
	MainDeployment = "main"
)

// Caller is who makes a call, its identity, its address, and Local for the root socket
type Caller struct {
	Identity hostcfg.Identity
	Source   netip.Addr
	Local    bool
}

// Production reports the production router calling from its own address over TCP
func (c Caller) Production() bool {
	if c.Local || c.Identity.Name != SelfClient || c.Identity.Deployment != MainDeployment {
		return false
	}
	from, err := netip.ParseAddr(c.Identity.From)
	return err == nil && from == c.Source
}

// DevSources answers whether an address holds a live dev_sources entry at now
type DevSources interface {
	Live(a netip.Addr, now time.Time) bool
}

// PinOf is the lowercase hex SHA-256 of a certificate's DER, the form host.toml pins
func PinOf(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}

// CallerOf finds the identity that pins a verified client certificate and checks its source
func CallerOf(state *tls.ConnectionState, remote netip.Addr, cfg hostcfg.Config,
	devSources DevSources) (Caller, error) {
	return callerAt(state, remote, cfg, devSources, time.Now())
}

func callerAt(state *tls.ConnectionState, remote netip.Addr, cfg hostcfg.Config,
	devSources DevSources, now time.Time) (Caller, error) {
	if state == nil || !state.HandshakeComplete || len(state.PeerCertificates) == 0 ||
		len(state.VerifiedChains) == 0 {
		return Caller{}, errors.New("no verified client certificate")
	}
	if state.Version != tls.VersionTLS13 {
		return Caller{}, errors.New("the connection is not TLS 1.3")
	}
	id, err := pinned(cfg, state.PeerCertificates[0])
	if err != nil {
		return Caller{}, err
	}
	remote = remote.Unmap()
	switch id.From {
	case hostcfg.FromLocal:
		return Caller{}, fmt.Errorf("%s calls over the root socket alone", id.Name)
	case hostcfg.FromDevSources:
		if devSources == nil || !remote.IsValid() || !devSources.Live(remote, now) {
			return Caller{}, fmt.Errorf("%s has no live dev_sources entry for %s", id.Name,
				remote)
		}
	default:
		from, err := netip.ParseAddr(id.From)
		if err != nil || from != remote {
			return Caller{}, fmt.Errorf("%s may not call from %s", id.Name, remote)
		}
	}
	return Caller{Identity: id, Source: remote}, nil
}

// pinned finds the one identity that pins cert, an empty pin matching no certificate
func pinned(cfg hostcfg.Config, cert *x509.Certificate) (hostcfg.Identity, error) {
	pin := PinOf(cert)
	var found []hostcfg.Identity
	for _, id := range cfg.Identities {
		if id.CertSHA256 != "" && id.CertSHA256 == pin {
			found = append(found, id)
		}
	}
	switch len(found) {
	case 0:
		return hostcfg.Identity{}, errors.New("the client certificate is not pinned")
	case 1:
		return found[0], nil
	}
	return hostcfg.Identity{}, errors.New("the client certificate is pinned more than once")
}

// LabCaller is the identity bound to the root socket, which bugnet-hostctl lab acts as
func LabCaller(cfg hostcfg.Config) (Caller, bool) {
	for _, id := range cfg.Identities {
		if id.From == hostcfg.FromLocal {
			return Caller{Identity: id, Local: true}, true
		}
	}
	return Caller{}, false
}
