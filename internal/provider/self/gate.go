package self

import (
	"context"
	"encoding/base64"
	"errors"

	"connectrpc.com/connect"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

const (
	// metaToken holds the route token, a key the store seals
	metaToken = "_token"
	// headerVM and headerToken are how the relay finds a VM and checks its route
	headerVM    = "Bugnet-Vm"
	headerToken = "Bugnet-Route-Token"
	// tokenBytes is the length of a route token before its base64url text
	tokenBytes = 32
)

// PrepareGate opens the relay's route to port and keeps its token as the sealed Meta _token
func (p *Provider) PrepareGate(
	ctx context.Context, ref provider.Ref, port int,
) (map[string]string, error) {
	id, err := vmID(ref)
	if err != nil {
		return nil, err
	}
	if err := provider.CheckGatePort(port); err != nil {
		return nil, err
	}
	resp, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.OpenGateResponse], error,
	) {
		return p.api.OpenGate(ctx, connect.NewRequest(&hostv1.OpenGateRequest{
			Id: id, Port: uint32(port),
		}))
	})
	if err != nil {
		return nil, err
	}
	token := resp.GetRouteToken()
	if raw, err := base64.RawURLEncoding.DecodeString(token); err != nil ||
		len(raw) != tokenBytes {
		return nil, internal(errors.New("the daemon's route token is not 32 bytes of base64url"))
	}
	return map[string]string{metaToken: token}, nil
}

// GateRoute is the relay's origin with the VM and its route token in headers, from ref alone
func (p *Provider) GateRoute(ref provider.Ref, port int) (provider.GateRoute, error) {
	id, err := vmID(ref)
	if err != nil {
		return provider.GateRoute{}, err
	}
	if err := provider.CheckGatePort(port); err != nil {
		return provider.GateRoute{}, err
	}
	token := ref.Meta[metaToken]
	if token == "" {
		return provider.GateRoute{}, provider.GateUnprepared(providerName, id, metaToken)
	}
	return provider.GateRoute{
		BaseURL: "https://" + p.s.GateHost,
		Header:  map[string]string{headerVM: id, headerToken: token},
	}, nil
}

// PushGateCertificate hands the relay its certificate chain and private key
func (p *Provider) PushGateCertificate(ctx context.Context, certPEM, keyPEM []byte) error {
	_, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.PutGateCertificateResponse], error,
	) {
		return p.api.PutGateCertificate(ctx, connect.NewRequest(
			&hostv1.PutGateCertificateRequest{CertPem: certPEM, KeyPem: keyPEM}))
	})
	return err
}
