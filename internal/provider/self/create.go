package self

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
)

const (
	// labelDeployment is the label the router puts its deployment id in, the daemon's deployment
	labelDeployment = "bugnet_deployment"
	// endCreateFailed is the end reason of a VM whose create the core tore down
	endCreateFailed = "create_failed"
	// waitPause spaces WaitVM calls that answer before the VM runs
	waitPause = 250 * time.Millisecond
	// listPage is how many VMs one ListVMs page asks for
	listPage = 500
	// maxListPages bounds one ListOwned walk against a daemon whose pages never end
	maxListPages = 1000
)

// vmID is the daemon's id of the VM ref names
func vmID(ref provider.Ref) (string, error) {
	if ref.ID == "" {
		return "", invalid(errors.New("the ref names no VM"))
	}
	return ref.ID, nil
}

// Create restores a VM of req.Size under the request's key and returns once its agent answers
func (p *Provider) Create(ctx context.Context, req provider.CreateRequest) (provider.Ref, error) {
	version := cmp.Or(req.Image, p.s.ImageVersion)
	deployment := req.Labels[labelDeployment]
	_, known := p.sizeNamed(req.Size.Name)
	switch {
	case version == "":
		return provider.Ref{}, unmadeInvalid(errors.New("no image version to create from"))
	case deployment == "":
		return provider.Ref{}, unmadeInvalid(fmt.Errorf("no %s label", labelDeployment))
	case req.IdempotencyKey == "":
		return provider.Ref{}, unmadeInvalid(errors.New("no idempotency key"))
	case !known:
		return provider.Ref{}, unmadeInvalid(fmt.Errorf("no size %q", req.Size.Name))
	case req.Builder:
		return provider.Ref{}, unmadeInvalid(errors.New("self builds no images from sandboxes"))
	}
	msg := &hostv1.CreateVMRequest{
		Key: req.IdempotencyKey, Deployment: deployment, Size: req.Size.Name,
		Labels: req.Labels, Lifetime: durationpb.New(req.Lifetime), ImageVersion: version,
		Egress: egressOf(req.Egress),
	}
	// The daemon answers once the agent answers, which ReadyTimeout bounds
	cctx, cancel := context.WithTimeout(ctx, p.s.ReadyTimeout)
	defer cancel()
	resp, err := call(cctx, makesVM, func(ctx context.Context) (
		*connect.Response[hostv1.CreateVMResponse], error,
	) {
		return p.api.CreateVM(ctx, connect.NewRequest(msg))
	})
	p.poke()
	if err != nil {
		return provider.Ref{}, err
	}
	vm := resp.GetVm()
	switch {
	case vm.GetId() == "":
		return provider.Ref{}, internal(errors.New("the daemon answered the create with no VM id"))
	case vm.GetState() == hostv1.VMState_VM_STATE_GONE && vm.GetEndReason() == endCreateFailed:
		// A repeat of a create the core tore down answers its tombstone, which made nothing
		return provider.Ref{}, &provider.Error{
			Code: provider.CodeInternal, CanFailOver: true, Unmade: true,
			Err: fmt.Errorf("self VM %s ended %s", vm.GetId(), endCreateFailed),
		}
	}
	return provider.Ref{Provider: providerName, ID: vm.GetId()}, nil
}

// egressOf is a restricted package's allowance as the daemon takes it, nil leaving egress open
func egressOf(e *provider.EgressAllow) *hostv1.EgressAllow {
	if e == nil {
		return nil
	}
	out := &hostv1.EgressAllow{Hosts: e.Hosts}
	for _, a := range e.Proxy {
		out.Proxy = append(out.Proxy, a.String())
	}
	return out
}

// WaitReady waits until the VM runs, not_found once it is gone
func (p *Provider) WaitReady(ctx context.Context, ref provider.Ref) error {
	id, err := vmID(ref)
	if err != nil {
		return err
	}
	for {
		resp, err := call(ctx, noEffect, func(ctx context.Context) (
			*connect.Response[hostv1.WaitVMResponse], error,
		) {
			return p.api.WaitVM(ctx, connect.NewRequest(&hostv1.WaitVMRequest{Id: id}))
		})
		if err != nil {
			return err
		}
		switch resp.GetVm().GetState() {
		case hostv1.VMState_VM_STATE_RUNNING:
			return nil
		case hostv1.VMState_VM_STATE_GONE:
			return &provider.Error{Code: provider.CodeNotFound,
				Err: fmt.Errorf("self VM %s is gone", id)}
		}
		t := time.NewTimer(waitPause)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// SetLifetime moves the time the daemon ends the VM, an absolute time on the server's clock
func (p *Provider) SetLifetime(ctx context.Context, ref provider.Ref, until time.Time) error {
	id, err := vmID(ref)
	if err != nil {
		return err
	}
	_, err = call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.SetLifetimeResponse], error,
	) {
		return p.api.SetLifetime(ctx, connect.NewRequest(&hostv1.SetLifetimeRequest{
			Id: id, Until: timestamppb.New(until),
		}))
	})
	return err
}

// Destroy ends the VM as destroyed and returns nil when it is already gone
func (p *Provider) Destroy(ctx context.Context, ref provider.Ref) error {
	id, err := vmID(ref)
	if err != nil {
		return err
	}
	_, err = call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.DestroyVMResponse], error,
	) {
		return p.api.DestroyVM(ctx, connect.NewRequest(&hostv1.DestroyVMRequest{Id: id}))
	})
	p.poke()
	if isNotFound(err) {
		return nil
	}
	return err
}

// Inspect reads the VM, StateGone with a nil error once the daemon keeps no record of it
func (p *Provider) Inspect(ctx context.Context, ref provider.Ref) (provider.Status, error) {
	id, err := vmID(ref)
	if err != nil {
		return provider.Status{}, err
	}
	resp, err := call(ctx, noEffect, func(ctx context.Context) (
		*connect.Response[hostv1.GetVMResponse], error,
	) {
		return p.api.GetVM(ctx, connect.NewRequest(&hostv1.GetVMRequest{Id: id}))
	})
	if isNotFound(err) {
		return provider.Status{State: provider.StateGone}, nil
	}
	if err != nil {
		return provider.Status{}, err
	}
	vm := resp.GetVm()
	state, ok := stateOf(vm.GetState())
	if !ok {
		return provider.Status{}, internal(fmt.Errorf("self VM %s reads state %d", id,
			vm.GetState()))
	}
	st := provider.Status{State: state, ExpiresAt: timeOf(vm.GetExpiresAt())}
	if state == provider.StateGone {
		st.KillReason, st.Since = vm.GetEndReason(), timeOf(vm.GetEndedAt())
	}
	return st, nil
}

// stateOf maps the daemon's VM state, false for one it never sends
func stateOf(s hostv1.VMState) (provider.State, bool) {
	switch s {
	case hostv1.VMState_VM_STATE_CREATING:
		return provider.StateStarting, true
	case hostv1.VMState_VM_STATE_RUNNING:
		return provider.StateRunning, true
	case hostv1.VMState_VM_STATE_DEGRADED:
		return provider.StateDegraded, true
	case hostv1.VMState_VM_STATE_GONE:
		return provider.StateGone, true
	}
	return "", false
}

// timeOf is t as a time, zero when unset
func timeOf(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// ListOwned lists the live VMs carrying every label, a cut listing returning what it read
func (p *Provider) ListOwned(
	ctx context.Context, labels map[string]string,
) ([]provider.Summary, error) {
	var out []provider.Summary
	token := ""
	for range maxListPages {
		resp, err := call(ctx, noEffect, func(ctx context.Context) (
			*connect.Response[hostv1.ListVMsResponse], error,
		) {
			return p.api.ListVMs(ctx, connect.NewRequest(&hostv1.ListVMsRequest{
				Selector: labels, PageToken: token, PageSize: listPage,
			}))
		})
		if err != nil {
			return out, err
		}
		for _, vm := range resp.GetVms() {
			state, _ := stateOf(vm.GetState())
			if state == provider.StateGone || vm.GetId() == "" {
				continue
			}
			out = append(out, provider.Summary{
				Ref:    provider.Ref{Provider: providerName, ID: vm.GetId()},
				Labels: maps.Clone(vm.GetLabels()), CreatedAt: timeOf(vm.GetCreatedAt()),
				State: state, ExpiresAt: timeOf(vm.GetExpiresAt()),
			})
		}
		next := resp.GetNextPageToken()
		if next == "" {
			return out, nil
		}
		if next == token {
			return out, internal(errors.New("the daemon repeated a listing page token"))
		}
		token = next
	}
	return out, internal(fmt.Errorf("the daemon listed more than %d pages", maxListPages))
}
