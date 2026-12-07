package provider_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"

	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/provider/self"
	"github.com/bugnet-sh/bugnet-router/internal/testenv"
)

func TestRegistryRefusesSelfPreviewWithoutGater(t *testing.T) {
	f := provider.Features{Preview: []string{"self"}}
	reg, err := provider.NewRegistry([]provider.Provider{reporting{newNamed(t, "self")}}, f)
	if want := "self is listed for previews but has no gate route"; reg != nil || err == nil ||
		!strings.Contains(err.Error(), want) {
		t.Fatalf("a stand-in without a gate route gave %v, %v, want an error with %q", reg, err,
			want)
	}

	// The adapter itself has a gate route, so previews.providers may list it
	api := hostv1connect.NewHostServiceClient(http.DefaultClient, "http://"+testenv.ClosedAddr(t))
	p, err := self.New(self.Settings{
		GateHost: "h1.hosts.test", VCPUHourPriceMicros: 900, GiBHourPriceMicros: 700,
		Sizes: []provider.Size{{Name: "2x2", Resources: provider.Resources{
			VCPU: 2, MemoryMiB: 2048, DiskGiB: 10}}},
	}, self.WithClient(api))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	reg, err = provider.NewRegistry([]provider.Provider{p}, f)
	if err != nil || !reg.Capabilities(p).Preview {
		t.Fatalf("the self adapter in previews.providers gave %v", err)
	}
}
