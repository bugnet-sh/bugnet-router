package core

import (
	"google.golang.org/protobuf/proto"

	hostv1 "github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1"
	"github.com/bugnet-sh/bugnet-proto/gen/go/bugnet/host/v1/hostv1connect"
)

// right is who may make a call
type right int

const (
	// anyIdentity lets every identity make the call on its own VMs
	anyIdentity right = iota + 1
	// productionOnly lets the production router alone make the call
	productionOnly
)

// rights holds every HostService call, any other procedure is refused
var rights = map[string]right{
	hostv1connect.HostServiceCreateVMProcedure:           anyIdentity,
	hostv1connect.HostServiceWaitVMProcedure:             anyIdentity,
	hostv1connect.HostServiceGetVMProcedure:              anyIdentity,
	hostv1connect.HostServiceListVMsProcedure:            anyIdentity,
	hostv1connect.HostServiceDestroyVMProcedure:          anyIdentity,
	hostv1connect.HostServiceSetLifetimeProcedure:        anyIdentity,
	hostv1connect.HostServiceOpenGateProcedure:           anyIdentity,
	hostv1connect.HostServiceExecProcedure:               anyIdentity,
	hostv1connect.HostServiceReadFileProcedure:           anyIdentity,
	hostv1connect.HostServiceWriteFileProcedure:          anyIdentity,
	hostv1connect.HostServiceListFilesProcedure:          anyIdentity,
	hostv1connect.HostServiceStatFileProcedure:           anyIdentity,
	hostv1connect.HostServiceOpenReaderProcedure:         anyIdentity,
	hostv1connect.HostServiceOpenWriterProcedure:         anyIdentity,
	hostv1connect.HostServiceHostProcedure:               anyIdentity,
	hostv1connect.HostServicePutGateCertificateProcedure: productionOnly,
}

// Allowed reports whether c may make the call a Connect procedure path names
func Allowed(c Caller, procedure string) bool {
	r, ok := rights[procedure]
	switch {
	case !ok || c.Identity.Name == "":
		return false
	case r == productionOnly:
		return c.Production()
	}
	return true
}

// scopeHost copies h, leaving a caller without host-wide rights its own count and no problems
func scopeHost(c Caller, h *hostv1.HostResponse, own uint32) *hostv1.HostResponse {
	out := proto.CloneOf(h)
	if c.Production() {
		return out
	}
	out.Active = own
	out.Problems = nil
	out.CordonReason = ""
	return out
}
