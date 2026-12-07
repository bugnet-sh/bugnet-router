// Package routes is what the core tells the gate relay about a VM's gate (spec 5.2)
// The relay reads routes over a socket only it and root may open, each with a token's hash alone
package routes

import "net/netip"

// Route takes the relay to one VM's gate through its slot's DNAT, while its token hash matches
type Route struct {
	// ID is the VM the route reaches
	ID string `json:"id"`
	// Slot is the VM's slot number, whose netns end Addr is
	Slot int `json:"slot"`
	// Addr is G(N), which the slot DNATs to the guest's gate port
	Addr netip.Addr `json:"addr"`
	// Port is the port the guest's gate listens on
	Port int `json:"port"`
	// TokenHash is the lowercase hex SHA-256 of the decoded 32-byte route token (S25)
	TokenHash string `json:"token_hash"`
	// Paused says the VM's vCPUs were paused when the route was read, which the lookup leaves so
	Paused bool `json:"paused,omitempty"`
}
