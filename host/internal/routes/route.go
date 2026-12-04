// Package routes is what the core tells the gate relay about a VM's gate (spec 5.2)
// The relay reads routes over a read-only socket and never learns a token, only its hash
package routes

import "net/netip"

// Route takes the relay to one VM's gate through its slot's DNAT, while its token hash matches
type Route struct {
	// ID is the VM the route reaches
	ID string
	// Slot is the VM's slot number, whose netns end Addr is
	Slot int
	// Addr is G(N), which the slot DNATs to the guest's gate port
	Addr netip.Addr
	// Port is the port the guest's gate listens on
	Port int
	// TokenHash is the lowercase hex SHA-256 of the decoded 32-byte route token (S25)
	TokenHash string
}
