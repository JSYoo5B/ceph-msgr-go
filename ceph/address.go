package ceph

import "net/netip"

// Address types in entity_addr_t (msg/msg_types.h).
const (
	// AddressLegacy identifies an msgr1 address in a peer's address vector.
	AddressLegacy uint32 = 1
	// AddressMsgr2 identifies an msgr2 endpoint.
	AddressMsgr2 uint32 = 2
)

// Address uses the protocol's Linux address-family numbers and byte layout,
// never the host OS's sockaddr representation.
type Address struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}
