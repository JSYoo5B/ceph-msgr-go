package ceph

import "net/netip"

// Address uses the protocol's Linux address-family numbers and byte layout,
// never the host OS's sockaddr representation.
type Address struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}
