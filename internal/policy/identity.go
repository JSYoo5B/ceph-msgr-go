package policy

import (
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSDIdentityPolicy determines whether to bind a presented OSD ID.
type OSDIdentityPolicy bool

const (
	BindOSD   OSDIdentityPolicy = false
	ReportOSD OSDIdentityPolicy = true
)

// CheckIdentity is the AcceptPolicy.CheckIdentity of a daemon's
// stateless acceptor: it binds the HELLO entity type, the authenticated
// ticket and the CLIENT_IDENT numeric name to one entity. The ticket must
// name the HELLO entity type; an OSD's numeric name is its ID (the ticket's
// osd.<id>), a client's or a MGR's its global ID (a native client names
// itself client.<global ID> once authenticated, and a native MGR's
// messenger MGR(<global ID>), MgrStandby::init). A MON authenticates as mon. with global ID zero. A named
// MDS has a nonzero global ID but can start as MDS(-1). Neither
// ticket authenticates the number supplied by CLIENT_IDENT. With reportOSD an OSD's numeric name is reported, not bound
// (IdentityBound): a stock OSD takes a heartbeat peer's ID from the
// unauthenticated CLIENT_IDENT ID (OSD::handle_osd_ping), and an OSD-role
// consumer decides what a mismatch means; the HELLO type and the ticket's
// entity type must still agree.
func CheckIdentity(reportOSD OSDIdentityPolicy) func(messenger.AcceptedPeer) error {
	return func(p messenger.AcceptedPeer) error {
		t := PeerTicket(p.Auth)
		if t.EntityType != uint32(p.PeerType) {
			return fmt.Errorf("%w: ticket entity type %d, HELLO %d", messenger.ErrPeerIdentity, t.EntityType, p.PeerType)
		}
		switch p.PeerType {
		case uint8(ceph.EntityTypeMon):
			if t.EntityID != "" || t.GlobalID != 0 {
				return fmt.Errorf("%w: expected mon. with global ID zero", messenger.ErrPeerIdentity)
			}
		case uint8(ceph.EntityTypeMDS):
			if t.EntityID == "" || t.GlobalID == 0 {
				return fmt.Errorf("%w: expected named MDS with nonzero global ID", messenger.ErrPeerIdentity)
			}
		case uint8(ceph.EntityTypeOSD):
			id, ok := osdTicketID(t.EntityID)
			if !ok {
				return fmt.Errorf("%w: ticket osd.%s is not an OSD ID", messenger.ErrPeerIdentity, t.EntityID)
			}
			if id != p.PeerID && !reportOSD {
				return fmt.Errorf("%w: ticket osd.%s, identification %d", messenger.ErrPeerIdentity, t.EntityID, p.PeerID)
			}
		case uint8(ceph.EntityTypeClient), uint8(ceph.EntityTypeMgr):
			if p.PeerID != t.GlobalID {
				return fmt.Errorf("%w: ticket global ID %d, identification %d", messenger.ErrPeerIdentity, t.GlobalID, p.PeerID)
			}
		default:
			return fmt.Errorf("%w: entity type %d has no identity binding", messenger.ErrPeerIdentity, p.PeerType)
		}
		return nil
	}
}

// IdentityBound reports that an accepted peer's CLIENT_IDENT numeric name
// names its ticket's entity under CheckIdentity: an OSD's name is its
// ticket's osd.<id>, a client's or a MGR's its ticket's global ID. It is
// false for MON and MDS and for an OSD mismatch allowed by ReportOSD.
func IdentityBound(p messenger.AcceptedPeer) bool {
	t := PeerTicket(p.Auth)
	if t.EntityType != uint32(p.PeerType) {
		return false
	}
	switch p.PeerType {
	case uint8(ceph.EntityTypeOSD):
		id, ok := osdTicketID(t.EntityID)
		return ok && id == p.PeerID
	case uint8(ceph.EntityTypeClient), uint8(ceph.EntityTypeMgr):
		return p.PeerID == t.GlobalID
	}
	return false
}

// osdTicketID parses the canonical decimal OSD ID of a ticket's entity ID.
func osdTicketID(entityID string) (uint64, bool) {
	id, err := strconv.ParseUint(entityID, 10, 32)
	return id, err == nil && strconv.FormatUint(id, 10) == entityID
}
