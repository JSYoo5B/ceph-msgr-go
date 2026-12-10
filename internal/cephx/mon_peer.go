package cephx

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"io"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MON-role authorizers (protocol stage 3): what a MON presents when it
// connects to another MON or to a MGR, and what a MON accepts from another
// MON. Source: Monitor::get_authorizer in
// ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc, KeyServer::build_session_auth_info
// and _build_session_auth_info in
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc,
// cephx_build_service_ticket_blob, CephXTicketHandler::build_authorizer and
// cephx_verify_authorizer in
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc.
//
// A MON builds its own service ticket instead of asking a KeyServer for
// one: an AuthTicket named mon. (type MON, empty ID) with global ID 0,
// created now and expiring after the ticket lifetime, carrying the caps the
// consumer supplies (native: the mon. entity's caps for the target service,
// KeyServerData::get_caps), and a fresh session key of the sealing secret's
// type. Toward a MON the ticket is sealed with the shared mon. secret under
// the all-ones secret ID ((uint64_t)-1); toward a MGR with the MGR rotating
// secret the consumer supplies, under its ID. The authorizer itself is the
// ordinary one (Authorizer): version 1, global ID 0, the service, the
// ticket blob and a CephXAuthorize with a random nonce, answering the
// acceptor's challenge in its second round.
//
// The accepting side of the all-ones ID is NewMonPeerVerifier: native
// cephx_verify_authorizer resolves that ID through KeyStore::get_secret of
// the service's own entity name, which on a MON is mon.; here it resolves
// only through the consumer's mon. secret, only for service MON, and every
// other verifier keeps refusing it (RefusedGeneralSecret).

// AuthorizerTicket is what a self-built service ticket carries besides the
// sealing secret: the caps text and allow_all flag for the target service
// and the lifetime (native auth_service_ticket_ttl for a MON peer, the
// rotating secret's TTL toward a MGR).
type AuthorizerTicket struct {
	AllowAll bool
	Caps     string
	TTL      time.Duration
}

// ErrMonPeerSecret reports a MON-role authorizer secret that cannot seal a
// ticket.
var ErrMonPeerSecret = errors.New("cephx: invalid MON-role authorizer secret")

// MonName is the shared entity name every MON presents in its own tickets.
var MonName = ceph.EntityName{Type: ceph.EntityTypeMon}

// NewMonPeerAuthorizer builds the authorizer a MON presents to another MON:
// a ticket for service MON sealed with monSecret under the all-ones secret
// ID.
func NewMonPeerAuthorizer(monSecret Key, ticket AuthorizerTicket) (*Authorizer, error) {
	return newSelfAuthorizer(rand.Reader, time.Now(), ceph.EntityTypeMon, monSecret, allOnesSecretID, ticket)
}

// NewMonMgrAuthorizer builds the authorizer a MON's MgrClient presents to a
// MGR: a ticket for service MGR sealed with the MGR rotating secret of
// secretID.
func NewMonMgrAuthorizer(secretID uint64, mgrSecret Key, ticket AuthorizerTicket) (*Authorizer, error) {
	if secretID == allOnesSecretID {
		return nil, ErrMonPeerSecret
	}
	return newSelfAuthorizer(rand.Reader, time.Now(), ceph.EntityTypeMgr, mgrSecret, secretID, ticket)
}

func newSelfAuthorizer(random io.Reader, now time.Time, service uint32, secret Key, secretID uint64, ticket AuthorizerTicket) (*Authorizer, error) {
	if secret.kind != AES && secret.kind != AES256K {
		return nil, ErrMonPeerSecret
	}
	if ticket.TTL <= 0 {
		return nil, ErrTicketIssue
	}
	// _build_session_auth_info: the session key takes the lower of the
	// requested type (the sealing secret's, here) and the service secret's.
	sessionKey, err := generateKey(random, secret.kind)
	if err != nil {
		return nil, err
	}
	issued := issuedTicket{Name: MonName, Created: now, Expires: now.Add(ticket.TTL), AllowAll: ticket.AllowAll, Caps: ticket.Caps}
	blob, err := sealTicketBlob(random, secret, secretID, issued, sessionKey)
	if err != nil {
		return nil, err
	}
	d := wire.NewDecoder(blob)
	d.U8()
	d.U64()
	opaque := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, err
	}
	var p [8]byte
	if _, err := io.ReadFull(random, p[:]); err != nil {
		return nil, err
	}
	nonce := binary.LittleEndian.Uint64(p[:])
	t := Ticket{Key: sessionKey, SecretID: secretID, Blob: opaque, Expires: issued.Expires}
	e := wire.Encoder{}
	e.U8(1)
	e.U64(0)
	e.U32(service)
	t.encode(&e)
	return &Authorizer{ticket: t, base: e.Data, nonce: nonce, random: random}, nil
}

// MonSecretLookup returns the consumer's current mon. secret, or false.
type MonSecretLookup func() (Key, bool)

// NewMonPeerVerifier verifies the authorizer of a MON peer: service MON,
// the all-ones secret ID, the ticket sealed with the consumer's mon. secret.
// Any other secret ID is refused as unknown; nothing else is looked up.
func NewMonPeerVerifier(monSecret MonSecretLookup, secure bool) *ServiceVerifier {
	v := NewServiceVerifier(ceph.EntityTypeMon, func(uint64) (Key, bool) { return Key{}, false }, secure)
	v.general = monSecret
	return v
}
