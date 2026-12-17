package messenger

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// CephX as the authentication plugin of the engine's own tests. The product
// adapters are in internal/policy, which imports this package and so cannot
// be imported by its in-package tests; these test doubles stand in for them.

// errnoEACCES is the AUTH_BAD_METHOD code of a refused authorizer.
const errnoEACCES int32 = -13

// testVerifier adapts a CephX verifier (cephx.ServiceVerifier) to Verifier:
// a refused authorizer is an AuthRefusal with -EACCES.
type testVerifier struct {
	server interface {
		Verify([]byte) ([]byte, bool, error)
		Ticket() (cephx.PeerTicket, bool)
		SessionKey() cephx.Key
		ConnectionSecret() []byte
	}
}

func (v testVerifier) Method() uint32 { return ceph.AuthMethodCephX }
func (v testVerifier) Verify(p []byte) ([]byte, bool, error) {
	reply, done, err := v.server.Verify(p)
	var refusal *cephx.AuthorizerError
	if errors.As(err, &refusal) {
		return reply, done, &AuthRefusal{Code: errnoEACCES, Err: err}
	}
	return reply, done, err
}
func (v testVerifier) Peer() PeerAuth {
	t, _ := v.server.Ticket()
	return ticketAuth(t)
}
func (v testVerifier) SessionKey() SessionKey   { return v.server.SessionKey() }
func (v testVerifier) ConnectionSecret() []byte { return v.server.ConnectionSecret() }

// serviceVerifier verifies service authorizers for service with keys.
func serviceVerifier(service uint32, keys cephx.ServiceKeyLookup) func(uint8, ConnectionMode) Verifier {
	return func(_ uint8, mode ConnectionMode) Verifier {
		return testVerifier{cephx.NewServiceVerifier(service, keys, cephx.ServiceOptions{Secure: mode == SecureMode})}
	}
}

// monPeerVerifier verifies MON-peer authorizers against the mon. secret.
func monPeerVerifier(secret cephx.MonSecretLookup) func(uint8, ConnectionMode) Verifier {
	return func(_ uint8, mode ConnectionMode) Verifier {
		return testVerifier{cephx.NewMonPeerVerifier(secret, mode == SecureMode)}
	}
}

// ticketAuth is the PeerAuth of a verified ticket.
func ticketAuth(t cephx.PeerTicket) PeerAuth {
	return PeerAuth{Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}, GlobalID: t.GlobalID, Credentials: t}
}

// ticketOf is the ticket an accepted peer authenticated with.
func ticketOf(auth PeerAuth) cephx.PeerTicket {
	t, _ := auth.Credentials.(cephx.PeerTicket)
	return t
}

// bindTicket is the identity check of the engine's accept tests: the
// ticket names the HELLO entity type, and an OSD's CLIENT_IDENT numeric
// name is its ticket's decimal osd.<id>; no other peer type is bound.
func bindTicket(p AcceptedPeer) error {
	t := ticketOf(p.Auth)
	if t.EntityType != uint32(p.PeerType) {
		return fmt.Errorf("%w: ticket entity type %d, HELLO %d", ErrPeerIdentity, t.EntityType, p.PeerType)
	}
	switch p.PeerType {
	case uint8(ceph.EntityTypeOSD):
		if strconv.FormatUint(p.PeerID, 10) != t.EntityID {
			return fmt.Errorf("%w: ticket osd.%s, identification %d", ErrPeerIdentity, t.EntityID, p.PeerID)
		}
	default:
		return fmt.Errorf("%w: entity type %d has no identity binding", ErrPeerIdentity, p.PeerType)
	}
	return nil
}
