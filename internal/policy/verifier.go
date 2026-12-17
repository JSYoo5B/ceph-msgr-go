package policy

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// errnoEACCES is the code an accepting daemon sends with AUTH_BAD_METHOD
// for a refused authorizer.
const errnoEACCES int32 = -13

// cephxServer is the accepting side of one CephX exchange: a service
// authorizer (cephx.ServiceVerifier, also the MON-peer one) or the
// AUTH_MODE_MON exchange (cephx.MonAuthServer).
type cephxServer interface {
	Verify([]byte) ([]byte, bool, error)
	Ticket() (cephx.PeerTicket, bool)
	SessionKey() cephx.Key
	ConnectionSecret() []byte
}

// cephxVerifier is a cephxServer as a messenger.Verifier. A refused
// authorizer is answered with -EACCES and a refused AUTH_MODE_MON request
// with its native code; the refusal's error is the cephx one
// (*cephx.AuthorizerError, *cephx.MonAuthError).
type cephxVerifier struct{ server cephxServer }

func (v cephxVerifier) Method() uint32 { return ceph.AuthMethodCephX }

func (v cephxVerifier) Verify(payload []byte) ([]byte, bool, error) {
	reply, done, err := v.server.Verify(payload)
	if err != nil {
		var authorizer *cephx.AuthorizerError
		var mon *cephx.MonAuthError
		switch {
		case errors.As(err, &authorizer):
			return reply, done, &messenger.AuthRefusal{Code: errnoEACCES, Err: err}
		case errors.As(err, &mon):
			return reply, done, &messenger.AuthRefusal{Code: mon.Code, Err: err}
		}
	}
	return reply, done, err
}

// Peer is the verified ticket: its entity, its global ID and the ticket
// itself as the credentials.
func (v cephxVerifier) Peer() messenger.PeerAuth {
	t, _ := v.server.Ticket()
	return TicketAuth(t)
}

func (v cephxVerifier) SessionKey() messenger.SessionKey { return signingKey(v.server.SessionKey()) }
func (v cephxVerifier) ConnectionSecret() []byte         { return v.server.ConnectionSecret() }

// ServiceVerifier is the AcceptPolicy.Verifier of a daemon accepting CephX
// service authorizers for service (its own entity type), with keys its
// exact-ID rotating secret lookup.
func ServiceVerifier(service uint32, keys cephx.ServiceKeyLookup) func(uint8, messenger.ConnectionMode) messenger.Verifier {
	return func(_ uint8, mode messenger.ConnectionMode) messenger.Verifier {
		return cephxVerifier{cephx.NewServiceVerifier(service, keys, cephx.ServiceOptions{Secure: mode == messenger.SecureMode})}
	}
}

// MonVerifier is the AcceptPolicy.Verifier of an accepting MON: a MON
// peer's authorizer is verified against monSecret under the all-ones secret
// ID (cephx.NewMonPeerVerifier), and every other peer type runs the
// AUTH_MODE_MON exchange against keys (cephx.NewMonAuthServer;
// insecureReclaim is native auth_allow_insecure_global_id_reclaim). A
// refused exchange is answered with AUTH_BAD_METHOD carrying the native
// code: -EACCES for an authorizer, the MonAuthError code (-EACCES,
// -EOPNOTSUPP, -EBUSY and the request codes) otherwise. MonAuthServer
// returns the AUTH_MODE_MON server of an accepted peer.
func MonVerifier(monSecret cephx.MonSecretLookup, keys cephx.MonKeyServer, insecureReclaim bool) func(uint8, messenger.ConnectionMode) messenger.Verifier {
	return func(peerType uint8, mode messenger.ConnectionMode) messenger.Verifier {
		secure := mode == messenger.SecureMode
		if peerType == uint8(ceph.EntityTypeMon) {
			return cephxVerifier{cephx.NewMonPeerVerifier(monSecret, secure)}
		}
		return cephxVerifier{cephx.NewMonAuthServer(keys, cephx.MonAuthOptions{Secure: secure, InsecureReclaim: insecureReclaim})}
	}
}

// TicketAuth is what a CephX verifier reports for a verified ticket: its
// entity, its global ID and the ticket itself as the credentials.
func TicketAuth(t cephx.PeerTicket) messenger.PeerAuth {
	return messenger.PeerAuth{Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}, GlobalID: t.GlobalID, Credentials: t}
}

// PeerTicket is the CephX ticket an accepted peer authenticated with
// (PeerAuth.Credentials of a CephX verifier), or the zero ticket: a peer
// authenticated otherwise, or the dialed side of a session.
func PeerTicket(auth messenger.PeerAuth) cephx.PeerTicket {
	t, _ := auth.Credentials.(cephx.PeerTicket)
	return t
}

// MonAuthServer is the AUTH_MODE_MON server that authenticated an accepted
// peer (MonVerifier), kept for the session's in-session CephX requests;
// nil for a peer authenticated by an authorizer.
func MonAuthServer(peer messenger.AcceptedPeer) *cephx.MonAuthServer {
	v, ok := peer.Verifier.(cephxVerifier)
	if !ok {
		return nil
	}
	server, _ := v.server.(*cephx.MonAuthServer)
	return server
}

func signingKey(k cephx.Key) messenger.SessionKey {
	if k.Type() != cephx.AES && k.Type() != cephx.AES256K {
		return nil
	}
	return k
}
