package policy

import (
	"errors"
	"net"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// sessionFlagLossy is CEPH_MSG_CONNECT_LOSSY in SERVER_IDENT.
const sessionFlagLossy uint64 = 1

// fixtureAuth authenticates with the fixed AUTH_DONE of a scripted peer.
type fixtureAuth struct{ messengertest.FixtureAuth }

func fixtureAuthData() fixtureAuth { return fixtureAuth{messengertest.FixtureAuthData()} }

func (a fixtureAuth) Method() uint32              { return ceph.AuthMethodCephX }
func (a fixtureAuth) Initial() ([]byte, error)    { return []byte{10}, nil }
func (a fixtureAuth) More([]byte) ([]byte, error) { return nil, errors.New("unexpected challenge") }
func (a fixtureAuth) Done(uint64, []byte, bool) (messenger.SessionKey, []byte, error) {
	return a.Key, a.Secret, nil
}

// handshakePeer runs messengertest.Peer answering with the base Features
// unless the test selects the SERVER_IDENT masks.
func handshakePeer(conn net.Conn, a fixtureAuth, cfg messengertest.PeerConfig) error {
	if cfg.ServerSupported == 0 {
		cfg.ServerSupported = Features
	}
	if cfg.ServerRequired == 0 {
		cfg.ServerRequired = messenger.RequiredFeatures
	}
	return messengertest.Peer(conn, a.FixtureAuth, cfg)
}

func freshMDSPeerDefaults() messengertest.FreshMDSPeerConfig {
	return messengertest.FreshMDSPeerConfig{Role: 2, Cookie: 17, Supported: Features, Required: messenger.RequiredFeatures,
		ClientSupported: Features, ClientRequired: messenger.RequiredFeatures}
}

func freshMDSAuthorizer(kind uint16, mode messenger.ConnectionMode) (ServiceAuth, fixtureAuth, error) {
	a, fixture, err := messengertest.FreshMDSAuthorizer(kind, uint32(mode))
	return ServiceAuth{Authorizer: a}, fixtureAuth{fixture}, err
}

func freshMDSPeer(conn net.Conn, fixture fixtureAuth, mode messenger.ConnectionMode, cfg messengertest.FreshMDSPeerConfig) error {
	return messengertest.FreshMDSPeer(conn, fixture.FixtureAuth, uint32(mode), cfg)
}

// Synthetic authentication transcript proofs exercise the MON handshake
// policy without claiming native Ceph admission or object interoperability.
type monHandshakeAuth struct {
	MonAuth
	fixture fixtureAuth
}

func (a monHandshakeAuth) Initial() ([]byte, error)      { return a.fixture.Initial() }
func (a monHandshakeAuth) More(p []byte) ([]byte, error) { return a.fixture.More(p) }
func (a monHandshakeAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	return a.fixture.Done(id, p, secret)
}
