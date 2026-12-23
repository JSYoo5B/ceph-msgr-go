package messenger

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
)

// testFeatures is the supported mask the engine tests present and their
// scripted peers answer with, the base session mask of the Ceph roles
// (internal/policy Features); any mask containing RequiredFeatures serves.
const testFeatures uint64 = 1<<1 | 1<<2 | 1<<4 | 1<<5 | 1<<15 | 1<<23 | 1<<28 | 1<<42 | 1<<57 | RequiredFeatures | 1<<61

// testReplies is the request-to-reply table of the engine tests' sessions
// that issue Calls, the Ceph table (internal/policy Replies), which this
// package's tests cannot import.
var testReplies = map[uint16]uint16{
	ceph.MonCommandMessage:    ceph.MonCommandReplyMessage,
	ceph.MgrCommandMessage:    ceph.MgrCommandReplyMessage,
	ceph.TellCommandMessage:   ceph.TellCommandReplyMessage,
	ceph.OSDOpMessage:         ceph.OSDOpReplyMessage,
	ceph.PoolOpMessage:        ceph.PoolOpReplyMessage,
	ceph.StatfsMessage:        ceph.StatfsReplyMessage,
	ceph.MonGetVersionMessage: ceph.MonGetVersionReplyMessage,
}

// The masks of the lossless sessions between two endpoints of these tests:
// SERVER_LUMINOUS (21) required, as between Ceph daemons.
const (
	testPeerFeatures         = testFeatures | 1<<21
	testPeerRequiredFeatures = 1<<21 | RequiredFeatures
)

// fixtureAuth authenticates with the fixed AUTH_DONE of a scripted peer.
type fixtureAuth struct{ messengertest.FixtureAuth }

func fixtureAuthData() fixtureAuth { return fixtureAuth{messengertest.FixtureAuthData()} }

func (a fixtureAuth) Method() uint32              { return ceph.AuthMethodCephX }
func (a fixtureAuth) Initial() ([]byte, error)    { return []byte{10}, nil }
func (a fixtureAuth) More([]byte) ([]byte, error) { return nil, errors.New("unexpected challenge") }
func (a fixtureAuth) Done(uint64, []byte, bool) (SessionKey, []byte, error) {
	return a.Key, a.Secret, nil
}

// cephxAuth is a CephX service authorizer as an Authenticator.
type cephxAuth struct{ *cephx.Authorizer }

func (a cephxAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a cephxAuth) Initial() ([]byte, error)      { return a.Payload(nil) }
func (a cephxAuth) More(p []byte) ([]byte, error) { return a.Payload(p) }
func (a cephxAuth) Done(_ uint64, p []byte, requireSecret bool) (SessionKey, []byte, error) {
	secret, err := a.Finish(p, requireSecret)
	return a.Key(), secret, err
}

// cephxClientAuth is a CephX client's MON authentication as an
// Authenticator.
type cephxClientAuth struct{ *cephx.Client }

func (a cephxClientAuth) Method() uint32                { return ceph.AuthMethodCephX }
func (a cephxClientAuth) Initial() ([]byte, error)      { return a.Client.Initial(), nil }
func (a cephxClientAuth) More(p []byte) ([]byte, error) { return a.Challenge(p) }
func (a cephxClientAuth) Done(id uint64, p []byte, requireSecret bool) (SessionKey, []byte, error) {
	key, secret, err := a.Finish(id, p, requireSecret)
	return key, secret, err
}

// handshakePeer runs messengertest.Peer answering with testFeatures unless
// the test selects the SERVER_IDENT masks.
func handshakePeer(conn net.Conn, a fixtureAuth, cfg messengertest.PeerConfig) error {
	if cfg.ServerSupported == 0 {
		cfg.ServerSupported = testFeatures
	}
	if cfg.ServerRequired == 0 {
		cfg.ServerRequired = RequiredFeatures
	}
	return messengertest.Peer(conn, a.FixtureAuth, cfg)
}

// testHandshake dials a lossy session presenting testFeatures; the peer's
// numeric name is checked for an OSD or a nonzero expectedID.
func testHandshake(ctx context.Context, conn net.Conn, target ceph.Address, role uint8, expectedID uint64, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration) (*Transport, error) {
	var peerID *uint64
	if role == uint8(ceph.EntityTypeOSD) || expectedID != 0 {
		peerID = &expectedID
	}
	return Dial(ctx, conn, DialConfig{
		Target: target, PeerType: role, PeerID: peerID,
		Supported: testFeatures, Required: RequiredFeatures, Auth: auth, Mode: mode, Limit: limit, Timeout: timeout,
		Compression: []Compression{CompressionZstd, CompressionSnappy},
	})
}

// testFreshMDS dials a fresh stateful session with MDS rank.
func testFreshMDS(ctx context.Context, conn net.Conn, target ceph.Address, rank int32, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, instance *Instance) (*Transport, error) {
	id := uint64(rank)
	return Dial(ctx, conn, DialConfig{
		Target: target, PeerType: uint8(ceph.EntityTypeMDS), PeerID: &id,
		Supported: testFeatures, Required: RequiredFeatures, Policy: StatefulClient, Instance: instance,
		Auth: auth, Mode: mode, Limit: limit, Timeout: timeout,
	})
}

// testResume resumes state with an MDS.
func testResume(ctx context.Context, conn net.Conn, target ceph.Address, auth Authenticator, mode ConnectionMode, limit uint32, timeout time.Duration, state ResumeState) (*Transport, error) {
	return Dial(ctx, conn, DialConfig{
		Target: target, PeerType: uint8(ceph.EntityTypeMDS), Resume: &state,
		Auth: auth, Mode: mode, Limit: limit, Timeout: timeout,
	})
}

func freshMDSPeerDefaults() messengertest.FreshMDSPeerConfig {
	return messengertest.FreshMDSPeerConfig{Role: 2, Cookie: 17, Supported: testFeatures, Required: RequiredFeatures,
		ClientSupported: testFeatures, ClientRequired: RequiredFeatures}
}

func freshMDSAuthorizer(kind uint16, mode ConnectionMode) (cephxAuth, fixtureAuth, error) {
	a, fixture, err := messengertest.FreshMDSAuthorizer(kind, uint32(mode))
	return cephxAuth{a}, fixtureAuth{fixture}, err
}

func freshMDSPeer(conn net.Conn, fixture fixtureAuth, mode ConnectionMode, cfg messengertest.FreshMDSPeerConfig) error {
	return messengertest.FreshMDSPeer(conn, fixture.FixtureAuth, uint32(mode), cfg)
}
