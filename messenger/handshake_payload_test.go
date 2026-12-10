package messenger

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

func TestCompleteMalformedHandshakePayloadIsProtocolFailure(t *testing.T) {
	for _, test := range []struct {
		name string
		tag  transport.Tag
	}{
		{"HELLO", transport.Hello},
		{"AUTH_REPLY_MORE", transport.AuthReplyMore},
		{"AUTH_BAD_METHOD", transport.AuthBadMethod},
		{"AUTH_DONE", transport.AuthDone},
		{"COMPRESSION_DONE", transport.CompressionDone},
		{"IDENT_MISSING_FEATURES", transport.IdentMissingFeatures},
		{"SERVER_IDENT", transport.ServerIdent},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, peer := net.Pipe()
			auth := fixtureAuthData()
			mode := uint32(2)
			if test.tag == transport.AuthBadMethod {
				mode = 0
			}
			peerDone := make(chan error, 1)
			go func() {
				peerDone <- handshakePeer(peer, auth, handshakePeerConfig{mode: mode, serverFlags: 1, malformedTag: test.tag})
			}()
			_, err := Handshake(context.Background(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, auth, SecureMode, 4096, time.Second)
			if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("complete malformed payload was classified as transport loss: %v", err)
			}
			if err := <-peerDone; err != nil {
				t.Fatal("peer did not transmit the complete frame", err)
			}
		})
	}
}

func TestCompleteMalformedCephXPayloadIsProtocolFailure(t *testing.T) {
	for _, more := range []bool{true, false} {
		t.Run(fmt.Sprint("challenge=", more), func(t *testing.T) {
			client, peer := net.Pipe()
			fixture := fixtureAuthData()
			auth, err := cephx.NewClient("client.test", fixture.key, 0)
			if err != nil {
				t.Fatal(err)
			}
			peerDone := make(chan error, 1)
			go func() {
				peerDone <- handshakePeer(peer, fixture, handshakePeerConfig{mode: 2, serverFlags: 1, authMore: more})
			}()
			_, err = Handshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, MonAuth{Client: auth}, SecureMode, 4096, time.Second)
			if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("complete nested CephX payload was classified as transport loss: %v", err)
			}
			// A peer sending empty AUTH_DONE cannot complete this handshake.
			// The client closes the socket after parsing its complete payload.
			<-peerDone
		})
	}
}

func TestCompleteEncryptedMgrChallengeRetainsDecodeFailure(t *testing.T) {
	fixture := fixtureAuthData()
	challenge, err := fixture.key.Seal(0x11, []byte{1}) // Valid encryption; the challenge nonce is missing.
	if err != nil {
		t.Fatal(err)
	}
	auth, err := cephx.NewClient("client.test", fixture.key, 0)
	if err != nil {
		t.Fatal(err)
	}
	auth.GlobalID = 42
	auth.Tickets[ceph.EntityTypeMgr] = cephx.Ticket{Key: fixture.key, Expires: time.Now().Add(time.Hour)}
	authorizer, err := auth.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	client, peer := net.Pipe()
	peerDone := make(chan error, 1)
	go func() {
		peerDone <- handshakePeer(peer, fixture, handshakePeerConfig{mode: 2, serverFlags: 1, authMore: true, authMorePayload: challenge, peerRole: 16})
	}()
	_, err = Handshake(context.Background(), client, ceph.Address{Type: 2}, 16, 0, ServiceAuth{Authorizer: authorizer}, SecureMode, 4096, time.Second)
	if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("complete authenticated MGR challenge was classified as network truncation", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatal("peer did not transmit the complete challenge frame", err)
	}
}

type failedProofAuth struct {
	fixtureAuth
	cause error
}

func (a failedProofAuth) More([]byte) ([]byte, error) { return nil, a.cause }
func (a failedProofAuth) Done(uint64, []byte, bool) (cephx.Key, []byte, error) {
	return cephx.Key{}, nil, a.cause
}

func TestAuthenticatorNonEncodingFailuresRetainTheirClasses(t *testing.T) {
	for _, cause := range []error{
		&cephx.AuthenticationError{Method: 2, Code: -13},
		cephx.ErrIntegrity,
		errors.New("local proof generation failed"),
	} {
		for _, more := range []bool{true, false} {
			t.Run(fmt.Sprint(cause, "/challenge=", more), func(t *testing.T) {
				client, peer := net.Pipe()
				fixture := fixtureAuthData()
				peerDone := make(chan error, 1)
				go func() {
					peerDone <- handshakePeer(peer, fixture, handshakePeerConfig{mode: 2, serverFlags: 1, authMore: more})
				}()
				_, err := Handshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, failedProofAuth{fixtureAuth: fixture, cause: cause}, SecureMode, 4096, time.Second)
				if !errors.Is(err, cause) || errors.Is(err, message.ErrFrame) {
					t.Errorf("non-encoding authenticator failure was relabeled as malformed data: %v", err)
				}
				var rejection *cephx.AuthenticationError
				if _, explicit := cause.(*cephx.AuthenticationError); explicit && (!errors.As(err, &rejection) || rejection.Method != 2 || rejection.Code != -13) {
					t.Errorf("explicit rejection class or server code lost: %v", err)
				}
				<-peerDone
			})
		}
	}
}
