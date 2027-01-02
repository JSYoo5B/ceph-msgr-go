package policy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// These synthetic peers exercise negotiated wire policy and authenticated
// Messenger framing. They do not establish native Ceph or object I/O support.
// The fixture supplies deterministic authentication transcript proofs.
type replicatedPGV8HandshakeAuth struct {
	ServiceAuth
	fixture fixtureAuth
}

func (a replicatedPGV8HandshakeAuth) Initial() ([]byte, error)      { return a.fixture.Initial() }
func (a replicatedPGV8HandshakeAuth) More(p []byte) ([]byte, error) { return a.fixture.More(p) }
func (a replicatedPGV8HandshakeAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	return a.fixture.Done(id, p, secret)
}

func TestReplicatedPGV8HandshakeFeaturePolicyIsFixedAndOSDOnly(t *testing.T) {
	// Pinned include/ceph_features.h:8/9 locator+PG,21/57 combined
	// incarnation-2 feature,30 HASHPSPOOL and56 request encoding. Neither
	// new reply encoding58 nor SERVER_SQUID49 is an OSD profile capability.
	const profile = uint64(1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57)
	if replicatedPGV8Features != profile {
		t.Fatal("fixed profile changed", replicatedPGV8Features)
	}
	for _, role := range []uint8{1, 16, 4} {
		for _, enabled := range []bool{false, true} {
			for _, auth := range []messenger.Authenticator{ServiceAuth{}, &ServiceAuth{}} {
				cfg := lossyConfig(DialOptions{Role: role, Auth: auth, Profile: Profile{PG: enabled}})
				supported, required := cfg.Supported, cfg.Required
				wantSupported, wantRequired := featuresForRole(role), messenger.RequiredFeatures
				if role == 4 && enabled {
					wantSupported |= profile
					wantRequired |= profile
				}
				if supported != wantSupported || required != wantRequired {
					t.Fatal("profile escaped role or changed a default", role, enabled, supported, required)
				}
				if role == 4 && supported&(1<<58|1<<49|monAdmissionFeatures&^crushV2AdmissionFeature&^profile) != 0 {
					t.Fatal("OSD profile added unsupported reply, server or MON bits")
				}
			}
		}
	}
}

func TestReplicatedPGV8HandshakeRejectsEveryMissingProfileCapabilityBeforeApplication(t *testing.T) {
	const profile = uint64(1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57)
	full := Features | profile
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, missing := range []uint{8, 9, 21, 30, 56, 57} {
			t.Run(fmt.Sprintf("mode%d/missing%d", mode, missing), func(t *testing.T) {
				client, peer := net.Pipe()
				fixture := fixtureAuthData()
				if mode == messenger.CRCMode {
					fixture.Secret = nil
				}
				auth := replicatedPGV8HandshakeAuth{fixture: fixture}
				done := make(chan error, 1)
				advertised := make(chan uint64, 1)
				go func() {
					done <- handshakePeer(peer, fixture, messengertest.PeerConfig{
						Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: 4, ServerFlags: 1,
						ServerSupported: full &^ (uint64(1) << missing), ServerRequired: messenger.RequiredFeatures,
						IdentFeatures: func(bits uint64) error { advertised <- bits; return nil },
						AfterIdent: func(_ net.Conn, r *transport.Reader, _ *transport.Writer) error {
							frame, err := r.Read()
							if err == nil {
								return fmt.Errorf("missing profile bit%d permitted application/control frame%d", missing, frame.Tag)
							}
							if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
								return err
							}
							return nil
						},
					})
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				peerTransport, err := Handshake(ctx, client, DialOptions{Target: ceph.Address{Type: 2},
					Role:    4,
					PeerID:  PeerID(0),
					Profile: Profile{PG: true},
					Auth:    auth,
					Mode:    mode,
					Limit:   4096,
					Timeout: time.Second})
				if peerTransport != nil {
					_ = peerTransport.Conn.Close()
					t.Fatal("missing required profile capability produced a transport")
				}
				if !errors.Is(err, ceph.ErrFeatures) {
					t.Fatal("profile silently downgraded", err)
				}
				select {
				case got := <-advertised:
					if got != full|1<<11|1<<13|1<<31|crushV2AdmissionFeature {
						t.Fatal("peer did not receive fixed profile", got)
					}
				case <-ctx.Done():
					t.Fatal("missing ClientIdent", ctx.Err())
				}
				if err := peertest.Receive(t, done); err != nil {
					t.Fatal("rejected handshake transmitted application traffic", err)
				}
			})
		}
	}
}

func TestReplicatedPGV8HandshakeIntersectsFeaturesWithoutNewReplyOrSquid(t *testing.T) {
	const profile = uint64(1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57)
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, peerRequired := range []uint64{messenger.RequiredFeatures | profile, messenger.RequiredFeatures | 1<<58, messenger.RequiredFeatures | 1<<49, messenger.RequiredFeatures | 1<<18} {
			t.Run(fmt.Sprintf("mode%d/required%x", mode, peerRequired), func(t *testing.T) {
				client, peer := net.Pipe()
				fixture := fixtureAuthData()
				if mode == messenger.CRCMode {
					fixture.Secret = nil
				}
				auth := replicatedPGV8HandshakeAuth{fixture: fixture}
				done := make(chan error, 1)
				go func() {
					done <- handshakePeer(peer, fixture, messengertest.PeerConfig{
						Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: 4, ServerFlags: 1,
						ServerSupported: Features | profile | 1<<58 | 1<<49 | 1<<18, ServerRequired: peerRequired,
						IdentFeatures: func(bits uint64) error {
							if bits != Features|profile|1<<11|1<<13|1<<31|crushV2AdmissionFeature {
								return errors.New("OSD profile advertised uncontrolled features")
							}
							return nil
						},
						AfterIdent: func(_ net.Conn, r *transport.Reader, _ *transport.Writer) error {
							_, err := r.Read()
							if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
								return nil
							}
							if err == nil {
								return errors.New("unexpected application frame")
							}
							return err
						},
					})
				}()
				peerTransport, err := Handshake(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
					Role:    4,
					PeerID:  PeerID(0),
					Profile: Profile{PG: true},
					Auth:    auth,
					Mode:    mode,
					Limit:   4096,
					Timeout: time.Second})
				if peerRequired == messenger.RequiredFeatures|profile {
					if err != nil || peerTransport == nil {
						t.Fatal("fixed profile failed negotiation", err)
					}
					if peerTransport.Features != Features|profile {
						t.Fatal("unsupported server features entered negotiated set", peerTransport.Features)
					}
					_ = peerTransport.Conn.Close()
				} else if peerTransport != nil || !errors.Is(err, ceph.ErrFeatures) {
					if peerTransport != nil {
						_ = peerTransport.Conn.Close()
					}
					t.Fatal("unsupported peer requirement accepted", err)
				}
				if err := peertest.Receive(t, done); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestReplicatedPGV8HandshakeDoesNotDowngradeSecureMode(t *testing.T) {
	client, peer := net.Pipe()
	fixture := fixtureAuthData()
	auth := replicatedPGV8HandshakeAuth{fixture: fixture}
	done := make(chan error, 1)
	go func() {
		done <- handshakePeer(peer, fixture, messengertest.PeerConfig{Mode: 1, OfferedMode: uint32(messenger.SecureMode), PeerRole: 4, ServerFlags: 1,
			IdentFeatures: func(uint64) error { return errors.New("security mismatch reached feature identification") },
		})
	}()
	transport, err := Handshake(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
		Role:    4,
		PeerID:  PeerID(0),
		Profile: Profile{PG: true},
		Auth:    auth,
		Mode:    messenger.SecureMode,
		Limit:   4096,
		Timeout: time.Second})
	if transport != nil {
		_ = transport.Conn.Close()
		t.Fatal("secure profile silently downgraded")
	}
	if err == nil || !strings.Contains(err.Error(), "server selected connection mode") {
		t.Fatal("security refusal class changed", err)
	}
	if err := peertest.Receive(t, done); err != nil {
		t.Fatal(err)
	}
}
