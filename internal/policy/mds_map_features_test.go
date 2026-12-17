package policy

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"testing"
	"time"
)

// The authenticator can be wrapped independently of the MON profile.
// The transcript is synthetic and does not establish native MON admission.
type mdsMapHandshakeAuth struct {
	MonAuth
	fixture fixtureAuth
}

func (a mdsMapHandshakeAuth) Initial() ([]byte, error)      { return a.fixture.Initial() }
func (a mdsMapHandshakeAuth) More(p []byte) ([]byte, error) { return a.fixture.More(p) }
func (a mdsMapHandshakeAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	return a.fixture.Done(id, p, secret)
}

func TestMDSMapFeaturePolicyAddsOnlyMDSENCOnOptInMON(t *testing.T) {
	const mdsENC = uint64(1 << 29) // Pinned ceph_features.h MDSENC.
	for _, role := range []uint8{0, 1, 2, 4, 8, 16, 32, 255} {
		for _, enabled := range []bool{false, true} {
			for _, pgV8 := range []bool{false, true} {
				selection := Profile{MonMaps: enabled, MonPG: pgV8}
				mon := MonAuth{}
				embedded := mdsMapHandshakeAuth{}
				for _, auth := range []messenger.Authenticator{mon, &mon, embedded, &embedded} {
					cfg := lossyConfig(DialOptions{Role: role, Auth: auth, Profile: selection})
					gotSupported, gotRequired := cfg.Supported, cfg.Required
					wantSupported, wantRequired := featuresForRole(role), messenger.RequiredFeatures
					if role == 1 {
						if enabled {
							wantSupported |= mdsENC
							wantRequired |= mdsENC
						}
						if pgV8 {
							wantSupported |= 1 << 30
							wantRequired |= 1 << 30
						}
					}
					if gotSupported != wantSupported || gotRequired != wantRequired {
						t.Fatalf("MDS opt-in escaped its MON-only fixed mask: role=%d enabled=%t pgV8=%t auth=%T got=%x/%x want=%x/%x", role, enabled, pgV8, auth, gotSupported, gotRequired, wantSupported, wantRequired)
					}
				}
			}
		}
	}
}

func TestMDSMapHandshakeRequiresMDSENCBeforeApplicationTraffic(t *testing.T) {
	const mdsENC = uint64(1 << 29)
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tc := range []struct {
			name                                        string
			enabled, peerSupports, peerRequires, reject bool
		}{
			{name: "default unchanged"},
			{name: "opt-in rejects missing encoding", enabled: true, reject: true},
			{name: "opt-in negotiates current encoding", enabled: true, peerSupports: true, peerRequires: true},
			{name: "default rejects server-required encoding", peerSupports: true, peerRequires: true, reject: true},
		} {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				client, peer := net.Pipe()
				t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
				fixture := fixtureAuthData()
				if mode == messenger.CRCMode {
					fixture.Secret = nil
				}
				auth := mdsMapHandshakeAuth{fixture: fixture}
				peerSupported, peerRequired := featuresForRole(1), messenger.RequiredFeatures
				if tc.peerSupports {
					peerSupported |= mdsENC
				}
				if tc.peerRequires {
					peerRequired |= mdsENC
				}
				advertised := make(chan uint64, 1)
				done := make(chan error, 1)
				go func() {
					done <- handshakePeer(peer, fixture, messengertest.PeerConfig{
						Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: 1, ServerFlags: 1,
						ServerSupported: peerSupported, ServerRequired: peerRequired,
						IdentFeatures: func(bits uint64) error { advertised <- bits; return nil },
						AfterIdent: func(_ net.Conn, r *transport.Reader, _ *transport.Writer) error {
							frame, err := r.Read()
							if err == nil {
								return fmt.Errorf("unexpected application/control frame %d", frame.Tag)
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
					Role:    1,
					Profile: Profile{MonMaps: tc.enabled},
					Auth:    auth,
					Mode:    mode,
					Limit:   4096,
					Timeout: time.Second})
				want := featuresForRole(1)
				if tc.enabled {
					want |= mdsENC
				}
				if tc.reject {
					if peerTransport != nil {
						_ = peerTransport.Conn.Close()
						t.Fatal("unsupported MDS encoding produced a transport")
					}
					if !errors.Is(err, ceph.ErrFeatures) {
						t.Fatal("required MDS encoding was silently downgraded", err)
					}
				} else {
					if err != nil || peerTransport == nil {
						t.Fatal("supported MDS map feature policy rejected", err)
					}
					if peerTransport.Features != want {
						_ = peerTransport.Conn.Close()
						t.Fatal("negotiated MDS map features differ", peerTransport.Features, want)
					}
					_ = peerTransport.Conn.Close()
				}
				select {
				case bits := <-advertised:
					if bits != want {
						t.Fatal("MDS map opt-in advertised an uncontrolled feature mask", bits, want)
					}
				case <-ctx.Done():
					t.Fatal("peer did not observe feature identification", ctx.Err())
				}
				select {
				case err := <-done:
					if err != nil {
						t.Fatal("MDS encoding refusal allowed application traffic", err)
					}
				case <-ctx.Done():
					t.Fatal("peer did not terminate", ctx.Err())
				}
			})
		}
	}
}
