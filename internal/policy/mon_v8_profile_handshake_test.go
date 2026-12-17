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

// Synthetic authentication transcript proofs reuse the real MonAuth profile
// policy without claiming native Ceph admission or object interoperability.
type replicatedPGV8MONHandshakeAuth struct {
	MonAuth
	fixture fixtureAuth
}

func (a replicatedPGV8MONHandshakeAuth) Initial() ([]byte, error)      { return a.fixture.Initial() }
func (a replicatedPGV8MONHandshakeAuth) More(p []byte) ([]byte, error) { return a.fixture.More(p) }
func (a replicatedPGV8MONHandshakeAuth) Done(id uint64, p []byte, secret bool) (messenger.SessionKey, []byte, error) {
	return a.fixture.Done(id, p, secret)
}

func TestReplicatedPGV8MONProfileAddsOnlyOptInHashPSPool(t *testing.T) {
	const hashPSPool = uint64(1 << 30) // Pinned ceph_features.h OSDHASHPSPOOL, incarnation 1.
	for _, role := range []uint8{1, 4, 16} {
		for _, enabled := range []bool{false, true} {
			for _, auth := range []messenger.Authenticator{MonAuth{ReplicatedPGV8: enabled}, &MonAuth{ReplicatedPGV8: enabled}} {
				supported, required := handshakeFeatures(role, testProfile(auth))
				wantSupported, wantRequired := featuresForRole(role), messenger.RequiredFeatures
				if role == 1 && enabled {
					wantSupported |= hashPSPool
					wantRequired |= hashPSPool
				}
				if supported != wantSupported || required != wantRequired {
					t.Fatal("MON opt-in escaped its fixed role/mask", role, enabled, supported, required)
				}
				if role == 1 && enabled && supported^featuresForRole(1) != hashPSPool {
					t.Fatal("MON opt-in widened admission beyond HASHPSPOOL")
				}
			}
		}
	}
	// The pre-existing unconditional admission exception stays exactly fixed.
	if monAdmissionFeatures != 1<<18|1<<25|1<<36|1<<41|1<<48|1<<58 {
		t.Fatal("MON admission exception changed")
	}
}

func TestReplicatedPGV8MONHandshakeRequiresHashPSPoolWithoutDefaultDowngrade(t *testing.T) {
	const hashPSPool = uint64(1 << 30)
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tc := range []struct {
			name                                    string
			optIn, peerHash, requireHash, wantError bool
		}{
			{name: "default unchanged"},
			{name: "opt-in missing required peer capability", optIn: true, wantError: true},
			{name: "opt-in capability negotiated", optIn: true, peerHash: true, requireHash: true},
			{name: "default cannot claim server-required capability", peerHash: true, requireHash: true, wantError: true},
		} {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				client, peer := net.Pipe()
				fixture := fixtureAuthData()
				if mode == messenger.CRCMode {
					fixture.Secret = nil
				}
				auth := replicatedPGV8MONHandshakeAuth{MonAuth: MonAuth{ReplicatedPGV8: tc.optIn}, fixture: fixture}
				peerSupported, peerRequired := featuresForRole(1), messenger.RequiredFeatures
				if tc.peerHash {
					peerSupported |= hashPSPool
				}
				if tc.requireHash {
					peerRequired |= hashPSPool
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
					Profile: testProfile(auth),
					Auth:    auth,
					Mode:    mode,
					Limit:   4096,
					Timeout: time.Second})
				if tc.wantError {
					if peerTransport != nil {
						_ = peerTransport.Conn.Close()
						t.Fatal("unsupported MON pool capability produced a transport")
					}
					if !errors.Is(err, ceph.ErrFeatures) {
						t.Fatal("MON profile requirement was silently downgraded", err)
					}
				} else {
					if peerTransport == nil || err != nil {
						t.Fatal("supported MON profile failed", err)
					}
					want := featuresForRole(1)
					if tc.optIn {
						want |= hashPSPool
					}
					if peerTransport.Features != want {
						t.Fatal("MON negotiated feature set differs", peerTransport.Features, want)
					}
					_ = peerTransport.Conn.Close()
				}
				want := featuresForRole(1)
				if tc.optIn {
					want |= hashPSPool
				}
				if bits := <-advertised; bits != want {
					t.Fatal("MON advertised incorrect scoped capability", bits, want)
				}
				if err := <-done; err != nil {
					t.Fatal("MON feature failure allowed application traffic", err)
				}
			})
		}
	}
}
