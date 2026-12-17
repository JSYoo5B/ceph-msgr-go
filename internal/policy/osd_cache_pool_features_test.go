package policy

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"testing"
	"time"
)

func TestOSDCachePoolFeaturesAreOptInAndRoleIsolated(t *testing.T) {
	const cache = uint64(1 << 35)
	for _, role := range []uint8{1, 2, 4, 16} {
		for _, enabled := range []bool{false, true} {
			for _, modern := range []int{0, 1, 2, 3} {
				mon := Profile{MonCache: enabled, MonPG: modern != 0, MonMaps: true}
				monBase := mon
				monBase.MonCache = false
				service := Profile{OSDCache: enabled, PG: modern == 1, Reply: modern == 2, Request: modern == 3}
				serviceBase := service
				serviceBase.OSDCache = false
				for _, tc := range []struct {
					auth, base Profile
					target     uint8
				}{{mon, monBase, 1}, {service, serviceBase, 4}} {
					got, required := handshakeFeatures(role, tc.auth)
					want, wantRequired := handshakeFeatures(role, tc.base)
					if enabled && role == tc.target {
						want |= cache
						wantRequired |= cache
					}
					if got != want || required != wantRequired {
						t.Fatal("cache capability changed another role/profile", role, enabled, modern, got, required, want, wantRequired)
					}
				}
			}
		}
	}
	if monAdmissionFeatures != 1<<18|1<<25|1<<36|1<<41|1<<48|1<<58 {
		t.Fatal("MON CRUSH admission exception changed")
	}
}

func TestOSDCachePoolHandshakeRequiresCapabilityWithoutFallback(t *testing.T) {
	const cache = uint64(1 << 35)
	for _, role := range []uint8{1, 4} {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			for _, tc := range []struct {
				name                             string
				optIn, peer, required, wantError bool
			}{
				{name: "default"}, {name: "opt-in", optIn: true, peer: true, required: true},
				{name: "missing-capability", optIn: true, wantError: true},
				{name: "default-refuses-required", peer: true, required: true, wantError: true},
			} {
				t.Run(fmt.Sprintf("role%d/mode%d/%s", role, mode, tc.name), func(t *testing.T) {
					client, peer := net.Pipe()
					defer cleanuptest.Close(peer)
					fixture := fixtureAuthData()
					if mode == messenger.CRCMode {
						fixture.Secret = nil
					}
					var auth messenger.Authenticator
					if role == 1 {
						auth = replicatedPGV8MONHandshakeAuth{fixture: fixture}
					} else {
						auth = replicatedPGV8HandshakeAuth{fixture: fixture}
					}
					supported, required := featuresForRole(role), messenger.RequiredFeatures
					if tc.peer {
						supported |= cache
					}
					if tc.required {
						required |= cache
					}
					done := make(chan error, 1)
					go func() {
						done <- handshakePeer(peer, fixture, messengertest.PeerConfig{Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: role, ServerFlags: 1, ServerSupported: supported, ServerRequired: required, IdentFeatures: func(bits uint64) error {
							if (bits&cache != 0) != tc.optIn {
								return fmt.Errorf("wrong cache bit advertisement")
							}
							return nil
						}})
					}()
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					tr, err := Handshake(ctx, client, DialOptions{Target: ceph.Address{Type: 2},
						Role:    role,
						Profile: Profile{MonCache: role == 1 && tc.optIn, OSDCache: role == 4 && tc.optIn},
						Auth:    auth,
						Mode:    mode,
						Limit:   4096,
						Timeout: time.Second})
					if tc.wantError {
						if tr != nil {
							_ = tr.Conn.Close()
							t.Fatal("unsupported cache capability admitted")
						}
						if !errors.Is(err, ceph.ErrFeatures) {
							t.Fatal("feature refusal changed", err)
						}
					} else {
						if err != nil {
							t.Fatal(err)
						}
						if (tr.Features&cache != 0) != tc.optIn {
							t.Fatal("negotiated cache capability differs")
						}
						_ = tr.Conn.Close()
					}
					_ = client.Close()
					select {
					case err := <-done:
						if err != nil {
							t.Logf("worker exited with %v", err)
						}
					case <-ctx.Done():
						t.Fatal("peer handshake did not finish")
					}
				})
			}
		}
	}
}
