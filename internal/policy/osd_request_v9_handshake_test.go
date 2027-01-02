package policy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestReplicatedPGRequestV9FeaturePolicyIsFixedAndOSDOnly(t *testing.T) {
	const profile uint64 = 1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<49 | 1<<56 | 1<<57 | 1<<58
	if replicatedPGRequestV9Features != profile {
		t.Fatal("untraced v9 mask changed")
	}
	a := Profile{Request: true}

	for _, role := range []uint8{1, 2, 4, 16} {
		for _, auth := range []messenger.Authenticator{ServiceAuth{}, &ServiceAuth{}, replicatedPGV8HandshakeAuth{}} {
			cfg := lossyConfig(DialOptions{Role: role, Auth: auth, Profile: a})
			got, required := cfg.Supported, cfg.Required
			want, wantRequired := featuresForRole(role), messenger.RequiredFeatures
			if role == 4 {
				want |= profile
				wantRequired |= profile
			}
			if got != want || required != wantRequired {
				t.Fatal("v9 escaped role or changed defaults", role, got, required)
			}
			if role != 4 && got&(1<<49) != 0 || role == 4 && got&(1<<18|1<<25|1<<38|1<<41|1<<48) != 0 {
				t.Fatal("v9 copied unsupported service/CRUSH features", role, got)
			}
		}
	}
	for _, a := range []Profile{{}, {PG: true}, {Reply: true}} {
		got, required := handshakeFeatures(4, a)
		if got&(1<<49) != 0 || required&(1<<49) != 0 {
			t.Fatal("older fixed profile gained v9")
		}
	}
}

func TestReplicatedPGRequestV9HandshakeRequiresEveryFixedCapability(t *testing.T) {
	full := Features | replicatedPGRequestV9Features
	type scenario struct {
		name                string
		selection           Profile
		supported, required uint64
		accept              bool
	}
	cases := []scenario{{"new-fixed-profile", Profile{Request: true}, full, messenger.RequiredFeatures | replicatedPGRequestV9Features, true}, {"v8-refuses-v9-required", Profile{Reply: true}, full, messenger.RequiredFeatures | 1<<49, false}, {"v6-refuses-v9-required", Profile{}, full, messenger.RequiredFeatures | 1<<49, false}, {"v8-with-peer-v9-optional", Profile{Reply: true}, full, messenger.RequiredFeatures, true}, {"v9-refuses-msr", Profile{Request: true}, full | 1<<38, messenger.RequiredFeatures | 1<<38, false}}
	for _, missing := range []uint{8, 9, 21, 30, 49, 56, 57, 58} {
		cases = append(cases, scenario{fmt.Sprintf("missing%d", missing), Profile{Request: true}, full &^ (uint64(1) << missing), messenger.RequiredFeatures, false})
	}
	for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				client, peer := net.Pipe()
				fixture := fixtureAuthData()
				if mode == messenger.CRCMode {
					fixture.Secret = nil
				}
				auth := replicatedPGV8HandshakeAuth{fixture: fixture}
				advertised, _ := handshakeFeatures(4, tc.selection)
				done := make(chan error, 1)
				go func() {
					done <- handshakePeer(peer, fixture, messengertest.PeerConfig{Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: 4, ServerFlags: sessionFlagLossy, ServerSupported: tc.supported, ServerRequired: tc.required, IdentFeatures: func(bits uint64) error {
						if bits != advertised {
							return fmt.Errorf("unexpected v9 ClientIdent %x", bits)
						}
						return nil
					}, AfterIdent: func(_ net.Conn, r *transport.Reader, _ *transport.Writer) error {
						frame, err := r.Read()
						if err == nil {
							return fmt.Errorf("unexpected application/control after admission: %d", frame.Tag)
						}
						if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
							return err
						}
						return nil
					}})
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				tr, err := Handshake(ctx, client, DialOptions{Target: ceph.Address{Type: 2},
					Role:    4,
					PeerID:  PeerID(0),
					Profile: tc.selection,
					Auth:    auth,
					Mode:    mode,
					Limit:   4096,
					Timeout: time.Second})
				if tr != nil {
					_ = tr.Conn.Close()
				}
				if tc.accept {
					if err != nil || tr == nil || tr.PeerSupported() != tc.supported || tr.Features != advertised&tc.supported {
						t.Fatal("fixed v9 admission failed", err)
					}
				} else if tr != nil || !errors.Is(err, ceph.ErrFeatures) {
					t.Fatal("v9 was silently downgraded or widened", err)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
