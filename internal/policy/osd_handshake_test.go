package policy

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestOSDHandshakeBindsZeroIDAndNegotiatesImplementedFeatures(t *testing.T) {
	for _, test := range []struct {
		name         string
		id, required uint64
		wantError    bool
	}{
		{"osd-zero", 0, messenger.RequiredFeatures, false},
		{"different-id", 1, messenger.RequiredFeatures, true},
		{"unsupported-crush", 0, messenger.RequiredFeatures | 1<<18, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, peer := net.Pipe()
			auth := fixtureAuthData()
			done := make(chan error, 1)
			go func() {
				done <- handshakePeer(peer, auth, messengertest.PeerConfig{Mode: 2, PeerRole: 4, ServerFlags: 1,
					ServerSupported: Features | 1<<8 | 1<<9, ServerRequired: test.required,
					IdentFeatures: func(bits uint64) error {
						if bits != Features|1<<8|1<<9|1<<11|1<<13|1<<31|crushV2AdmissionFeature || bits&(monAdmissionFeatures&^crushV2AdmissionFeature) != 0 {
							return errors.New("OSD advertised unsupported admission or object features")
						}
						return nil
					}})
			}()
			tr, err := Handshake(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
				Role:   4,
				PeerID: PeerID(test.id),

				Auth:    auth,
				Mode:    messenger.SecureMode,
				Limit:   4096,
				Timeout: time.Second})
			if (err != nil) != test.wantError {
				t.Fatal("OSD identity or feature admission", err)
			}
			if tr != nil {
				if tr.Features != Features|1<<8|1<<9 {
					t.Fatal("negotiated feature intersection lost", tr.Features)
				}
				_ = tr.Conn.Close()
			}
			if test.name == "different-id" && !errors.Is(err, messenger.ErrPeerIdentity) {
				t.Fatal(err)
			}
			if test.name == "unsupported-crush" && !errors.Is(err, ceph.ErrFeatures) {
				t.Fatal("unsupported feature error classification", err)
			}
			// The peer waits for the next frame; connection cleanup ends its wait.
			select {
			case peerErr := <-done:
				peertest.Check(t, peerErr)
			case <-time.After(5 * time.Second):
				t.Fatal("handshake peer did not stop")
			}
		})
	}
}
