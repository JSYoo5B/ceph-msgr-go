package osd

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

func TestDefaultCrushOptionRefusedBeforeDialing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options control.Options
		want    error
	}{
		{"without OSD", control.Options{}, control.ErrOSDDisabled},
		{"object hash", control.Options{EnableOSD: true}, ceph.ErrFeatures},
		{"v6 reply", control.Options{EnableOSD: true, OSDProfile: control.OSDProfileReplicatedPG}, ceph.ErrFeatures},
		{"v8 reply", control.Options{EnableOSD: true, OSDProfile: control.OSDProfileReplicatedPGReplyV8}, nil},
		{"v9 request", control.Options{EnableOSD: true, OSDProfile: control.OSDProfileReplicatedPGRequestV9ReplyV8}, nil},
	} {
		tc.options.EnableOSDDefaultCrush = true
		if err := profileRefusal(tc.options); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

// The OSD peer requires what a default CRUSH map requires. The public option
// decides whether Open succeeds, and a refused client sends the peer nothing
// after its identification.
func TestDefaultCrushOptionReachesOSDSession(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		options := controltest.Options(t, 20, [16]byte{1})
		options.EnableOSD, options.OSDProfile, options.EnableOSDDefaultCrush = true, control.OSDProfileReplicatedPGReplyV8, enabled
		after := make(chan error, 1)
		options.DialContext = func(_ context.Context, _, endpoint string) (net.Conn, error) {
			client, server := net.Pipe()
			if endpoint != "192.0.2.1:6804" {
				clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD})
				return client, nil
			}
			peertest.Run(t, server, func() error {
				r, _, err := clienttest.Authenticate(server, clienttest.Peer{Role: 4, Payload: func(tag transport.Tag, p []byte) []byte {
					return clienttest.TransportFeatures(tag, p, 1<<8|1<<9|1<<18|1<<21|1<<25|1<<30|1<<41|1<<48|1<<56|1<<57|1<<58)
				}})
				if err != nil {
					return err
				}
				if _, err = r.Read(); err == nil {
					err = errors.New("the client sent a frame after identification")
				} else {
					err = nil
				}
				after <- err
				return nil
			})
			return client, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
		if enabled && err != nil || !enabled && !errors.Is(err, ceph.ErrFeatures) {
			t.Fatalf("opt-in %t: %v", enabled, err)
		}
		if o != nil {
			_ = o.Close()
		}
		_ = c.Close()
		if err := <-after; err != nil {
			t.Fatal(err)
		}
		cancel()
	}
}
