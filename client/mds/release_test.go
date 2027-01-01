package mds

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestSessionReleaseAcrossRestart(t *testing.T) {
	// Keep the expected OPEN bitsets independent of the synthetic peer.
	nativeFeatures := func(dir string, version uint16) []byte {
		t.Helper()
		front := prototest.HexFile(t, "../../internal/proto/mds/testdata/"+dir+"mds-session-native-open.front.hex")
		open, err := mdsproto.DecodeClientSession(message.Message{Type: ceph.ClientSessionMessage, Version: version, CompatVersion: 1, Front: front}, 0)
		if err != nil || open.Op != cephmds.SessionOpen {
			t.Fatalf("native OPEN v%d: op %d, err %v", version, open.Op, err)
		}
		return open.SupportedFeatures
	}
	// Reef adds MDS_AUTH_CAPS_CHECK (bit 21). Squid through Umbrella
	// share the Tentacle OPEN mask, including CHARMAP and FILE_BLOCKDIFF.
	tentacle := nativeFeatures("", 7)
	want := map[byte][]byte{
		17: nativeFeatures("quincy/", 5),
		18: binary.LittleEndian.AppendUint64(nil, 1<<22-1),
		19: tentacle, 20: tentacle, 21: tentacle,
	}
	for _, pair := range [][2]byte{{17, 17}, {18, 18}, {19, 19}, {20, 20}, {21, 21}, {20, 17}, {17, 21}, {18, 19}} {
		initial, next := pair[0], pair[1]
		t.Run(fmt.Sprintf("%d-to-%d", initial, next), func(t *testing.T) {
			c, lost, peers, ctx := lostSessionOn(t, 0, max(initial, next), initial, next)
			checkOpen := func(s *Session, major byte) {
				t.Helper()
				if mask := s.conn.PeerSupported(); mask != clienttest.Profile(major).Supported || mask == s.conn.features {
					t.Fatalf("MDS %d supported %#x negotiated %#x", major, mask, s.conn.features)
				}
				features := s.Status().Open.SupportedFeatures
				if !bytes.Equal(features, want[major]) {
					t.Fatalf("release %d OPEN features %x, want %x", major, features, want[major])
				}
			}
			checkOpen(lost, initial)
			m, err := Open(ctx, c, Target{FilesystemID: 7, Address: "v2:192.0.2.1:6805/0"})
			if err != nil {
				t.Fatal(err)
			}
			p := mdsNextPeer(t, ctx, peers)
			result := clienttest.Go(func() (*Session, error) {
				s, _, err := m.ReconnectSession(ctx, lost, ReconnectState{}, SessionOptions{RenewInterval: time.Hour})
				return s, err
			})
			if _, _, more, err := mdsproto.DecodeReconnect(p.next(t), 0); err != nil || more {
				t.Fatal("reconnect", more, err)
			}
			p.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, clienttest.Profile(next)))
			select {
			case got := <-result:
				if got.Err != nil || got.Value.Status().ReconnectedFrom != lost.Status().Generation {
					t.Fatal(got.Err)
				}
				checkOpen(got.Value, next)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			mdsSessionNext(t, p, cephmds.SessionRequestRenewCaps)
		})
	}
}

// The caller can inspect OPEN before choosing a raw operation.
func TestBlockdiffAndCharmapRelease(t *testing.T) {
	for _, pair := range [][2]byte{{19, 17}, {17, 19}, {18, 18}, {18, 19}, {19, 18}, {19, 19}} {
		mon, mds := pair[0], pair[1]
		t.Run(fmt.Sprintf("mon%d-mds%d", mon, mds), func(t *testing.T) {
			profile := clienttest.Profile(mds)
			c, peers, ctx := cephfsCluster(t, mon, func(p *mdsTestPeer, _ int) { p.serverFeatures = profile.Supported }, func(o *control.Options) { o.EnableCephFSCharmap = mon >= 19 })
			m, err := Open(ctx, c, Target{FilesystemID: 7, Address: "v2:192.0.2.1:6805/17"})
			if err != nil {
				t.Fatal(err)
			}
			p := mdsNextPeer(t, ctx, peers)
			pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
			open, err := mdsproto.DecodeClientSession(p.next(t), 0)
			if err != nil || FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureCharmap) != (mon >= 19) {
				t.Fatal(open, err)
			}
			p.send(t, sessionMessage(cephmds.SessionOpen, 0, nil, 0, false, profile))
			got := <-pending
			if got.err != nil || FeatureBitsetHas(got.session.Status().Open.SupportedFeatures, ceph.CephFSFeatureBlockdiff) != (mds >= 19) {
				t.Fatal("MDS OPEN", got.err)
			}
			mdsSessionNext(t, p, cephmds.SessionRequestRenewCaps)
			for _, op := range []uint32{cephmds.OpFileBlockdiff, cephmds.OpReaddirSnapdiff} {
				r := Request{Op: op, Path: cephmds.FilePath{Ino: 1}}
				call, err := got.session.Submit(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				sent := p.next(t)
				decoded, err := mdsproto.DecodeClientRequest(sent, 0)
				if err != nil || decoded.Op != r.Op || sent.Transaction != call.Transaction() {
					t.Fatal("request", decoded.Op, err)
				}
				p.send(t, cephfsReply(r.Op, sent.Transaction, 0, true, nil))
				if _, err := call.WaitSafe(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
