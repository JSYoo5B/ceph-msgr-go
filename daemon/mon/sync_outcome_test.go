package mon

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cm "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	proto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Lose the return path after authentication, including transport ACKs.
type lostSyncReply struct {
	net.Conn
	discard *atomic.Bool
}

func (c lostSyncReply) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		if !c.discard.Load() {
			return n, err
		}
		if err != nil {
			return 0, err
		}
	}
}

// A provider can consume a request before the requester sees any ACK.
// Neither the application cursor nor the outcome can be reconstructed
// from a local close. This exercises two Go sessions, not a stock store.
func TestMonSyncLostReply(t *testing.T) {
	for _, op := range []uint32{proto.MonSyncOpChunk, proto.MonSyncOpLastChunk} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var drop atomic.Bool
		key := monTestKey(t, cephx.AES256K, 0x51)
		a := newMonRoleFixtureWith(t, 0, key, &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) {
			o.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return lostSyncReply{conn, &drop}, nil
			}
		})
		b := newMonRoleFixture(t, 1, key, &fixedKeyServer{}, admitMonPeer)
		caller, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
		if err != nil {
			t.Fatal(err)
		}
		provider := accepted(t, b.listener)
		request := NewOutbound(cm.MonSync{Op: proto.MonSyncOpGetChunk, Cookie: 42})
		request.Generation = caller.Identity().Generation + 1
		if _, err := caller.SendMessage(ctx, request); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatalf("stale cursor send: %v", err)
		}
		request.Generation--
		drop.Store(true)
		sent, err := caller.SendMessage(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		m, err := provider.Next(ctx)
		v, ok := m.Decoded.(cm.MonSync)
		if err != nil || !ok || v.Cookie != 42 || v.Op != proto.MonSyncOpGetChunk || m.Sequence != 1 || m.Generation != provider.Identity().Generation {
			t.Fatalf("provider delivery: %+v %v", m, err)
		}
		response := NewOutbound(cm.MonSync{Op: op, Cookie: v.Cookie, LastCommitted: 17, Chunk: []byte("opaque transaction")})
		response.Generation = m.Generation
		if _, err := provider.SendMessage(ctx, response); err != nil {
			t.Fatal(err)
		}
		if err := caller.Close(); err != nil {
			t.Fatal(err)
		}
		state, _ := sent.State()
		var unknown *messenger.OutcomeUnknownError
		if state != messenger.SendUncertain || sent.AcknowledgedIn() != 0 || !errors.As(sent.Result(ctx), &unknown) {
			t.Fatalf("reply op %d: outcome %d", op, state)
		}
	}
}
