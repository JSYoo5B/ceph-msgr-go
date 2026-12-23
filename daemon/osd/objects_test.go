package osd

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	proto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func serveObjectPeer(c net.Conn, wrong bool) error {
	defer cleanuptest.Close(c)
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	var hello uint8
	var id peertest.Identity
	r, w, err := clienttest.Authenticate(c, clienttest.Peer{Role: uint8(ceph.EntityTypeOSD), ClientID: 4242, ID: 4, ServerFeatures: policy.OSDObjecterFeatures, HelloEntity: func(e uint8) { hello = e }, ClientIdent: func(i peertest.Identity) { id = i }})
	if err != nil {
		return err
	}
	if hello != uint8(ceph.EntityTypeOSD) || id.Name != 3 || id.Flags != 1 || id.Cookie != 0 || len(id.Addresses) != 1 || id.Addresses[0].Endpoint.Port() != 0 || id.Supported != policy.OSDObjecterFeatures || id.Required != policy.OSDObjecterRequiredFeatures {
		return fmt.Errorf("wrong objecter identity or policy %d %+v", hello, id)
	}
	if wrong {
		return nil
	}
	block, err := proto.EncodeBackoff(proto.Backoff{PG: proto.PG{Pool: 7, Seed: 1}, Shard: -1, MapEpoch: 11, Op: cephosd.BackoffBlock, ID: 19,
		Begin: cephosd.PGCursor{Object: "a", Snap: cephosd.NoSnap, Hash: 1, Pool: 7}, End: cephosd.PGCursor{Object: "z", Snap: cephosd.NoSnap, Hash: 1, Pool: 7}}, 4096)
	if err != nil {
		return err
	}
	block.Sequence = 1
	if err := w.Write(transport.MessageFrame(block)); err != nil {
		return err
	}
	for {
		f, err := r.Read()
		if err != nil {
			return err
		}
		if f.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(f)
		if err != nil {
			return err
		}
		if m.Type != ceph.OSDOpMessage || m.Transaction != 1 || m.Version != 6 {
			return errors.New("unexpected backoff ACK or request")
		}
		return nil
	}
}

//spec:unit OSD daemon outgoing object operations
func TestOSDObjectSessionOutcomes(t *testing.T) {
	d := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	ctx := daemontest.Bounded(t)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(l)
	target := client.Target{ID: 5, Address: l.Addr().String()}
	var session *ObjectSession
	for _, wrong := range []bool{true, false} {
		done := make(chan error, 1)
		go func() {
			c, err := l.Accept()
			if err == nil {
				err = serveObjectPeer(c, wrong)
			}
			done <- err
		}()
		t.Cleanup(func() {
			select {
			case err := <-done:
				peertest.Check(t, err)
			case <-time.After(6 * time.Second):
				t.Error("object peer stuck")
			}
		})
		session, err = d.OpenOSD(ctx, target)
		if wrong {
			if !errors.Is(err, messenger.ErrPeerIdentity) {
				t.Fatal(err)
			}
			target.ID = 4
		} else if err != nil {
			t.Fatal(err)
		}
	}
	defer cleanuptest.Close(session)
	m, err := session.Next(ctx)
	if err != nil || m.Backoff == nil || m.Backoff.ID != 19 || m.Backoff.Generation != session.Generation() {
		t.Fatal(m, err)
	}
	req := ObjectRequest{Request: client.Request{MapEpoch: 11, Object: client.Object{Pool: 7, Name: "obj", Hash: 1}}}
	for _, code := range []client.Opcode{client.Write, client.GetXattr, client.Opcode(proto.OpCopyGet)} {
		req.Operations = []client.Operation{{Code: code}}
		if _, err := session.Request(ctx, req); !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(code, err)
		}
	}
	req.Operations = []client.Operation{{Code: client.Delete}}
	_, err = session.Request(ctx, req)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal(err)
	}
}
