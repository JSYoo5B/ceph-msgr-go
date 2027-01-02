package osd

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestReadReplyOwnershipAfterLateCompletion(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx := osdTestContext(t)
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	for _, kind := range []string{"read", "compound"} {
		t.Run(kind, func(t *testing.T) {
			in, reply := payloadVector(t, kind, 4096)
			_, owned, err := exchangeRead(t, ctx, o, peer, in, reply)
			if err != nil || !bytes.Equal(owned.RawData, reply.Data) || len(owned.Operations) != len(in.Operations) {
				t.Fatal("read", err)
			}
			call, stop := context.WithCancel(ctx)
			defer stop()
			pending := clienttest.Go(func() (Reply, error) { return o.Request(call, in) })
			tid := peer.next(t).Transaction
			stop()
			canceled := clienttest.Receive(t, pending)
			var uncertain *messenger.OutcomeUnknownError
			if !errors.Is(canceled.Err, context.Canceled) || !errors.As(canceled.Err, &uncertain) || canceled.Value.Submission.Transaction != tid {
				t.Fatal(canceled)
			}
			for _, op := range owned.Operations {
				clear(op.Data)
			}
			reply.Transaction = tid
			if err := peer.writeMessage(reply); err != nil {
				t.Fatal(err)
			}
			// A later completion orders processing of the canceled request's reply.
			_, got, err := exchangeRead(t, ctx, o, peer, in, reply)
			if err != nil || !bytes.Equal(got.RawData, reply.Data) {
				t.Fatal("next read", err)
			}
			peer.requireNoRequest(t, o)
			for i, op := range owned.Operations {
				if len(op.Data) != int(in.Operations[i].Length) || !bytes.Equal(op.Data, make([]byte, len(op.Data))) {
					t.Fatal("previous read overwritten", i)
				}
			}
		})
	}
}

func TestCompoundReadRetainsPartialOutputOnError(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx := osdTestContext(t)
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	in, _ := payloadVector(t, "compound", 8)
	m := syntheticOSDReply(t, in.Operations, [][]byte{{1, 1}, nil}, []int32{2, -5}, -5, 0)
	_, got, err := exchangeRead(t, ctx, o, peer, in, m)
	var server *Error
	if !errors.As(err, &server) || server.Code != -5 || !bytes.Equal(got.RawData, []byte{1, 1}) || len(got.Operations) != 2 {
		t.Fatal(got, err)
	}
	prefix, failed := got.Operations[0], got.Operations[1]
	if prefix.Result != 2 || !bytes.Equal(prefix.Data, []byte{1, 1}) || failed.Result != -5 || len(failed.Data) != 0 {
		t.Fatal(got)
	}
	peer.requireNoRequest(t, o)
}
