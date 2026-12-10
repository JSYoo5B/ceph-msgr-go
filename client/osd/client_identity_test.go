package osd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestFencedClientStaysFencedAcrossOSDReopen checks what a fenced client
// reports. The synthetic OSD answers OSDBlocklisted, as the pinned
// PrimaryLogPG::do_op answers a request whose source address the map
// blocklists. The client returns that known refusal with the raw reply and
// sends nothing again; a handle opened after Close presents the same address,
// so its request is refused the same way. A request sent and then cut off by
// Close keeps its unknown outcome.
func TestFencedClientStaysFencedAcrossOSDReopen(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := OSDTarget{ID: 0, Address: "192.0.2.1:6804"}
	refusedOn := func(o *OSDConnection, peer *osdTestPeer) OSDReply {
		t.Helper()
		type outcome struct {
			reply OSDReply
			err   error
		}
		done := make(chan outcome, 1)
		go func() { r, err := o.Request(ctx, osdTestRequest()); done <- outcome{r, err} }()
		request := peer.next(t)
		peer.replyCode(t, request, OSDBlocklisted)
		got := <-done
		var osdErr *OSDError
		if !errors.As(got.err, &osdErr) || osdErr.Code != OSDBlocklisted || got.reply.Code != OSDBlocklisted || got.reply.Transaction != request.Transaction || len(got.reply.RawFront) == 0 {
			t.Fatalf("blocklisted refusal not returned as a known result: %+v %v", got.reply, got.err)
		}
		select {
		case again := <-peer.requests:
			t.Fatal("refused request sent again", again.Transaction)
		case <-time.After(100 * time.Millisecond):
		}
		return got.reply
	}
	first, err := OpenOSD(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	peer1 := <-peers
	refusedOn(first, peer1)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := OpenOSD(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	peer2 := <-peers
	refusedOn(second, peer2)
	if peer1.nonce == 0 || peer2.nonce != peer1.nonce || peer2.nonce != c.Snapshot().AddressNonce || peer2.globalSeq <= peer1.globalSeq {
		t.Fatalf("reopened OSD connection changed the fenced identity: nonce %d then %d (client %d), global sequence %d then %d",
			peer1.nonce, peer2.nonce, c.Snapshot().AddressNonce, peer1.globalSeq, peer2.globalSeq)
	}
	pending := make(chan error, 1)
	go func() { _, err := second.Request(ctx, osdTestRequest()); pending <- err }()
	peer2.next(t)
	second.Close()
	var unknown *messenger.OutcomeUnknownError
	if err := <-pending; !errors.As(err, &unknown) {
		t.Fatal("a sent request cut off by Close lost its unknown outcome", err)
	}
	if dials.Load() != 2 {
		t.Fatal("unexpected OSD dials", dials.Load())
	}
}
