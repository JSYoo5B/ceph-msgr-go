package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestOSDSharedHandleTargetLimitsAndSetupContext(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	cancel() // The setup context does not own the established connection.
	other, err := Open(context.Background(), c, Target{Address: "v2:192.0.2.1:6804/0"})
	if err != nil || other != o || dials.Load() != 1 {
		t.Fatal("OSD sharing", err, dials.Load())
	}
	if _, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6805"}); !errors.Is(err, ErrTargetChanged) {
		t.Fatal(err)
	}
	if _, err := Open(context.Background(), c, Target{ID: 1, Address: "192.0.2.1:6804"}); !errors.Is(err, ErrConnectionLimit) {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		reply, err := o.Request(context.Background(), osdTestRequest())
		if err == nil && (reply.Transaction != 1 || reply.GlobalID != 42 || reply.RawData[0] != 42) {
			err = errors.New("OSD reply metadata lost")
		}
		result <- err
	}()
	first := peer.next(t)
	peer.reply(t, first)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	<-peer.done
	o, err = Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer = nextOSDPeer(t, peers)
	go func() { _, err := o.Request(context.Background(), osdTestRequest()); result <- err }()
	second := peer.next(t)
	if second.Transaction <= first.Transaction {
		t.Fatal("OSD request ID restarted across connection", first.Transaction, second.Transaction)
	}
	peer.reply(t, second)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if _, err := o.Request(context.Background(), osdTestRequest()); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("parent close", err)
	}
}

func TestOSDCancelSentRequestAndConsumeLateReply(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := o.Request(ctx, osdTestRequest()); result <- err }()
	first := peer.next(t)
	cancel()
	err = <-result
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) {
		t.Fatal("sent cancellation lost uncertainty", err)
	}
	peer.reply(t, first)
	go func() { _, err := o.Request(context.Background(), osdTestRequest()); result <- err }()
	second := peer.next(t)
	peer.reply(t, second)
	if err := <-result; err != nil {
		t.Fatal("late reply damaged other call", err)
	}
}

func TestOSDDisabledAndInvalidTargetsDoNotDial(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	refOf(c).options.EnableOSD = false
	if _, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"}); !errors.Is(err, control.ErrOSDDisabled) {
		t.Fatal(err)
	}
	refOf(c).options.EnableOSD = true
	for _, target := range []Target{{ID: -1, Address: "192.0.2.1:6804"}, {Address: "v1:192.0.2.1:6804"}, {Address: "osd.example:6804"}} {
		if _, err := Open(context.Background(), c, target); err == nil {
			t.Fatal("invalid OSD target", target)
		}
	}
	if dials.Load() != 0 || len(peers) != 0 {
		t.Fatal("preflight contacted OSD")
	}
}

func TestOSDReleaseRequests(t *testing.T) {
	for _, pair := range [][2]byte{{17, 17}, {18, 18}, {19, 19}, {20, 20}, {21, 21}, {19, 18}, {18, 19}} {
		mon, osd := pair[0], pair[1]
		t.Run(fmt.Sprintf("mon%d-osd%d", mon, osd), func(t *testing.T) {
			profile := control.OSDProfileReplicatedPGReplyV8
			if mon >= 19 {
				profile = control.OSDProfileReplicatedPGRequestV9ReplyV8
			}
			c, peers, dials := osdCluster(t, mon, osd, profile)
			ctx := osdTestContext(t)
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if mon >= 19 && osd < 19 {
				if o != nil || !errors.Is(err, ceph.ErrFeatures) || dials.Load() != 1 {
					t.Fatal("OSD missing SERVER_SQUID", err, dials.Load())
				}
				// Only a fresh client can select v8 against the same peer.
				profile = control.OSDProfileReplicatedPGReplyV8
				c, peers, dials = osdCluster(t, mon, osd, profile)
				o, err = Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := o.PeerSupported(); got != clienttest.Profile(osd).Supported || got == o.features {
				t.Fatalf("OSD %d supported %#x negotiated %#x", osd, got, o.features)
			}
			peer := nextOSDPeer(t, peers)
			input := backoffTransportRequest()
			input.Object.Name = "object"
			input.Placement.PG.Seed = 7
			done := clienttest.Go(func() (Reply, error) { return o.Request(ctx, input) })
			sent := peer.next(t)
			assertReplicatedRequestProfile(t, profile, sent)
			reply := replyV8ProfileMessage(input, [][]byte{{42}}, []int32{0}, 0, cephosd.FlagAck|cephosd.FlagOnDisk, false)
			reply.Transaction = sent.Transaction
			if err := peer.writeMessage(reply); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-done:
				if got.Err != nil || !bytes.Equal(got.Value.RawData, []byte{42}) || got.Value.Submission.Transaction != sent.Transaction || dials.Load() != 1 {
					t.Fatal(got)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
