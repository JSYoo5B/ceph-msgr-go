package osd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestOSDWatcherLocalRejectionNeverSends(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	for _, tc := range []struct {
		edit func(*Request)
		want error
	}{
		{func(r *Request) { r.Operations[0].ListWatchers.MaxOutputBytes = 0 }, cephosd.ErrRequest},
		{func(r *Request) { r.Operations[0].Flags = FailOK }, cephosd.ErrOperation},
		{func(r *Request) { r.ReadSnapshot = 4 }, cephosd.ErrRequest},
		{func(r *Request) { r.SnapContext = SnapContext{Sequence: 4} }, cephosd.ErrRequest},
		{func(r *Request) { r.Operations = append(r.Operations, Operation{Code: Stat}) }, cephosd.ErrOperation},
	} {
		edit := tc.edit
		input := osdValidationRequest()
		input.ModificationTime = Time{}
		input.Operations = []Operation{{Code: ListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 512}}}
		edit(&input)
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(osdTestContext(t), input)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatal("invalid watcher request submitted", err)
		}
		peer.requireNoRequest(t, o)
	}
}

func watcherTestData() []byte {
	item := wire.Encoder{}
	item.U8(8)
	item.U64(77)
	item.U64(123)
	item.U32(37)
	codec.EncodeAddress(&item, ceph.Address{Type: 2, Nonce: 456})
	body := wire.Encoder{}
	body.U32(1)
	body.Struct(2, 1, item.Data)
	out := wire.Encoder{}
	out.Struct(1, 1, body.Data)
	return out.Data
}

func TestOSDWatcherPublicResultAndMalformedResponse(t *testing.T) {
	for _, kind := range []string{"valid", "malformed", "budget", "union", "refusal"} {
		t.Run(kind, func(t *testing.T) {
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			data := watcherTestData()
			input := osdValidationRequest()
			input.ModificationTime = Time{}
			input.Operations = []Operation{{Code: ListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 512}}}
			if kind == "budget" {
				input.Operations[0].ListWatchers.MaxOutputBytes = 10
			}
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { r, e := o.Request(ctx, input); done <- response{r, e} }()
			request := peer.next(t)
			op := Operation{Code: ListWatchers}
			code := int32(0)
			if kind == "malformed" {
				data = data[:len(data)-1]
			}
			if kind == "union" {
				op.Length = 1
			}
			if kind == "refusal" {
				data = nil
				code = -13
			}
			reply := syntheticOSDReply(t, []Operation{op}, [][]byte{data}, []int32{code}, code, uint64(cephosd.FlagOnDisk|cephosd.FlagAck))
			reply.Transaction = request.Transaction
			_ = peer.writeMessage(reply)
			got := clienttest.Receive(t, done)
			switch kind {
			case "valid":
				if got.err != nil || len(got.reply.Operations[0].Watchers) != 1 {
					t.Fatal(got.err)
				}
				w := got.reply.Operations[0].Watchers[0]
				if w.NameNumber != 77 || w.Cookie != 123 || w.TimeoutSeconds != 37 || w.Address.Nonce != 456 || w.Address.Endpoint.IsValid() || string(got.reply.RawData) != string(data) {
					t.Fatal("watcher metadata lost", w)
				}
			case "refusal":
				var server *Error
				if !errors.As(got.err, &server) || server.Code != -13 {
					t.Fatal(got.err)
				}
			default:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) {
					t.Fatal("invalid listing completed", got.err)
				}
			}
			peer.requireNoRequest(t, o)
			_ = o.Close()
			if dials.Load() != 1 {
				t.Fatal("listing reconnected")
			}
		})
	}
}

// The public path uses the fresh native request and response envelopes of the
// five watchers-native-* vectors (IPv4/IPv6 entries, maximum cookie, empty list
// and EACCES/ENOENT; regenerate with `encode-osd-watchers`, see runNativeEncoder
// in integration/fixture; provenance in
// internal/proto/osd/testdata/watchers-native-provenance.json). The native watcher-list
// encoder produced the output; Go supplies only logical inputs. The refusals are
// logical inputs, not daemon permission evidence, and this peer is synthetic.
func TestOSDWatcherPublicWireMatchesFreshNative(t *testing.T) {
	for _, name := range []string{"populated", "empty", "enoent", "eacces"} {
		t.Run(name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			input := Request{ClientIncarnation: 1, MapEpoch: 11, Object: Object{Pool: 7, Name: "watchers-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344}, Operations: []Operation{{Code: ListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 512}}}}
			type response struct {
				r Reply
				e error
			}
			done := make(chan response, 1)
			go func() { r, e := o.Request(ctx, input); done <- response{r, e} }()
			request := peer.next(t)
			if string(request.Front) != string(nativeAllocHintFixture(t, "watchers-native-request-v6-list", "front")) || len(request.Data) != 0 {
				t.Fatal("public request differs from native")
			}
			front := nativeAllocHintFixture(t, "watchers-native-reply-v6-"+name, "front")
			data := nativeAllocHintFixture(t, "watchers-native-reply-v6-"+name, "data")
			reply := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: front, Data: data}
			_ = peer.writeMessage(reply)
			got := clienttest.Receive(t, done)
			var server *Error
			if name == "enoent" || name == "eacces" {
				code := int32(-2)
				if name == "eacces" {
					code = -13
				}
				if !errors.As(got.e, &server) || server.Code != code || got.r.Code != code {
					t.Fatal(got.e)
				}
			} else if got.e != nil {
				t.Fatal(got.e)
			}
			if string(got.r.RawFront) != string(front) || string(got.r.RawData) != string(data) || got.r.Submission.Transaction != request.Transaction {
				t.Fatal("raw reply or identity lost")
			}
			if name == "populated" && (len(got.r.Operations[0].Watchers) != 2 || got.r.Operations[0].Watchers[1].Cookie != ^uint64(0) || got.r.Operations[0].Watchers[1].Address.Endpoint.String() != "[2001:db8::2]:6801") {
				t.Fatal("native public watcher conversion differs")
			}
		})
	}
}

func TestOSDWatcherPendingCancellationAndCloseDoNotReplay(t *testing.T) {
	for _, closeConnection := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "close"}[closeConnection], func(t *testing.T) {
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithCancel(osdTestContext(t))
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			input := osdValidationRequest()
			input.ModificationTime = Time{}
			input.Operations = []Operation{{Code: ListWatchers, ListWatchers: ListWatchersInput{MaxOutputBytes: 512}}}
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { r, e := o.Request(ctx, input); done <- response{r, e} }()
			sent := peer.next(t)
			if closeConnection {
				_ = o.Close()
			} else {
				cancel()
			}
			select {
			case got := <-done:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || got.reply.Submission.Transaction != sent.Transaction {
					t.Fatal("pending listing lost identity/cause", got.err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("listing remained pending")
			}
			peer.requireNoRequest(t, o)
			_ = o.Close()
			if dials.Load() != 1 {
				t.Fatal("listing reconnected")
			}
		})
	}
}
