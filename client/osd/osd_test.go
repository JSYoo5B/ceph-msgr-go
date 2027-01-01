package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type osdTestPeer struct {
	features   uint64
	credential []byte
	conn       net.Conn
	writer     *transport.Writer
	requests   chan message.Message
	done       chan struct{}
	seq        uint64
	// nonce and globalSeq are the client's ClientIdent address nonce and
	// global sequence, set before the first request is delivered.
	nonce     uint32
	globalSeq uint64
}

func (p *osdTestPeer) serve() error {
	defer close(p.done)
	defer cleanuptest.Close(p.conn)
	r, w, err := clienttest.Authenticate(p.conn, clienttest.Peer{Role: 4, ServerFeatures: p.features, Credential: p.credential,
		ClientAddresses: func(addresses []ceph.Address) {
			if len(addresses) == 1 {
				p.nonce = addresses[0].Nonce
			}
		},
		ClientGlobalSeq: func(globalSeq uint64) { p.globalSeq = globalSeq }})
	if err != nil {
		return err
	}
	p.writer = w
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
		select {
		case p.requests <- m:
		case <-p.done:
			return nil
		}
	}
}

func (p *osdTestPeer) next(t *testing.T) message.Message {
	t.Helper()
	select {
	case m := <-p.requests:
		return m
	case <-time.After(3 * time.Second):
		t.Fatal("OSD request did not arrive")
	}
	return message.Message{}
}

func (p *osdTestPeer) reply(t *testing.T, request message.Message) {
	t.Helper()
	p.replyCode(t, request, 0)
}

// replyCode answers request with the request-level result code.
func (p *osdTestPeer) replyCode(t *testing.T, request message.Message, code int32) {
	t.Helper()
	// Synthetic reply for lifetime/correlation tests, not an interoperability
	// oracle. Independent native object results are checked by integration tests.
	var data []byte
	if code >= 0 {
		data = []byte{42}
	}
	e := wire.Encoder{}
	e.String("object")
	e.U8(1)
	e.U64(1)
	e.U32(0)
	e.U32(^uint32(0))
	e.U64(4)
	e.U32(uint32(code))
	e.U64(0)
	e.U32(0)
	e.U32(5)
	e.U32(1)
	e.U16(uint16(Read))
	e.U32(0)
	e.U64(0)
	e.U64(1)
	e.U64(0)
	e.U32(0)
	e.U32(uint32(len(data)))
	e.U32(0)
	e.U32(0)
	e.U64(0)
	e.U32(0)
	e.U64(0)
	locator := wire.Encoder{}
	locator.U64(^uint64(0))
	locator.U32(^uint32(0))
	locator.String("")
	locator.String("")
	locator.U64(^uint64(0))
	redirect := wire.Encoder{}
	redirect.Struct(6, 3, locator.Data)
	redirect.String("")
	redirect.Bytes(nil)
	e.Struct(1, 1, redirect.Data)
	e.U64(0)
	e.U64(0)
	e.U64(0)
	p.seq++
	m := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2,
		Transaction: request.Transaction, Sequence: p.seq, Front: e.Data, Data: data}
	if err := p.writer.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
}

func osdTestClient(t *testing.T) (*control.Client, <-chan *osdTestPeer, *atomic.Uint32) {
	t.Helper()
	// Native request vectors pin the narrow object-hash feature set.
	return osdCluster(t, 20, 0, control.OSDProfileObjectHash)
}
func osdCluster(t *testing.T, mon, osd byte, profile control.OSDProfile) (*control.Client, <-chan *osdTestPeer, *atomic.Uint32) {
	t.Helper()
	var features uint64
	if osd != 0 {
		features = clienttest.Profile(osd).Supported
	}
	options := controltest.Options(t, mon, [16]byte{1})
	key, credential := clienttest.AESCredential(t)
	options.Key, options.OSDProfile = key, profile
	options.EnableOSD, options.MaxOSDConnections = true, 1
	peers := make(chan *osdTestPeer, 4)
	var dials atomic.Uint32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, server := net.Pipe()
		if endpoint == "192.0.2.1:6804" {
			dials.Add(1)
			peer := &osdTestPeer{features: features, credential: credential, conn: server, requests: make(chan message.Message, 8), done: make(chan struct{})}
			peers <- peer
			peertest.Run(t, server, peer.serve)
		} else {
			clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: mon, ServerFeatures: clienttest.Profile(mon).Supported, Credential: credential, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD})
		}
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, peers, &dials
}

func osdTestRequest() Request {
	return Request{MapEpoch: 5, Object: Object{Pool: 1, Name: "object"}, Operations: []Operation{{Code: Read, Length: 1}}}
}

func TestOSDSharedHandleTargetLimitsAndSetupContext(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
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
	peer = <-peers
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
	peer := <-peers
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

// The marker follows all work queued before the call returned. A terminal
// session cannot write a marker, so join its reader before inspecting the queue.
func (p *osdTestPeer) requireNoRequest(t *testing.T, o *Connection) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o.client.core.Mu.Lock()
	s := o.session
	o.client.core.Mu.Unlock()
	marker := message.Message{Type: 0xffff, Version: 1, Front: []byte("barrier")}
	if s != nil && s.Err() == nil {
		if err := s.SendControl(ctx, marker); err == nil {
			select {
			case m := <-p.requests:
				if m.Type != marker.Type || string(m.Front) != "barrier" {
					t.Fatalf("unexpected OSD frame before barrier, type %d transaction %d", m.Type, m.Transaction)
				}
				return
			case <-p.done:
			case <-ctx.Done():
				t.Fatal("waiting for OSD barrier", ctx.Err())
			}
		} else if s.Err() == nil {
			t.Fatal("queue OSD barrier", err)
		}
	}
	select {
	case <-p.done:
	case <-ctx.Done():
		t.Fatal("waiting for OSD peer shutdown", ctx.Err())
	}
	select {
	case m := <-p.requests:
		t.Fatalf("unexpected OSD frame at shutdown, type %d transaction %d", m.Type, m.Transaction)
	default:
	}
}

func osdTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func nextOSDPeer(t *testing.T, peers <-chan *osdTestPeer) *osdTestPeer {
	t.Helper()
	select {
	case p := <-peers:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("no OSD peer")
	}
	return nil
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
			if err := osdMapsWrite(peer, reply); err != nil {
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
