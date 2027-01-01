package mds

import (
	"bytes"
	"context"
	"errors"
	"net"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The MDS role's OSD sessions against a synthetic OSD: the identity
// they present, the operation subset, TIDs from one daemon counter, native
// replies through the CLIENT OSD session's checks, raw delivery of unsolicited
// messages and the not-sent and unknown outcomes. The stock OSD is the
// integration test's (TestCephMDSRoleObjectTrafficIntegration).

type fakeMDSOSD struct {
	vectorPeer bool
	mu         sync.Mutex
	idents     []daemontest.ClientIdent
	seqs       []uint64
	hello      []uint8
	requests   chan message.Message
	conns      chan *daemontest.FakeMonConn
}

func (o *fakeMDSOSD) serve(conn net.Conn, osdID uint64) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var ident daemontest.ClientIdent
	cfg := clienttest.Peer{Role: uint8(ceph.EntityTypeOSD), ClientID: 50, ID: osdID, ServerFeatures: policy.MDSOSDFeatures,
		HelloEntity:     func(e uint8) { o.mu.Lock(); o.hello = append(o.hello, e); o.mu.Unlock() },
		ClientAddresses: func(a []ceph.Address) { ident.Addresses = a },
		ClientGlobalSeq: func(g uint64) { o.mu.Lock(); o.seqs = append(o.seqs, g); o.mu.Unlock() },
		ClientName:      func(n, s, r uint64) { ident.Name, ident.Supported, ident.Required = n, s, r }}
	if o.vectorPeer {
		cfg.ServerFeatures &^= policy.DaemonOSDMapAdmissionFeatures | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc
	}
	r, w, err := clienttest.Authenticate(conn, cfg)
	if err != nil {
		return err
	}
	o.mu.Lock()
	o.idents = append(o.idents, ident)
	o.mu.Unlock()
	var sequence uint64
	var wmu sync.Mutex
	o.conns <- &daemontest.FakeMonConn{Conn: conn, Send: func(m message.Message) error {
		wmu.Lock()
		defer wmu.Unlock()
		sequence++
		m.Sequence = sequence
		return w.Write(transport.MessageFrame(m))
	}}
	for {
		frame, err := r.Read()
		if err != nil {
			return err
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return err
		}
		o.requests <- m
	}
}

func dialTestMDSWithOSD(t *testing.T, fakeOSD *fakeMDSOSD, dials *atomic.Int32) *Daemon {
	t.Helper()
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) {
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.1:6804" {
				return monitors(ctx, network, endpoint)
			}
			dials.Add(1)
			client, peer := net.Pipe()
			peertest.Run(t, peer, func() error { return fakeOSD.serve(peer, 3) })
			return client, nil
		}
	})
	f.Next(t)
	return d
}

func mdsObjectCallRequest() osd.Request {
	return osd.Request{ClientIncarnation: 1, MapEpoch: 11,
		Object:     osd.Object{Pool: 7, Name: "call-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344},
		Operations: []osd.Operation{{Code: osd.Call, Data: []byte("Tester"), Class: osd.ClassInput{Class: "hello", Method: "say_hello", Mode: osd.CallRead, MaxOutputBytes: 64}}}}
}

func TestMDSObjectSessionPresentsTheRankAndCarriesNativeReplies(t *testing.T) {
	fake := &fakeMDSOSD{requests: make(chan message.Message, 8), conns: make(chan *daemontest.FakeMonConn, 4)}
	var dials atomic.Int32
	d := dialTestMDSWithOSD(t, fake, &dials)
	if err := d.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.OpenOSD(ctx, osd.Target{ID: -1, Address: "192.0.2.1:6804"}); err == nil {
		t.Fatal("OSD session with a negative ID")
	}
	s, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := clienttest.Receive(t, fake.conns)
	fake.mu.Lock()
	hello, idents := append([]uint8(nil), fake.hello...), append([]daemontest.ClientIdent(nil), fake.idents...)
	fake.mu.Unlock()
	want := daemontest.ClientIdent{Addresses: slices.Clone(testMDSAddresses), Name: 1, Supported: policy.MDSOSDFeatures, Required: policy.MDSOSDRequiredFeatures}
	if !reflect.DeepEqual(hello, []uint8{uint8(ceph.EntityTypeMDS)}) || len(idents) != 1 || !reflect.DeepEqual(idents[0], want) {
		t.Fatalf("OSD session identity %v %+v", hello, idents)
	}
	if s.MessengerName() != 1 || s.Generation() != 1 || s.Features() != policy.MDSOSDFeatures || s.Target().ID != 3 {
		t.Fatal("session", s.MessengerName(), s.Generation(), s.Features(), s.Target())
	}
	// A later name change does not rename the open session.
	if err := d.SetMessengerName(2); err != nil || s.MessengerName() != 1 {
		t.Fatal("open session renamed", s.MessengerName())
	}

	// Operations outside the subset, placement, resubmission and cache-tier
	// flags are refused before anything is sent.
	for _, bad := range []osd.Request{
		{MapEpoch: 1, Object: osd.Object{Pool: 1, Name: "x"}, Operations: []osd.Operation{{Code: osd.Append, Data: []byte("a")}}},
		{MapEpoch: 1, Object: osd.Object{Pool: 1, Name: "x"}, Operations: []osd.Operation{{Code: osd.Read, Length: 1}}, Placement: &osd.Placement{}},
		{MapEpoch: 1, Object: osd.Object{Pool: 1, Name: "x"}, Operations: []osd.Operation{{Code: osd.Read, Length: 1}}, RetryAttempt: 1},
		{MapEpoch: 1, Object: osd.Object{Pool: 1, Name: "x"}, Operations: []osd.Operation{{Code: osd.Read, Length: 1}}, IgnoreCache: true},
	} {
		if _, err := s.Request(ctx, bad); !errors.Is(err, cephosd.ErrOperation) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal("refused request", bad, err)
		}
	}

	front, data := prototest.HexFile(t, "../../internal/proto/osd/testdata/call-native-reply-v6-read-output.front.hex"), prototest.HexFile(t, "../../internal/proto/osd/testdata/call-native-reply-v6-read-output.data.hex")
	type response struct {
		reply osd.Reply
		err   error
	}
	finished := make(chan response, 1)
	go func() { r, err := s.Request(ctx, mdsObjectCallRequest()); finished <- response{r, err} }()
	var request message.Message
	select {
	case request = <-fake.requests:
	case <-ctx.Done():
		t.Fatal("no request")
	}
	if request.Type != ceph.OSDOpMessage || request.Version != 6 || request.Transaction != 1 {
		t.Fatal("request envelope", request.Type, request.Version, request.Transaction)
	}
	// An unsolicited OSDMap is delivered raw, before the reply.
	if err := peer.Send(message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3, Front: []byte{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	if err := peer.Send(message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: front, Data: data}); err != nil {
		t.Fatal(err)
	}
	got := clienttest.Receive(t, finished)
	if got.err != nil || got.reply.Submission != (osd.Submission{Transaction: 1, GlobalID: 50, ClientIncarnation: 1, MapEpoch: 11}) ||
		got.reply.Object != "call-codec" || len(got.reply.Operations) != 1 || string(got.reply.Operations[0].Data) != "Hello, Tester!" ||
		!bytes.Equal(got.reply.RawFront, front) {
		t.Fatal("native reply", got.reply, got.err)
	}
	unsolicited, err := s.Next(ctx)
	if err != nil || unsolicited.Peer != uint8(ceph.EntityTypeOSD) || unsolicited.Type != ceph.OSDMapMessage || !bytes.Equal(unsolicited.Front, []byte{1, 2, 3}) || unsolicited.Generation != 1 {
		t.Fatal("unsolicited delivery", unsolicited, err)
	}

	// A second session of the daemon continues the same TID counter.
	s2, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer2 := clienttest.Receive(t, fake.conns)
	if s2.MessengerName() != 2 || s2.Generation() != 2 {
		t.Fatal("second session", s2.MessengerName(), s2.Generation())
	}
	go func() { r, err := s2.Request(ctx, mdsObjectCallRequest()); finished <- response{r, err} }()
	request = clienttest.Receive(t, fake.requests)
	if request.Transaction != 2 {
		t.Fatal("daemon TID counter", request.Transaction)
	}
	// The connection breaks after the request was written: the outcome is
	// unknown and nothing is repeated.
	_ = peer2.Conn.Close()
	got = clienttest.Receive(t, finished)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || errors.Is(got.err, messenger.ErrNotSent) || got.reply.Submission.Transaction != 2 {
		t.Fatal("lost request outcome", got.err, got.reply.Submission)
	}
	select {
	case <-s2.Done():
	case <-ctx.Done():
		t.Fatal("OSD session did not terminate", ctx.Err())
	}
	if _, err := s2.Request(ctx, mdsObjectCallRequest()); !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, ErrPeerExpired) {
		t.Fatal("request on an ended session", err)
	}
	if _, err := s2.Next(ctx); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("next on an ended session", err)
	}
	select {
	case replay := <-fake.requests:
		t.Fatal("request repeated", replay.Transaction)
	default:
	}
	if dials.Load() != 2 {
		t.Fatal("automatic reconnection", dials.Load())
	}
	// The daemon's OSD sessions present an increasing CLIENT_IDENT global
	// sequence: a stock OSD drops a replacement below the existing one.
	fake.mu.Lock()
	seqs := slices.Clone(fake.seqs)
	fake.mu.Unlock()
	if len(seqs) != 2 || seqs[1] <= seqs[0] {
		t.Fatal("OSD session global sequences", seqs)
	}

	// A negative OSD result is a known refusal with the reply.
	refusalFront := prototest.HexFile(t, "../../internal/proto/osd/testdata/call-native-reply-v6-eopnotsupp.front.hex")
	go func() {
		r, err := s.Request(ctx, osd.Request{ClientIncarnation: 1, MapEpoch: 11,
			Object:     osd.Object{Pool: 7, Name: "call-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344},
			Operations: []osd.Operation{{Code: osd.Call, Data: []byte(""), Class: osd.ClassInput{Class: "hello", Method: "nope", Mode: osd.CallRead, MaxOutputBytes: 64}}}})
		finished <- response{r, err}
	}()
	request = clienttest.Receive(t, fake.requests)
	if err := peer.Send(message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: refusalFront}); err != nil {
		t.Fatal(err)
	}
	got = clienttest.Receive(t, finished)
	var server *osd.Error
	if !errors.As(got.err, &server) || server.Code != -95 || errors.As(got.err, &unknown) {
		t.Fatal("known refusal", got.err)
	}
	if err := s.Close(); err != nil || s.Err() == nil {
		t.Fatal("close", s.Err())
	}
}

// TestMDSObjectRequestsAreAdmittedByMaxInFlight holds a synthetic OSD that
// reads requests and never answers. With MaxInFlight 2, two requests are
// sent and outstanding; a third is neither encoded nor sent and returns
// its ctx error; a reply, a cancellation after the write and the session's
// end each release their slot, and a request queued for a slot when the
// session ends returns ErrPeerExpired.
func TestMDSObjectRequestsAreAdmittedByMaxInFlight(t *testing.T) {
	synctest.Test(t, testObjectSlotAdmission)
}
func testObjectSlotAdmission(t *testing.T) {
	fake := &fakeMDSOSD{requests: make(chan message.Message, 16), conns: make(chan *daemontest.FakeMonConn, 4)}
	var dials atomic.Int32
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) {
		o.MaxInFlight = 2
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.1:6804" {
				return monitors(ctx, network, endpoint)
			}
			dials.Add(1)
			client, peer := net.Pipe()
			peertest.Run(t, peer, func() error { return fake.serve(peer, 3) })
			return client, nil
		}
	})
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := clienttest.Receive(t, fake.conns)
	type response struct {
		reply osd.Reply
		err   error
	}
	start := func(ctx context.Context) chan response {
		done := make(chan response, 1)
		go func() { r, err := s.Request(ctx, mdsObjectCallRequest()); done <- response{r, err} }()
		return done
	}
	sent := func() message.Message {
		t.Helper()
		select {
		case m := <-fake.requests:
			return m
		case <-time.After(5 * time.Second):
			t.Fatal("request not sent")
		}
		return message.Message{}
	}
	notSent := func() {
		t.Helper()
		synctest.Wait()
		if got := d.objects.InFlight(); got != 2 {
			t.Fatal("occupied slots", got)
		}
		select {
		case m := <-fake.requests:
			t.Fatal("request beyond MaxInFlight sent", m.Transaction)
		default:
		}
	}

	first := start(ctx)
	firstSent := sent()
	cancelSecond, stopSecond := context.WithCancel(ctx)
	second := start(cancelSecond)
	sent()
	short, stopShort := context.WithTimeout(ctx, 50*time.Millisecond)
	if _, err := s.Request(short, mdsObjectCallRequest()); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("request beyond MaxInFlight", err)
	}
	stopShort()
	notSent()

	// A reply releases the first slot.
	third := start(ctx)
	notSent()
	front, data := prototest.HexFile(t, "../../internal/proto/osd/testdata/call-native-reply-v6-read-output.front.hex"), prototest.HexFile(t, "../../internal/proto/osd/testdata/call-native-reply-v6-read-output.data.hex")
	if err := peer.Send(message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: firstSent.Transaction, Front: front, Data: data}); err != nil {
		t.Fatal(err)
	}
	if got := clienttest.Receive(t, first); got.err != nil {
		t.Fatal("answered request", got.err)
	}
	sent()

	// Cancelling a sent request releases its slot with an unknown outcome.
	fourth := start(ctx)
	notSent()
	stopSecond()
	var unknown *messenger.OutcomeUnknownError
	if got := clienttest.Receive(t, second); !errors.As(got.err, &unknown) {
		t.Fatal("cancelled sent request", got.err)
	}
	sent()

	// The session's end releases the outstanding slots and ends a request
	// queued for one.
	fifth := start(ctx)
	notSent()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []chan response{third, fourth} {
		if got := clienttest.Receive(t, c); !errors.As(got.err, &unknown) {
			t.Fatal("outstanding request at close", got.err)
		}
	}
	if got := clienttest.Receive(t, fifth); !errors.Is(got.err, ErrPeerExpired) || !errors.Is(got.err, messenger.ErrNotSent) {
		t.Fatal("request queued at close", got.err)
	}
	if n := d.objects.InFlight(); n != 0 {
		t.Fatal("slots held after close", n)
	}
	// A new session of the daemon gets every slot again.
	s2, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(s2)
	clienttest.Receive(t, fake.conns)
	for range 2 {
		go func() { _, _ = s2.Request(ctx, mdsObjectCallRequest()) }()
	}
	sent()
	sent()
}

// TestMDSObjectSessionInboundIsBounded fills an OSD session's queue of
// messages that answer no request past MaxInboundBytes: the session ends
// with ErrInboundOverflow and the daemon stays open.
func TestMDSObjectSessionInboundIsBounded(t *testing.T) {
	fake := &fakeMDSOSD{requests: make(chan message.Message, 4), conns: make(chan *daemontest.FakeMonConn, 2)}
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) {
		o.MaxFrameSize, o.MaxInboundBytes = 4096, 4096
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.1:6804" {
				return monitors(ctx, network, endpoint)
			}
			client, peer := net.Pipe()
			peertest.Run(t, peer, func() error { return fake.serve(peer, 3) })
			return client, nil
		}
	})
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := clienttest.Receive(t, fake.conns)
	for range 2 {
		if err := peer.Send(message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3, Front: make([]byte, 1000)}); err != nil {
			break
		}
	}
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal("inbound bound not enforced")
	}
	if !errors.Is(s.Err(), ErrInboundOverflow) {
		t.Fatal("session end", s.Err())
	}
	if _, err := s.Next(ctx); err != nil {
		t.Fatal("the message admitted before the overflow", err)
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, ErrInboundOverflow) {
		t.Fatal("next after the overflow", err)
	}
	if d.State().Closed || d.State().Err != nil {
		t.Fatal("daemon ended with its OSD session")
	}
}

func TestMDSObjectCallRejectedBeforeWrite(t *testing.T) {
	fake := &fakeMDSOSD{requests: make(chan message.Message, 1), conns: make(chan *daemontest.FakeMonConn, 1)}
	d := dialTestMDSWithOSD(t, fake, new(atomic.Int32))
	ctx := daemontest.Bounded(t)
	s, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	d.objects.Transactions.Store(^uint64(0))
	reply, err := s.Request(ctx, mdsObjectCallRequest())
	if !errors.Is(err, messenger.ErrNotSent) || errors.Is(err, ErrPeerExpired) || reply.Submission.Transaction != 0 {
		t.Fatalf("exhausted transaction counter: %+v, %v", reply.Submission, err)
	}
}
