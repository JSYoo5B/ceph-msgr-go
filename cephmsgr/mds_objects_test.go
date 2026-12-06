package cephmsgr

import (
	"bytes"
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// The MDS role's OSD sessions (part 3) against a synthetic OSD: the identity
// they present, the operation subset, TIDs from one daemon counter, native
// replies through the CLIENT OSD session's checks, raw delivery of unsolicited
// messages and the not-sent and unknown outcomes. The stock OSD is the
// integration test's (integration/mds_role_objects_test.go).

type fakeMDSOSD struct {
	mu       sync.Mutex
	idents   []fakeClientIdent
	hello    []uint8
	requests chan msgr.MessageData
	conns    chan *fakeMgrMonConn
}

func (o *fakeMDSOSD) serve(conn net.Conn, osdID uint64) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	var ident fakeClientIdent
	cfg := peerConfig{role: entityOSDPeer, clientID: 50, id: osdID, serverFeatures: session.MDSOSDFeatures,
		helloEntity:     func(e uint8) { o.mu.Lock(); o.hello = append(o.hello, e); o.mu.Unlock() },
		clientAddresses: func(a []msgr.Address) { ident.addresses = a },
		clientName:      func(n, s, r uint64) { ident.name, ident.supported, ident.required = n, s, r }}
	r, w, err := mockAuthenticate(conn, cfg)
	if err != nil {
		return
	}
	o.mu.Lock()
	o.idents = append(o.idents, ident)
	o.mu.Unlock()
	var sequence uint64
	var wmu sync.Mutex
	o.conns <- &fakeMgrMonConn{conn: conn, send: func(m msgr.MessageData) error {
		wmu.Lock()
		defer wmu.Unlock()
		sequence++
		m.Sequence = sequence
		return w.Write(m.Frame())
	}}
	for {
		frame, err := r.Read()
		if err != nil {
			return
		}
		if frame.Tag != msgr.Message {
			continue
		}
		m, err := msgr.DecodeMessage(frame)
		if err != nil {
			return
		}
		o.requests <- m
	}
}

func dialTestMDSWithOSD(t *testing.T, osd *fakeMDSOSD, dials *atomic.Int32) *MDSDaemon {
	t.Helper()
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *MDSDaemonOptions) {
		monitors := o.DialContext
		o.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != "192.0.2.1:6804" {
				return monitors(ctx, network, endpoint)
			}
			dials.Add(1)
			client, peer := net.Pipe()
			go osd.serve(peer, 3)
			return client, nil
		}
	})
	f.next(t)
	return d
}

func mdsObjectCallRequest() OSDRequest {
	return OSDRequest{ClientIncarnation: 1, MapEpoch: 11,
		Object:     OSDObject{Pool: 7, Name: "call-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344},
		Operations: []OSDOperation{nativeCallOperation(OSDCallRead, "say_hello", "Tester")}}
}

func TestMDSObjectSessionPresentsTheRankAndCarriesNativeReplies(t *testing.T) {
	fake := &fakeMDSOSD{requests: make(chan msgr.MessageData, 8), conns: make(chan *fakeMgrMonConn, 4)}
	var dials atomic.Int32
	d := dialTestMDSWithOSD(t, fake, &dials)
	if err := d.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.OpenOSD(ctx, OSDTarget{ID: -1, Address: "192.0.2.1:6804"}); err == nil {
		t.Fatal("OSD session with a negative ID")
	}
	s, err := d.OpenOSD(ctx, OSDTarget{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-fake.conns
	fake.mu.Lock()
	hello, idents := append([]uint8(nil), fake.hello...), append([]fakeClientIdent(nil), fake.idents...)
	fake.mu.Unlock()
	want := fakeClientIdent{addresses: wireAddresses(testMDSAddresses), name: 1, supported: session.MDSOSDFeatures, required: session.MDSOSDRequiredFeatures}
	if !reflect.DeepEqual(hello, []uint8{entityMDS}) || len(idents) != 1 || !reflect.DeepEqual(idents[0], want) {
		t.Fatalf("OSD session identity %v %+v", hello, idents)
	}
	if s.MessengerName() != 1 || s.Generation() != 1 || s.Features() != session.MDSOSDFeatures || s.Target().ID != 3 {
		t.Fatal("session", s.MessengerName(), s.Generation(), s.Features(), s.Target())
	}
	// A later name change does not rename the open session.
	if err := d.SetMessengerName(2); err != nil || s.MessengerName() != 1 {
		t.Fatal("open session renamed", s.MessengerName())
	}

	// Operations outside the subset, placement, resubmission and cache-tier
	// flags are refused before anything is sent.
	for _, bad := range []OSDRequest{
		{MapEpoch: 1, Object: OSDObject{Pool: 1, Name: "x"}, Operations: []OSDOperation{{Code: OSDAppend, Data: []byte("a")}}},
		{MapEpoch: 1, Object: OSDObject{Pool: 1, Name: "x"}, Operations: []OSDOperation{{Code: OSDRead, Length: 1}}, Placement: &OSDPlacement{}},
		{MapEpoch: 1, Object: OSDObject{Pool: 1, Name: "x"}, Operations: []OSDOperation{{Code: OSDRead, Length: 1}}, RetryAttempt: 1},
		{MapEpoch: 1, Object: OSDObject{Pool: 1, Name: "x"}, Operations: []OSDOperation{{Code: OSDRead, Length: 1}}, IgnoreCache: true},
	} {
		if _, err := s.Request(ctx, bad); !errors.Is(err, ErrUnsupportedOSDOperation) {
			t.Fatal("refused request", bad, err)
		}
	}

	front, data := nativeCallFixture(t, "call-native-reply-v6-read-output", "front"), nativeCallFixture(t, "call-native-reply-v6-read-output", "data")
	type response struct {
		reply OSDReply
		err   error
	}
	finished := make(chan response, 1)
	go func() { r, err := s.Request(ctx, mdsObjectCallRequest()); finished <- response{r, err} }()
	var request msgr.MessageData
	select {
	case request = <-fake.requests:
	case <-ctx.Done():
		t.Fatal("no request")
	}
	if request.Type != msgr.OSDOpMessage || request.Version != 6 || request.Transaction != 1 {
		t.Fatal("request envelope", request.Type, request.Version, request.Transaction)
	}
	// An unsolicited OSDMap is delivered raw, before the reply.
	if err := peer.send(msgr.MessageData{Type: msgr.OSDMapMessage, Version: 4, CompatVersion: 3, Front: []byte{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	if err := peer.send(msgr.MessageData{Type: msgr.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: front, Data: data}); err != nil {
		t.Fatal(err)
	}
	got := <-finished
	if got.err != nil || got.reply.Submission != (OSDSubmission{Transaction: 1, GlobalID: 50, ClientIncarnation: 1, MapEpoch: 11}) ||
		got.reply.Object != "call-codec" || len(got.reply.Operations) != 1 || string(got.reply.Operations[0].Data) != "Hello, Tester!" ||
		!bytes.Equal(got.reply.RawFront, front) {
		t.Fatal("native reply", got.reply, got.err)
	}
	unsolicited, err := s.Next(ctx)
	if err != nil || unsolicited.Peer != entityOSDPeer || unsolicited.Type != msgr.OSDMapMessage || !bytes.Equal(unsolicited.Front, []byte{1, 2, 3}) || unsolicited.Generation != 1 {
		t.Fatal("unsolicited delivery", unsolicited, err)
	}

	// A second session of the daemon continues the same TID counter.
	s2, err := d.OpenOSD(ctx, OSDTarget{ID: 3, Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer2 := <-fake.conns
	if s2.MessengerName() != 2 || s2.Generation() != 2 {
		t.Fatal("second session", s2.MessengerName(), s2.Generation())
	}
	go func() { r, err := s2.Request(ctx, mdsObjectCallRequest()); finished <- response{r, err} }()
	request = <-fake.requests
	if request.Transaction != 2 {
		t.Fatal("daemon TID counter", request.Transaction)
	}
	// The connection breaks after the request was written: the outcome is
	// unknown and nothing is repeated.
	peer2.conn.Close()
	got = <-finished
	var unknown *OutcomeUnknownError
	if !errors.As(got.err, &unknown) || got.reply.Submission.Transaction != 2 {
		t.Fatal("lost request outcome", got.err, got.reply.Submission)
	}
	<-s2.Done()
	if _, err := s2.Request(ctx, mdsObjectCallRequest()); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrMDSPeerExpired) {
		t.Fatal("request on an ended session", err)
	}
	if _, err := s2.Next(ctx); !errors.Is(err, ErrMDSPeerExpired) {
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

	// A negative OSD result is a known refusal with the reply.
	refusalFront := nativeCallFixture(t, "call-native-reply-v6-eopnotsupp", "front")
	go func() {
		r, err := s.Request(ctx, OSDRequest{ClientIncarnation: 1, MapEpoch: 11,
			Object:     OSDObject{Pool: 7, Name: "call-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344},
			Operations: []OSDOperation{nativeCallOperation(OSDCallRead, "nope", "")}})
		finished <- response{r, err}
	}()
	request = <-fake.requests
	if err := peer.send(msgr.MessageData{Type: msgr.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: refusalFront}); err != nil {
		t.Fatal(err)
	}
	got = <-finished
	var server *OSDError
	if !errors.As(got.err, &server) || server.Code != -95 || errors.As(got.err, &unknown) {
		t.Fatal("known refusal", got.err)
	}
	if err := s.Close(); err != nil || s.Err() == nil {
		t.Fatal("close", s.Err())
	}
}
