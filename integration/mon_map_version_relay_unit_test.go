package integration_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type fragmentedRelayWriter struct{ io.Writer }

func (w fragmentedRelayWriter) Write(p []byte) (int, error) {
	if len(p) > 3 {
		p = p[:3]
	}
	return w.Writer.Write(p)
}

func versionRelayReply(tid, handle uint64) message.Message {
	e := wire.Encoder{}
	e.U64(handle)
	e.U64(71)
	e.U64(65)
	return message.Message{Type: ceph.MonGetVersionReplyMessage, Transaction: tid, Sequence: 9, Version: 2, CompatVersion: 2, Front: e.Data}
}

func TestMonMapVersionRelayFragmentationCorrelationAndEOF(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close(); _ = peer.Close() })
	deadline := time.Now().Add(5 * time.Second)
	_ = local.SetDeadline(deadline)
	_ = peer.SetDeadline(deadline)
	relay := newMapVersionRelay()
	conn := relay.wrap(local, "synthetic-mon:3300")
	relay.arm()
	request := mon.MonGetVersion(41, "osdmap")
	request.Transaction, request.Sequence = 37, 5
	banner := transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}
	keepalive := transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{{1, 2, 3, 4}}}
	wrongTID, wrongHandle := versionRelayReply(38, 41), versionRelayReply(37, 42)
	server := make(chan error, 1)
	go func() {
		defer cleanuptest.Close(peer)
		var received bytes.Buffer
		input := io.TeeReader(peer, &received)
		if _, err := transport.ReadBanner(input, banner); err != nil {
			server <- err
			return
		}
		writer := fragmentedRelayWriter{peer}
		if err := transport.WriteFull(writer, banner.Encode()); err != nil {
			server <- err
			return
		}
		frame, err := transport.NewReader(input, mapVersionRelayLimit).Read()
		if err != nil {
			server <- err
			return
		}
		message, err := transport.DecodeMessage(frame)
		if err != nil || message.Transaction != 37 || message.Sequence != 5 || !bytes.Equal(message.Front, request.Front) {
			server <- errors.New("fragmented outgoing request changed")
			return
		}
		var expected bytes.Buffer
		expected.Write(banner.Encode())
		if err := transport.NewWriter(&expected, mapVersionRelayLimit).Write(transport.MessageFrame(request)); err != nil || !bytes.Equal(received.Bytes(), expected.Bytes()) {
			server <- errors.New("outgoing transcript bytes changed")
			return
		}
		frames := []transport.Frame{transport.MessageFrame(wrongTID), transport.MessageFrame(wrongHandle), transport.MessageFrame(versionRelayReply(37, 41)), keepalive}
		for _, frame := range frames {
			if err := transport.NewWriter(writer, mapVersionRelayLimit).Write(frame); err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()
	clientWriter := fragmentedRelayWriter{conn}
	if err := transport.WriteFull(clientWriter, banner.Encode()); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.ReadBanner(conn, banner); err != nil {
		t.Fatal(err)
	}
	if err := transport.NewWriter(clientWriter, mapVersionRelayLimit).Write(transport.MessageFrame(request)); err != nil {
		t.Fatal(err)
	}
	reader := transport.NewReader(conn, mapVersionRelayLimit)
	for _, expected := range []transport.Frame{transport.MessageFrame(wrongTID), transport.MessageFrame(wrongHandle), keepalive} {
		frame, err := reader.Read()
		if err != nil {
			t.Fatal(err)
		}
		var got, want bytes.Buffer
		if err := transport.NewWriter(&got, mapVersionRelayLimit).Write(frame); err != nil {
			t.Fatal(err)
		}
		if err := transport.NewWriter(&want, mapVersionRelayLimit).Write(expected); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatal("unrelated receive frame changed or was withheld")
		}
	}
	if _, err := reader.Read(); !errors.Is(err, io.EOF) {
		t.Fatal("withheld reply masked real peer EOF", err)
	}
	if err := <-server; err != nil {
		t.Fatal(err)
	}
	select {
	case held := <-relay.held:
		if held.Request.TID != 37 || held.Request.Handle != 41 || held.Request.Sequence != 5 || !held.Held || held.Newest != 71 || held.Oldest != 65 {
			t.Fatal("reply barrier identity differs", held)
		}
	default:
		t.Fatal("matching reply never reached the deterministic barrier")
	}
	end := <-relay.ended
	if end.Connection != 1 || !errors.Is(end.Err, io.EOF) {
		t.Fatal("peer termination receipt lost EOF", end)
	}
	requests, replies := relay.snapshot()
	if len(requests) != 1 || len(replies) != 1 || !replies[0].Held {
		t.Fatal("unrelated reply was correlated", requests, replies)
	}
}

func TestMonMapVersionRelayFreshConnectionPassesNewIdentity(t *testing.T) {
	relay := newMapVersionRelay()
	// MON TIDs are session-local: a new admitted session may reuse 9.
	// The connection plus TID and client-wide handle identify its query.
	for _, tc := range []struct {
		tid, handle uint64
		hold        bool
	}{{9, 11, true}, {9, 12, false}} {
		local, peer := net.Pipe()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		deadline, _ := ctx.Deadline()
		_ = local.SetDeadline(deadline)
		_ = peer.SetDeadline(deadline)
		conn := relay.wrap(local, "synthetic-mon:3300")
		if tc.hold {
			relay.arm()
		}
		request := mon.MonGetVersion(tc.handle, "osdmap")
		request.Transaction, request.Sequence = tc.tid, 1
		banner := transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}
		server := make(chan error, 1)
		go func() {
			defer cleanuptest.Close(peer)
			if _, err := transport.ReadBanner(peer, banner); err != nil {
				server <- err
				return
			}
			if err := transport.WriteFull(peer, banner.Encode()); err != nil {
				server <- err
				return
			}
			if _, err := transport.NewReader(peer, mapVersionRelayLimit).Read(); err != nil {
				server <- err
				return
			}
			server <- transport.NewWriter(peer, mapVersionRelayLimit).Write(transport.MessageFrame(versionRelayReply(tc.tid, tc.handle)))
		}()
		if err := transport.WriteFull(conn, banner.Encode()); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.ReadBanner(conn, banner); err != nil {
			t.Fatal(err)
		}
		if err := transport.NewWriter(conn, mapVersionRelayLimit).Write(transport.MessageFrame(request)); err != nil {
			t.Fatal(err)
		}
		frame, err := transport.NewReader(conn, mapVersionRelayLimit).Read()
		if tc.hold {
			if !errors.Is(err, io.EOF) {
				t.Fatal("original withheld reply escaped", err)
			}
		} else {
			message, decodeErr := transport.DecodeMessage(frame)
			if err != nil || decodeErr != nil || message.Transaction != tc.tid {
				t.Fatal("fresh reply did not pass through", err, decodeErr, message)
			}
		}
		if err := <-server; err != nil {
			t.Fatal(err)
		}
		_ = conn.Close()
		cancel()
	}
	requests, replies := relay.snapshot()
	if len(requests) != 2 || len(replies) != 2 || requests[0].Connection == requests[1].Connection || !replies[0].Held || replies[1].Held {
		t.Fatal("recovery reused the old relay identity or held the fresh reply", requests, replies)
	}
}

// An armed request that the peer never answers is still reported as sent,
// and a daemon-local command answered on the same connection with a later
// Messenger sequence is the receipt that the peer read past that request.
// Tells on another TID or connection, and ones sent earlier, do not qualify.
func TestMonMapVersionRelayOrdersAnsweredTellAfterUnansweredRequest(t *testing.T) {
	relay := newMapVersionRelay()
	banner := transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}
	tell := func(tid, sequence uint64) message.Message {
		m := command.TellCommand([16]byte{1}, []string{`{"prefix":"mon_status"}`}, nil)
		m.Transaction, m.Sequence = tid, sequence
		return m
	}
	exchange := func(arm bool, outgoing []message.Message, answered []uint64) uint64 {
		t.Helper()
		local, peer := net.Pipe()
		defer cleanuptest.Close(local)
		defer cleanuptest.Close(peer)
		deadline := time.Now().Add(5 * time.Second)
		_ = local.SetDeadline(deadline)
		_ = peer.SetDeadline(deadline)
		conn := relay.wrap(local, "synthetic-mon:3300")
		if arm {
			relay.arm()
		}
		server := make(chan error, 1)
		go func() {
			if _, err := transport.ReadBanner(peer, banner); err != nil {
				server <- err
				return
			}
			if err := transport.WriteFull(peer, banner.Encode()); err != nil {
				server <- err
				return
			}
			reader := transport.NewReader(peer, mapVersionRelayLimit)
			for range outgoing {
				if _, err := reader.Read(); err != nil {
					server <- err
					return
				}
			}
			for _, tid := range answered {
				reply := message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: tid, Sequence: tid, Front: make([]byte, 8)}
				if err := transport.NewWriter(peer, mapVersionRelayLimit).Write(transport.MessageFrame(reply)); err != nil {
					server <- err
					return
				}
			}
			server <- nil
		}()
		if err := transport.WriteFull(conn, banner.Encode()); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.ReadBanner(conn, banner); err != nil {
			t.Fatal(err)
		}
		for _, m := range outgoing {
			if err := transport.NewWriter(conn, mapVersionRelayLimit).Write(transport.MessageFrame(m)); err != nil {
				t.Fatal(err)
			}
		}
		reader := transport.NewReader(conn, mapVersionRelayLimit)
		for _, tid := range answered {
			frame, err := reader.Read()
			if err != nil {
				t.Fatal("tell reply was withheld", err)
			}
			if m, err := transport.DecodeMessage(frame); err != nil || m.Type != ceph.TellCommandReplyMessage || m.Transaction != tid {
				t.Fatal("tell reply changed in transit", m, err)
			}
		}
		if err := <-server; err != nil {
			t.Fatal(err)
		}
		return relay.connections()
	}
	request := mon.MonGetVersion(7, "osdmap")
	request.Transaction, request.Sequence = 3, 3
	first := exchange(true, []message.Message{tell(1, 1), tell(2, 2), request, tell(4, 4), tell(5, 5)}, []uint64{1, 5, 9})
	var sent mapVersionRequest
	select {
	case sent = <-relay.sent:
	default:
		t.Fatal("transmitted armed request was not reported")
	}
	if sent.Connection != first || sent.TID != 3 || sent.Sequence != 3 || sent.Handle != 7 {
		t.Fatal("sent receipt identity", sent)
	}
	second := exchange(false, []message.Message{tell(4, 6)}, []uint64{4})
	qualifies := func(x mapVersionTell) bool {
		return x.Connection == sent.Connection && x.Sequence > sent.Sequence && x.Answered
	}
	var after []mapVersionTell
	for _, x := range relay.tellExchanges() {
		if qualifies(x) {
			after = append(after, x)
		}
	}
	// TID 1 was answered but precedes the request; TID 4 follows it but its
	// only answer arrived on the second connection; TID 2 was never answered.
	if len(relay.tellExchanges()) != 5 || len(after) != 1 || after[0].TID != 5 || second == first {
		t.Fatal("tell ordering receipt", relay.tellExchanges(), after)
	}
	requests, replies := relay.snapshot()
	if len(requests) != 1 || len(replies) != 0 {
		t.Fatal("unanswered request gained a reply receipt", requests, replies)
	}
	select {
	case held := <-relay.held:
		t.Fatal("a reply barrier fired without a version reply", held)
	default:
	}
}
