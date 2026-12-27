package control_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

type monOutcomeSink struct {
	net.Conn
	partial bool
}

func (c monOutcomeSink) Write(p []byte) (int, error) {
	if c.partial {
		return len(p) / 2, io.ErrUnexpectedEOF
	}
	return len(p), nil
}

func TestMonOutcomeProbeBindsCRCRequestAndPartialWrite(t *testing.T) {
	message := command.MonCommand([16]byte{1}, []string{`{"prefix":"config-key set","key":"owned"}`}, []byte{0, 0xff})
	message.Transaction, message.Sequence = 19, 7
	var encoded bytes.Buffer
	if err := transport.NewWriter(&encoded, 128<<10).Write(transport.MessageFrame(message)); err != nil {
		t.Fatal(err)
	}
	for _, partial := range []bool{false, true} {
		probe := &monOutcomeWrites{}
		probe.enabled.Store(true)
		conn := &monOutcomeConn{Conn: monOutcomeSink{partial: partial}, record: probe, connection: 3, peer: "mon.b"}
		_, _ = conn.Write(encoded.Bytes())
		writes, err := probe.matching(message.Front, message.Data)
		if err != nil || len(writes) != 1 || writes[0].Transaction != 19 || writes[0].Sequence != 7 || writes[0].Connection != 3 || writes[0].Peer != "mon.b" || writes[0].Complete == partial {
			t.Fatal("CRC identity/partial-write observation", writes, err)
		}
		if other, _ := probe.matching(message.Front, []byte("other mutation")); len(other) != 0 {
			t.Fatal("different request data matched the original submission")
		}
	}
}

func TestMonOutcomeProbeRejectsCRCFrameCorruption(t *testing.T) {
	message := command.MonCommand([16]byte{1}, []string{`{"prefix":"status"}`}, nil)
	var encoded bytes.Buffer
	if err := transport.NewWriter(&encoded, 128<<10).Write(transport.MessageFrame(message)); err != nil {
		t.Fatal(err)
	}
	data := encoded.Bytes()
	// Corrupt an actual front byte, not an unused trailing-segment CRC slot.
	data[32+41+4] ^= 1
	probe := &monOutcomeWrites{}
	probe.enabled.Store(true)
	conn := &monOutcomeConn{Conn: monOutcomeSink{}, record: probe}
	_, _ = conn.Write(data)
	if writes, err := probe.matching(message.Front, message.Data); err == nil || len(writes) != 0 {
		t.Fatal("corrupt frame supplied trustworthy transaction evidence")
	}
}

// The embedded net.Conn only supplies unused methods; no socket is opened.
var _ net.Conn = monOutcomeSink{}

func TestMonOutcomeIdentityReceiptReadableAcrossFixtureUIDs(t *testing.T) {
	control := t.TempDir()
	identity := monOutcomeIdentity{OriginalGlobalID: 51, Submitted: monOutcomeWrite{
		Connection: 1, Peer: "mon.a", Transaction: 3, Sequence: 5, Complete: true}, OutcomeUnknown: true}
	writeMonOutcomeIdentity(t, control, identity)
	path := filepath.Join(control, "mon-command-outcome-identity.json")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm()&0044 != 0044 {
		t.Fatal("non-secret identity metadata is unreadable across host/container UIDs", info, err)
	}
	data, err := os.ReadFile(path)
	var observed monOutcomeIdentity
	if err != nil || json.Unmarshal(data, &observed) != nil || observed.OriginalGlobalID != 51 || observed.Submitted.Transaction != 3 || !observed.OutcomeUnknown {
		t.Fatal("identity receipt lost original submission or unknown outcome", err)
	}
}

func TestMonOutcomeProbeTracksJoinedTellFrames(t *testing.T) {
	read := command.TellCommand([16]byte{1}, []string{string(monTellGetCommand().JSON)}, nil)
	read.Transaction, read.Sequence = 1, 2
	tell := tellFrame(t, read)
	var buf bytes.Buffer
	if err := transport.NewWriter(&buf, 128<<10).Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal(err)
	}
	ack := buf.Bytes()
	t.Run("truncated suffix", func(t *testing.T) {
		probe := &monOutcomeWrites{}
		probe.enabled.Store(true)
		conn := &monOutcomeConn{Conn: monOutcomeSink{}, record: probe}
		_, _ = conn.Write(bytes.Join([][]byte{ack, tell, ack[:10]}, nil))
		if writes, err := probe.matching(read.Front, nil); err == nil || len(writes) != 0 {
			t.Fatal("malformed write supplied trustworthy evidence", writes, err)
		}
	})
	for _, tc := range []struct {
		name    string
		frames  [][]byte
		count   int
		partial bool
	}{
		{"ack first", [][]byte{ack, tell}, 1, false},
		{"ack last", [][]byte{tell, ack}, 1, false},
		{"duplicate", [][]byte{ack, tell, tell}, 2, false},
		{"partial", [][]byte{ack, tell}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := &monOutcomeWrites{}
			probe.enabled.Store(true)
			conn := &monOutcomeConn{Conn: monOutcomeSink{partial: tc.partial}, record: probe, connection: 4, peer: "mon.b"}
			n, _ := conn.Write(bytes.Join(tc.frames, nil))
			writes, err := probe.matching(read.Front, nil)
			if err != nil || len(writes) != tc.count {
				t.Fatal("joined Tell observations", writes, err)
			}
			want := len(tell)
			if tc.partial {
				want = n - len(ack)
			}
			for _, w := range writes {
				if w.Written != want || w.Complete == tc.partial || w.Transaction != 1 || w.Sequence != 2 || w.Connection != 4 || w.Peer != "mon.b" {
					t.Fatal("joined Tell identity or completion", w)
				}
			}
		})
	}
}
