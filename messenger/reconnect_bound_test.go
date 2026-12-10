package messenger

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// reconnectAgainst runs reconnect against pre-written peer answers and
// returns its result and the number of SESSION_RECONNECT frames sent.
func reconnectAgainst(t *testing.T, state ResumeState, answers ...transport.Frame) (ResumeState, error, int) {
	t.Helper()
	var peer bytes.Buffer
	w := transport.NewWriter(&peer, 0)
	for _, f := range answers {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	sent := 0
	got, _, err := reconnect(transport.NewReader(&peer, 0), func(tag transport.Tag, _ []byte) error {
		if tag != transport.SessionReconnect {
			t.Fatalf("reconnect sent tag %d", tag)
		}
		sent++
		return nil
	}, state)
	return got, err, sent
}

func reconnectState() ResumeState {
	return ResumeState{
		Addresses:    []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:0")}},
		ClientCookie: 5, ServerCookie: 17, GlobalSeq: 100, InSeq: 9,
		instance: testInstance(77, 100),
	}
}

func u64Frame(tag transport.Tag, v uint64) transport.Frame {
	e := wire.Encoder{}
	e.U64(v)
	return transport.Frame{Tag: tag, Segments: [][]byte{e.Data}}
}

// A peer that keeps answering RETRY cannot hold the client in the resume loop:
// after eight SESSION_RECONNECT attempts the resume fails, and a ninth is never
// sent.
func TestReconnectRetriesAreBounded(t *testing.T) {
	var answers []transport.Frame
	for i := range 9 {
		answers = append(answers, u64Frame(transport.SessionRetry, uint64(10+i)))
	}
	_, err, sent := reconnectAgainst(t, reconnectState(), answers...)
	if err == nil || !strings.Contains(err.Error(), "retries exhausted") {
		t.Fatalf("endless RETRY: got %v", err)
	}
	if sent != 8 {
		t.Fatalf("sent %d SESSION_RECONNECT frames, want 8", sent)
	}
}

// Malformed resume answers and exhausted sequences are refused as framing or
// local errors rather than wrapped into a later sequence.
func TestReconnectRefusesMalformedAnswersAndExhaustedSequences(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer transport.Frame
	}{
		{"RETRY at the last connect sequence", u64Frame(transport.SessionRetry, ^uint64(0))},
		{"RETRY short", transport.Frame{Tag: transport.SessionRetry, Segments: [][]byte{{1, 2, 3}}}},
		{"RETRY long", transport.Frame{Tag: transport.SessionRetry, Segments: [][]byte{make([]byte, 9)}}},
		{"RETRY_GLOBAL at the last global sequence", u64Frame(transport.SessionRetryGlobal, ^uint64(0))},
		{"RETRY_GLOBAL short", transport.Frame{Tag: transport.SessionRetryGlobal, Segments: [][]byte{{1}}}},
		{"RECONNECT_OK short", transport.Frame{Tag: transport.SessionReconnectOK, Segments: [][]byte{{1}}}},
		{"RESET trailing bytes", transport.Frame{Tag: transport.SessionReset, Segments: [][]byte{{1, 0}}}},
		{"two segments", transport.Frame{Tag: transport.SessionReconnectOK, Segments: [][]byte{make([]byte, 8), {1}}}},
		{"unexpected tag", u64Frame(transport.ServerIdent, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err, _ := reconnectAgainst(t, reconnectState(), tc.answer); !errors.Is(err, message.ErrFrame) {
				t.Fatalf("got %v, want message.ErrFrame", err)
			}
		})
	}
	state := reconnectState()
	state.ConnectSeq = ^uint64(0)
	if _, err, sent := reconnectAgainst(t, state); err == nil || sent != 0 {
		t.Fatalf("exhausted connect sequence: err %v after %d frames", err, sent)
	}
}
