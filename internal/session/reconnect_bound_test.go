package session

import (
	"bytes"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// reconnectAgainst runs reconnect against pre-written peer answers and
// returns its result and the number of SESSION_RECONNECT frames sent.
func reconnectAgainst(t *testing.T, state ResumeState, answers ...msgr.Frame) (ResumeState, error, int) {
	t.Helper()
	var peer bytes.Buffer
	w := msgr.NewWriter(&peer, 0)
	for _, f := range answers {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	sent := 0
	got, _, err := reconnect(msgr.NewReader(&peer, 0), func(tag msgr.Tag, _ []byte) error {
		if tag != msgr.SessionReconnect {
			t.Fatalf("reconnect sent tag %d", tag)
		}
		sent++
		return nil
	}, state)
	return got, err, sent
}

func reconnectState() ResumeState {
	return ResumeState{
		Addresses:    []msgr.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:0")}},
		ClientCookie: 5, ServerCookie: 17, GlobalSeq: 100, InSeq: 9,
		instance: testInstance(77, 100),
	}
}

func u64Frame(tag msgr.Tag, v uint64) msgr.Frame {
	e := wire.Encoder{}
	e.U64(v)
	return msgr.Frame{Tag: tag, Segments: [][]byte{e.Data}}
}

// A peer that keeps answering RETRY cannot hold the client in the resume loop:
// after eight SESSION_RECONNECT attempts the resume fails, and a ninth is never
// sent.
func TestReconnectRetriesAreBounded(t *testing.T) {
	var answers []msgr.Frame
	for i := range 9 {
		answers = append(answers, u64Frame(msgr.SessionRetry, uint64(10+i)))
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
		answer msgr.Frame
	}{
		{"RETRY at the last connect sequence", u64Frame(msgr.SessionRetry, ^uint64(0))},
		{"RETRY short", msgr.Frame{Tag: msgr.SessionRetry, Segments: [][]byte{{1, 2, 3}}}},
		{"RETRY long", msgr.Frame{Tag: msgr.SessionRetry, Segments: [][]byte{make([]byte, 9)}}},
		{"RETRY_GLOBAL at the last global sequence", u64Frame(msgr.SessionRetryGlobal, ^uint64(0))},
		{"RETRY_GLOBAL short", msgr.Frame{Tag: msgr.SessionRetryGlobal, Segments: [][]byte{{1}}}},
		{"RECONNECT_OK short", msgr.Frame{Tag: msgr.SessionReconnectOK, Segments: [][]byte{{1}}}},
		{"RESET trailing bytes", msgr.Frame{Tag: msgr.SessionReset, Segments: [][]byte{{1, 0}}}},
		{"two segments", msgr.Frame{Tag: msgr.SessionReconnectOK, Segments: [][]byte{make([]byte, 8), {1}}}},
		{"unexpected tag", u64Frame(msgr.ServerIdent, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err, _ := reconnectAgainst(t, reconnectState(), tc.answer); !errors.Is(err, msgr.ErrFrame) {
				t.Fatalf("got %v, want msgr.ErrFrame", err)
			}
		})
	}
	state := reconnectState()
	state.ConnectSeq = ^uint64(0)
	if _, err, sent := reconnectAgainst(t, state); err == nil || sent != 0 {
		t.Fatalf("exhausted connect sequence: err %v after %d frames", err, sent)
	}
}
