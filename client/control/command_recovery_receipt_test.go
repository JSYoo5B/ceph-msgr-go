package control_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMetLocallyEndedConnectionAdmitsOnlyThatCause(t *testing.T) {
	closed := &net.OpError{Op: "set", Net: "tcp", Err: net.ErrClosed}
	for name, err := range map[string]error{
		"bare transport error": closed,
		"wrapped":              fmt.Errorf("write frame: %w", closed),
		"unknown outcome":      &messenger.OutcomeUnknownError{Cause: closed},
	} {
		if !metLocallyEndedConnection(ceph.Result{}, err) {
			t.Error("the ended connection's own failure was refused:", name, err)
		}
	}
	for name, c := range map[string]struct {
		result ceph.Result
		err    error
	}{
		"answered":                      {ceph.Result{}, nil},
		"known-unsent target selection": {ceph.Result{}, control.ErrManagerTargetChanged},
		"unrelated error":               {ceph.Result{}, errors.New("no active manager")},
		"peer closed":                   {ceph.Result{}, io.EOF},
		"unknown outcome, peer closed":  {ceph.Result{}, &messenger.OutcomeUnknownError{Cause: io.ErrUnexpectedEOF}},
		"canceled":                      {ceph.Result{}, context.Canceled},
		"unknown outcome, canceled":     {ceph.Result{}, &messenger.OutcomeUnknownError{Cause: context.Canceled}},
		"closed client":                 {ceph.Result{}, messenger.ErrClosed},
		"closed client and connection":  {ceph.Result{}, errors.Join(messenger.ErrClosed, closed)},
		"result code":                   {ceph.Result{Code: -cephEINVAL}, closed},
		"result message":                {ceph.Result{Message: "refused"}, closed},
		"result data":                   {ceph.Result{Data: []byte("{}")}, closed},
		"unknown outcome with message":  {ceph.Result{Message: "refused"}, &messenger.OutcomeUnknownError{Cause: closed}},
	} {
		if metLocallyEndedConnection(c.result, c.err) {
			t.Error("another failure was taken for the ended connection:", name, c.err)
		}
	}
}

// Every later dial to the target is listed; none is singled out as the
// connection of the recovery read.
func TestLaterDialsListsEveryLaterDialToTheTarget(t *testing.T) {
	peers := map[uint64]string{1: "mon.a", 2: "osd.0", 3: "mgr.a", 4: "osd.0", 5: "osd.0", 6: "osd.1"}
	// Two later dials: the read may have used either, so both are reported.
	if got := laterDials(peers, "osd.0", 2); !slices.Equal(got, []uint64{4, 5}) {
		t.Fatal("later dials to the target differ", got)
	}
	if got := laterDials(peers, "osd.0", 5); got == nil || len(got) != 0 {
		t.Fatal("a dial that is not later was listed", got)
	}
	if got := laterDials(peers, "mgr.b", 0); len(got) != 0 {
		t.Fatal("a dial to another daemon was listed", got)
	}
}

type scriptedWriteConn struct {
	net.Conn
	accept int
	err    error
}

func (c scriptedWriteConn) Write(p []byte) (int, error) {
	if c.accept >= 0 && c.accept < len(p) {
		return c.accept, c.err
	}
	return len(p), c.err
}

func TestPaddedWriteLedgerCountsOnlyCompleteWrites(t *testing.T) {
	padded, small := make([]byte, 8192), make([]byte, 4095)
	for _, tc := range []struct {
		name             string
		conn             scriptedWriteConn
		writes           [][]byte
		issued, complete int32
		once             bool
	}{
		{"complete", scriptedWriteConn{accept: -1}, [][]byte{small, padded}, 1, 1, true},
		{"below the size", scriptedWriteConn{accept: -1}, [][]byte{small}, 0, 0, false},
		{"short with an error", scriptedWriteConn{accept: 5000, err: io.ErrShortWrite}, [][]byte{padded}, 1, 0, false},
		{"short without an error", scriptedWriteConn{accept: 5000}, [][]byte{padded}, 1, 0, false},
		{"refused", scriptedWriteConn{accept: 0, err: net.ErrClosed}, [][]byte{padded}, 1, 0, false},
		{"every byte with an error", scriptedWriteConn{accept: -1, err: net.ErrClosed}, [][]byte{padded}, 1, 0, false},
		{"complete twice", scriptedWriteConn{accept: -1}, [][]byte{padded, padded}, 2, 2, false},
	} {
		var ledger paddedWriteLedger
		conn := ledger.wrap(tc.conn)
		for _, p := range tc.writes {
			_, _ = conn.Write(p)
		}
		if ledger.issued.Load() != tc.issued || ledger.complete.Load() != tc.complete || ledger.once() != tc.once {
			t.Errorf("%s: issued=%d complete=%d once=%t", tc.name, ledger.issued.Load(), ledger.complete.Load(), ledger.once())
		}
	}
	// A complete write followed by a failed resend is not one write.
	var ledger paddedWriteLedger
	_, _ = ledger.wrap(scriptedWriteConn{accept: -1}).Write(padded)
	_, _ = ledger.wrap(scriptedWriteConn{accept: 0, err: net.ErrClosed}).Write(padded)
	if ledger.once() || ledger.issued.Load() != 2 || ledger.complete.Load() != 1 {
		t.Error("a failed second padded write was not counted as issued", ledger.issued.Load(), ledger.complete.Load())
	}
}
