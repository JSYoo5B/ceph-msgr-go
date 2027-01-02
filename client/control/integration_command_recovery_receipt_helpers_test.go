package control_test

import (
	"errors"
	"net"
	"slices"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// paddedWriteLedger counts the writes of at least 4096 bytes that a test's
// connections issued, and separately those that returned complete: every byte
// accepted and no error. A short or failed write of that size is issued but
// not complete, so the issued count alone does not show that a padded command
// left the client in full.
type paddedWriteLedger struct {
	issued, complete atomic.Int32
}

type paddedWriteLedgerConn struct {
	net.Conn
	ledger *paddedWriteLedger
}

func (l *paddedWriteLedger) wrap(conn net.Conn) net.Conn {
	return &paddedWriteLedgerConn{Conn: conn, ledger: l}
}

func (c *paddedWriteLedgerConn) Write(p []byte) (int, error) {
	if len(p) < 4096 {
		return c.Conn.Write(p)
	}
	c.ledger.issued.Add(1)
	n, err := c.Conn.Write(p)
	if n == len(p) && err == nil {
		c.ledger.complete.Add(1)
	}
	return n, err
}

// once reports whether exactly one padded write was issued and it returned
// complete.
func (l *paddedWriteLedger) once() bool {
	return l.issued.Load() == 1 && l.complete.Load() == 1
}

// metLocallyEndedConnection reports whether a failed invocation is the one a
// test caused by closing a connection underneath a session that still held
// it: no result field is set, and the cause is the one a locally closed
// connection reports, bare or inside an unknown outcome. Any other failure,
// in particular a known-unsent refusal or a peer-side loss, is not admitted,
// so that a later answered invocation cannot be reported as recovery from it.
func metLocallyEndedConnection(result ceph.Result, err error) bool {
	if err == nil || result.Code != 0 || result.Message != "" || len(result.Data) != 0 {
		return false
	}
	return errors.Is(err, net.ErrClosed) && !errors.Is(err, messenger.ErrClosed)
}

// laterDials lists, in ascending order, the connections dialed to role after
// the held one. A dial is recorded before any handshake or command, so the
// list says the endpoint was dialed again and nothing about which connection
// carried a later command.
func laterDials(peers map[uint64]string, role string, held uint64) []uint64 {
	later := []uint64{}
	for id, peer := range peers {
		if peer == role && id > held {
			later = append(later, id)
		}
	}
	slices.Sort(later)
	return later
}

// Only the failure of the connection the test closed is tolerated before a
// recovery read; an unrelated error followed by an answered read is not.
