package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The hold parks received bytes and the end of the peer alike, binds only to
// a selected connection's first large write after arming, and returns the
// parked result unchanged when released.
func TestCommandHoldParksBytesAndErrors(t *testing.T) {
	type side struct {
		client net.Conn
		server net.Conn
	}
	pair := func(t *testing.T) side {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(listener)
		accepted := make(chan net.Conn, 1)
		go func() {
			conn, _ := listener.Accept()
			accepted <- conn
		}()
		client, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		server := <-accepted
		t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
		return side{client, server}
	}
	wrap := func(t *testing.T, h *commandHold, endpoint string) (net.Conn, net.Conn) {
		t.Helper()
		s := pair(t)
		conn, err := h.dialer(func(context.Context, string, string) (net.Conn, error) { return s.client, nil })(context.Background(), "tcp", endpoint)
		if err != nil {
			t.Fatal(err)
		}
		return conn, s.server
	}
	read := func(conn net.Conn) <-chan error {
		done := make(chan error, 1)
		go func() {
			buffer := make([]byte, 16)
			n, err := conn.Read(buffer)
			if err == nil && string(buffer[:n]) != "reply" {
				err = errors.New("another payload: " + string(buffer[:n]))
			}
			done <- err
		}()
		return done
	}
	pending := func(t *testing.T, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			t.Fatal("a held read returned", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	selected := daemonEndpoint("v2:192.0.2.1:6800/7")
	if !selected("192.0.2.1:6800") || selected("192.0.2.1:6801") || selected("192.0.2.2:6800") || !daemonEndpoint("v2:[2001:db8::1]:6800/7")("[2001:db8::1]:6800") {
		t.Fatal("daemon endpoint selection")
	}
	t.Run("an unselected connection is never wrapped", func(t *testing.T) {
		h := newCommandHold(8, selected)
		h.holdNow()
		conn, server := wrap(t, h, "192.0.2.9:6800")
		if _, held := conn.(*commandHoldConn); held {
			t.Fatal("an unselected endpoint was wrapped")
		}
		_, _ = server.Write([]byte("reply"))
		if err := <-read(conn); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("only the first large write after arming binds", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, server := wrap(t, h, "192.0.2.1:6800")
		other, _ := wrap(t, h, "192.0.2.1:6800")
		_, _ = conn.Write([]byte("a large write before arming"))
		_, _ = server.Write([]byte("reply"))
		if err := <-read(conn); err != nil {
			t.Fatal("an unarmed hold withheld bytes", err)
		}
		h.armOnWrite()
		_, _ = conn.Write([]byte("small"))
		select {
		case <-h.bound:
			t.Fatal("a small write bound the hold")
		default:
		}
		_, _ = other.Write([]byte("the subject command"))
		_, _ = conn.Write([]byte("a later large write"))
		<-h.bound
		<-h.wrote
		if dials, large, bound := h.counts(); dials != 2 || large != 3 || bound != 2 {
			t.Fatal("counts", dials, large, bound)
		}
		if returned := h.awaitReturned(context.Background(), 3); returned != 3 || h.completeWrites() != 3 {
			t.Fatal("returned padded writes", returned, h.completeWrites())
		}
		expired, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer stop()
		if returned := h.awaitReturned(expired, 4); returned != 3 {
			t.Fatal("a padded write that was never issued was reported as returned", returned)
		}
		_, _ = server.Write([]byte("reply"))
		if err := <-read(conn); err != nil {
			t.Fatal("a connection that did not carry the binding write was held", err)
		}
	})
	t.Run("a short or failed large write returns but is not complete", func(t *testing.T) {
		for name, script := range map[string]shortWriteConn{
			"short with an error":      {accept: 3, err: io.ErrShortWrite},
			"short without an error":   {accept: 3},
			"refused":                  {accept: 0, err: net.ErrClosed},
			"every byte with an error": {accept: -1, err: net.ErrClosed},
		} {
			h := newCommandHold(8, selected)
			conn, err := h.dialer(func(context.Context, string, string) (net.Conn, error) { return script, nil })(context.Background(), "tcp", "192.0.2.1:6800")
			if err != nil {
				t.Fatal(err)
			}
			h.holdNow()
			_, _ = conn.Write([]byte("a padded command"))
			<-h.wrote
			if _, large, _ := h.counts(); large != 1 || h.awaitReturned(context.Background(), 1) != 1 || h.completeWrites() != 0 {
				t.Fatal(name, "was counted as a complete write", large, h.completeWrites())
			}
		}
	})
	t.Run("bytes are parked until released", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, server := wrap(t, h, "192.0.2.1:6800")
		h.holdNow()
		_, _ = conn.Write([]byte("small"))
		select {
		case <-h.wrote:
			t.Fatal("a small write on a held connection was reported as the command")
		default:
		}
		_, _ = conn.Write([]byte("a padded command"))
		<-h.wrote
		_, _ = server.Write([]byte("reply"))
		done := read(conn)
		<-h.withheld
		<-h.received
		pending(t, done)
		h.releaseHeld()
		if err := <-done; err != nil {
			t.Fatal("the released read lost its bytes", err)
		}
		if len(h.transportLoss()) != 0 {
			t.Fatal("received bytes were recorded as a transport loss", h.transportLoss())
		}
	})
	t.Run("the end of the peer is parked until released", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, server := wrap(t, h, "192.0.2.1:6800")
		h.holdNow()
		_ = server.Close()
		done := read(conn)
		<-h.withheld
		pending(t, done)
		// An empty end of the peer is parked but is not received bytes.
		select {
		case <-h.received:
			t.Fatal("the end of the peer without a byte was reported as received bytes")
		default:
		}
		if loss := h.transportLoss(); len(loss) != 1 || !errors.Is(loss[0], io.EOF) {
			t.Fatal("the end of the peer was not recorded as the transport loss", h.transportLoss())
		}
		select {
		case <-h.closed:
			t.Fatal("the hold reported a close of the client side")
		default:
		}
		h.releaseHeld()
		if err := <-done; !errors.Is(err, io.EOF) {
			t.Fatal("the released read lost the peer's end", err)
		}
	})
	t.Run("only the session's own cause passes for an ended session", func(t *testing.T) {
		reset := &net.OpError{Op: "read", Err: errors.New("connection reset by peer")}
		for name, tc := range map[string]struct {
			err  error
			loss []error
			want bool
		}{
			"the observed end of the peer":           {io.EOF, []error{io.EOF}, true},
			"the observed error wrapped":             {fmt.Errorf("session: %w", reset), []error{reset}, true},
			"keepalive without a transport error":    {fmt.Errorf("ended: %w", messenger.ErrKeepaliveTimeout), nil, false},
			"another transport error":                {io.ErrUnexpectedEOF, []error{io.EOF}, false},
			"an equal message from another error":    {errors.New("EOF"), []error{io.EOF}, false},
			"a target refusal":                       {osd.ErrCommandTarget, []error{io.EOF}, false},
			"an argument refusal":                    {errors.New("invalid command"), []error{io.EOF}, false},
			"keepalive although a loss was observed": {messenger.ErrKeepaliveTimeout, []error{io.EOF}, false},
			"a target refusal without a loss":        {osd.ErrCommandTarget, nil, false},
			"a closed handle without a loss":         {messenger.ErrClosed, nil, false},
			"no error":                               {nil, []error{io.EOF}, false},
			"the second of two observed errors":      {reset, []error{io.EOF, reset}, true},
			"neither of two observed errors":         {io.ErrUnexpectedEOF, []error{io.EOF, reset}, false},
		} {
			if got := endedWithSessionCause(tc.err, tc.loss); got != tc.want {
				t.Error(name, got)
			}
		}
	})
	t.Run("an error caused by the client's own close is not a transport loss", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, _ := wrap(t, h, "192.0.2.1:6800")
		done := read(conn)
		_ = conn.Close()
		if err := <-done; err == nil {
			t.Fatal("a read on a closed connection returned no error")
		}
		_, _ = conn.Write([]byte("after the close"))
		if len(h.transportLoss()) != 0 {
			t.Fatal("the close was recorded as a transport loss", h.transportLoss())
		}
	})
	t.Run("a close is reported without a hold", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, _ := wrap(t, h, "192.0.2.1:6800")
		select {
		case <-h.closed:
			t.Fatal("an open connection was reported closed")
		default:
		}
		_ = conn.Close()
		<-h.closed
	})
	t.Run("closing a held connection ends its parked read", func(t *testing.T) {
		h := newCommandHold(8, selected)
		conn, server := wrap(t, h, "192.0.2.1:6800")
		h.holdNow()
		_, _ = server.Write([]byte("reply"))
		done := read(conn)
		<-h.withheld
		_ = conn.Close()
		<-h.closed
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Fatal("the parked read did not end with the close", err)
		}
	})
	t.Run("classification helpers", func(t *testing.T) {
		unknown := &messenger.OutcomeUnknownError{Cause: io.EOF}
		refused := &ceph.CommandError{Code: -cephEACCES}
		if !knownUnsent(ceph.Result{}, io.EOF) || knownUnsent(ceph.Result{}, nil) || knownUnsent(ceph.Result{}, unknown) ||
			knownUnsent(ceph.Result{Code: -cephEACCES}, refused) || knownUnsent(ceph.Result{Data: []byte("x")}, io.EOF) {
			t.Fatal("known-unsent classification")
		}
		if !unknownOutcome(ceph.Result{}, unknown) || unknownOutcome(ceph.Result{}, io.EOF) || unknownOutcome(ceph.Result{}, nil) ||
			unknownOutcome(ceph.Result{Message: "x"}, unknown) {
			t.Fatal("unknown-outcome classification")
		}
	})
}
