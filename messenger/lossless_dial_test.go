package messenger

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// An answer belongs to the frame the attempt sent; any other fails the
// attempt before the session changes.
func TestLinkRefusesAnswersToTheOtherFrame(t *testing.T) {
	ident := func() []byte {
		a := acceptor{policy: AcceptPolicy{ServerID: 9, Addresses: []ceph.Address{highAddress}}, peer: AcceptedPeer{ServerGlobalSeq: 13},
			masks: AcceptPeerFeatures{testPeerFeatures, testPeerRequiredFeatures}, claim: &linkClaim{serverCookie: 77}}
		return a.serverIdentPayload()
	}()
	for _, c := range []struct {
		name         string
		serverCookie uint64
		tag          transport.Tag
		payload      []byte
	}{
		{"SERVER_IDENT to a reconnect", 2, transport.ServerIdent, ident},
		{"IDENT_MISSING_FEATURES to a reconnect", 2, transport.IdentMissingFeatures, u64Payload(1)},
		{"RECONNECT_OK to an identification", 0, transport.SessionReconnectOK, u64Payload(0)},
		{"RETRY to an identification", 0, transport.SessionRetry, u64Payload(1)},
		{"RETRY_GLOBAL to an identification", 0, transport.SessionRetryGlobal, u64Payload(1)},
		{"RESET to an identification", 0, transport.SessionReset, []byte{1}},
	} {
		l := decisionLink(decisionRegistry(t, PeerReuse), linkConnecting)
		l.serverCookie = c.serverCookie
		before := l.State()
		f, tr, err := l.answer(l.attempt, transport.Frame{Tag: c.tag, Segments: [][]byte{c.payload}}, &authenticatedChannel{})
		if !errors.Is(err, message.ErrFrame) || tr != nil || f.Tag != 0 {
			t.Errorf("%s: frame %d transport %v error %v", c.name, f.Tag, tr != nil, err)
		}
		after := l.State()
		if after.Identity.Generation != before.Identity.Generation || after.ClientCookie != before.ClientCookie ||
			after.ServerCookie != before.ServerCookie || after.ConnectSeq != before.ConnectSeq || after.Resets != 0 {
			t.Errorf("%s: session changed from %+v to %+v", c.name, before, after)
		}
	}
}

// MarkDown during the backoff of a redial ends the redial without another
// connection.
func TestMarkDownEndsARedialInItsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := decisionRegistry(t, PeerReuse)
		dials := 0
		r.config.Dial = func(context.Context, ceph.Address) (net.Conn, error) {
			dials++
			return nil, errors.New("peer down")
		}
		l := decisionLink(r, linkStandby)
		l.mu.Lock()
		l.startDialLocked()
		l.mu.Unlock()
		synctest.Wait() // The first dial failed and redial is waiting on its timer.
		start := time.Now()
		if !r.MarkDown([]ceph.Address{highAddress}, nil) {
			t.Fatal("no link to mark down")
		}
		r.wg.Wait()
		if elapsed := time.Since(start); elapsed != 0 || dials != 1 {
			t.Fatalf("redial ended after %v with %d dials", elapsed, dials)
		}
	})
}

// Dial returns the link once the peer's own connection has taken it over,
// although its own attempt still waits for an answer.
func TestDialReturnsALinkThePeerTookOver(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x72)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	if addrLess(a.addr, b.addr) {
		a, b = b, a // the lower address wins the connection race
	}
	silent, held := messengertest.TCPPair(t)
	t.Cleanup(func() { _ = silent.Close(); _ = held.Close() })
	dialing := make(chan struct{})
	a.config.Dial = func(context.Context, ceph.Address) (net.Conn, error) { close(dialing); return held, nil }
	a.config.HandshakeTimeout = 20 * time.Second
	a.restart()
	type result struct {
		link *Link
		err  error
	}
	done := make(chan result, 1)
	go func() {
		l, err := a.registry().Dial(context.Background(), []ceph.Address{b.addr}, nil)
		done <- result{l, err}
	}()
	<-dialing
	b.dial(t, a)
	select {
	case r := <-done:
		if r.err != nil || !r.link.State().Ready || r.link.Identity().Dialed {
			t.Fatalf("taken-over dial: %v", r.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Dial waits for its superseded attempt")
	}
}

func TestNewLosslessRequiresTheDialingFunctions(t *testing.T) {
	config := decisionRegistry(t, PeerReuse).config
	for name, edit := range map[string]func(*LosslessConfig){
		"dial":          func(c *LosslessConfig) { c.Dial = nil },
		"authenticator": func(c *LosslessConfig) { c.Authenticator = nil },
	} {
		c := config
		edit(&c)
		if r, err := NewLossless(c); err == nil {
			r.Close()
			t.Errorf("a dialing policy without %s admitted", name)
		}
	}
}
