package messenger

import (
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// answerFrame is a frame an accepting connection sends instead of
// admitting the peer.
type answerFrame struct {
	tag     transport.Tag
	payload []byte
}

// linkClaim is an accepted connection's hold on a link between its
// decision and SERVER_IDENT or RECONNECT_OK having been written.
type linkClaim struct {
	link    *Link
	attempt uint64
	fresh   bool
	resume  bool
	// admits: the link's first session was still being set up when this
	// connection claimed it (it created the link, or took over a Dial's
	// attempt); its outcome ends that admission.
	admits       bool
	serverCookie uint64
	globalSeq    uint64
	inSeq        uint64
}

// reconnectLossless decides a SESSION_RECONNECT on an accepted connection:
// resumed reports a claimed session (RECONNECT_OK follows).
func (a *acceptor) reconnectLossless(d *wire.Decoder) (bool, error) {
	rc, err := decodeReconnectRequest(d)
	if err != nil {
		return false, err
	}
	if len(rc.addresses) == 0 || rc.addresses[0] == (ceph.Address{}) {
		return false, fmt.Errorf("%w: session reconnect has no address", message.ErrFrame)
	}
	a.peer.Addresses = rc.addresses
	a.peer.PeerGlobalSeq, a.peer.PeerCookie = rc.globalSeq, rc.clientCookie
	if err := a.policy.CheckIdentity(a.peer); err != nil {
		a.refused = true
		return false, err
	}
	claim, answer, err := a.registry().reconnect(rc, a.peer.Auth)
	if err != nil {
		a.refused = refusedByLink(err)
		return false, err
	}
	if claim != nil {
		a.claim = claim
		claim.link.mu.Lock()
		a.peer.Features = claim.link.identity.Features
		claim.link.mu.Unlock()
		return true, nil
	}
	if err := a.write(answer.tag, answer.payload); err != nil {
		return false, err
	}
	if answer.tag == transport.Wait {
		a.refused = true
		return false, a.awaitClose(ErrLosslessRace)
	}
	return false, nil
}

// refusedByLink reports that a registry refused the connection itself, as
// opposed to a registry that closed or ran out of sequences and a malformed
// frame.
func refusedByLink(err error) bool {
	return errors.Is(err, ErrPeerIdentity) || errors.Is(err, ErrLosslessRace)
}

// reconnect is native handle_reconnect; auth is the connection's verified
// authentication (BoundServer).
func (r *Lossless) reconnect(rc reconnectRequest, auth PeerAuth) (*linkClaim, answerFrame, error) {
	key := msgr2Of(rc.addresses)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, answerFrame{}, ErrClosed
	}
	l := r.links[key]
	if l == nil {
		r.mu.Unlock()
		return nil, answerFrame{transport.SessionReset, []byte{1}}, nil
	}
	l.mu.Lock()
	r.mu.Unlock()
	defer l.mu.Unlock()
	if l.state != linkClosed {
		if err := r.sameEntityLocked(l, auth); err != nil {
			return nil, answerFrame{}, err
		}
	}
	switch {
	case l.state == linkClosed:
		return nil, answerFrame{transport.SessionReset, []byte{1}}, nil
	case l.replacing:
		return nil, answerFrame{transport.SessionRetryGlobal, u64Payload(l.peerGlobalSeq)}, nil
	case l.clientCookie != rc.clientCookie:
		// Native ResetFrame::Encode(policy.resetcheck).
		full := byte(1)
		if r.config.Policy == PeerNoReset {
			full = 0
		}
		return nil, answerFrame{transport.SessionReset, []byte{full}}, nil
	case l.serverCookie == 0:
		return nil, answerFrame{transport.SessionReset, []byte{0}}, nil
	case l.peerGlobalSeq > rc.globalSeq:
		return nil, answerFrame{transport.SessionRetryGlobal, u64Payload(l.peerGlobalSeq)}, nil
	case l.connectSeq > rc.connectSeq:
		return nil, answerFrame{transport.SessionRetry, u64Payload(l.connectSeq)}, nil
	case l.connectSeq == rc.connectSeq && addrLess(r.self, key) && !r.config.Policy.server():
		return nil, answerFrame{transport.Wait, nil}, nil
	case rc.messageSeq > l.sentUpToLocked():
		// The peer claims messages this side never wrote: close the
		// connection and leave the session as it is.
		return nil, answerFrame{}, fmt.Errorf("%w: reconnect acknowledges sequence %d, never written", message.ErrFrame, rc.messageSeq)
	}
	l.dropTransportLocked()
	l.requeueLocked()
	l.replacing = true
	l.state = linkConnecting
	l.connectSeq, l.peerGlobalSeq = rc.connectSeq, rc.globalSeq
	l.discardRequeuedUpToLocked(rc.messageSeq)
	l.signal()
	return &linkClaim{link: l, attempt: l.attempt, resume: true, inSeq: l.inSeq}, answerFrame{}, nil
}

// clientIdent is native handle_existing_connection for an admitted
// CLIENT_IDENT. A nil claim with a nil error is answered by the frame; a
// nil claim with an error closes the connection without one. name and epoch
// are what SERVER_IDENT presents (LinkIdentity.Name and NameEpoch).
func (r *Lossless) clientIdent(peer AcceptedPeer, name, epoch uint64) (*linkClaim, answerFrame, error) {
	seq, err := r.instance.nextGlobalSeq(0)
	if err != nil {
		return nil, answerFrame{}, err
	}
	key := msgr2Of(peer.Addresses)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, answerFrame{}, ErrClosed
	}
	l := r.links[key]
	fresh := false
	if l != nil {
		l.mu.Lock()
		if l.state == linkClosed {
			l.mu.Unlock()
			l = nil
		}
	}
	if l == nil {
		l = r.newLinkLocked(peer.Addresses)
		fresh = true
		l.mu.Lock()
		// The accepted connection was admitted (Authorize ran before
		// CLIENT_IDENT was answered); the session is not set up yet.
		l.admitting = true
	}
	r.mu.Unlock()
	defer l.mu.Unlock()
	if !fresh {
		if err := r.sameEntityLocked(l, peer.Auth); err != nil {
			return nil, answerFrame{}, err
		}
		live := l.state == linkReady || l.state == linkStandby
		// Competing dials can have different cookies even after a reset.
		// A changed cookie cannot override a stale global sequence.
		cookieChanged := l.clientCookie != 0 && peer.PeerCookie != 0 && l.clientCookie != peer.PeerCookie
		switch {
		case l.replacing:
			return nil, answerFrame{transport.Wait, nil}, nil
		case l.peerGlobalSeq > peer.PeerGlobalSeq:
			return nil, answerFrame{}, fmt.Errorf("%w: stale global sequence %d", ErrLosslessRace, peer.PeerGlobalSeq)
		case l.serverCookie != 0 && cookieChanged:
			l.restartPending = true
			if r.config.Policy != PeerNoReset {
				l.resetSessionLocked(ErrPeerReset)
			}
		case l.clientCookie == peer.PeerCookie, live, r.config.Policy.server():
			// Under policy.server the incoming connection wins a race.
		case !addrLess(key, r.self):
			return nil, answerFrame{transport.Wait, nil}, nil
		}
	}
	cookie, err := newCookie()
	if err != nil {
		return nil, answerFrame{}, err
	}
	l.dropTransportLocked()
	l.requeueLocked()
	l.replacing = true
	l.state = linkConnecting
	l.clientCookie, l.peerGlobalSeq = peer.PeerCookie, peer.PeerGlobalSeq
	l.beginSessionLocked()
	l.discardRequeuedUpToLocked(0)
	l.inSeq = 0
	l.serverCookie = cookie
	// The generation is this peer instance's from here on, as native
	// reuse_connection makes it before SERVER_IDENT is written: if the write
	// fails, the peer continues it with either identification frame.
	l.identity = LinkIdentity{
		Generation: l.identity.Generation, Auth: peer.Auth, PeerID: peer.PeerID,
		Addresses: slices.Clone(peer.Addresses), PeerGlobalSeq: peer.PeerGlobalSeq, Features: peer.Features,
		Name: name, NameEpoch: epoch, PeerRestarted: l.restartPending,
	}
	l.signal()
	return &linkClaim{link: l, attempt: l.attempt, fresh: fresh, admits: l.admitting, serverCookie: cookie, globalSeq: seq}, answerFrame{}, nil
}

// sameEntityLocked is the BoundServer check of an accepted connection
// continuing l (l.mu held).
func (r *Lossless) sameEntityLocked(l *Link, auth PeerAuth) error {
	if r.config.Policy != BoundServer || l.identity.Dialed || l.identity.Generation == 0 {
		return nil
	}
	held := l.identity.Auth
	if held.Entity != auth.Entity || held.GlobalID != auth.GlobalID {
		return fmt.Errorf("%w: the session at that address belongs to another entity", ErrPeerIdentity)
	}
	return nil
}

// complete hands t to the claimed link after SERVER_IDENT or RECONNECT_OK
// was written; false when the link moved on or closed meanwhile.
func (c *linkClaim) complete(t *Transport) bool {
	l := c.link
	l.mu.Lock()
	if l.attempt != c.attempt || l.state == linkClosed {
		closed := c.admits && l.state != linkClosed
		if closed {
			// A link whose first session this connection was setting up
			// is not left half set up.
			l.closeLocked(ErrLosslessRace)
		}
		l.mu.Unlock()
		if closed {
			l.reg.remove(l)
		}
		return false
	}
	defer l.mu.Unlock()
	if c.resume {
		l.resumes++
	}
	l.installLocked(t)
	return true
}

// abort releases a claim whose connection failed before completing it: a
// link whose first session the connection was setting up (one it created,
// or one whose Dial attempt it took over) is closed and removed, and an
// established one continues as after a fault.
func (c *linkClaim) abort() {
	l := c.link
	l.mu.Lock()
	if c.admits && l.state != linkClosed {
		// Not admitted for use: close it in the same section.
		l.closeLocked(ErrLosslessRace)
		l.mu.Unlock()
		l.reg.remove(l)
		return
	}
	if l.attempt != c.attempt || l.state == linkClosed {
		l.mu.Unlock()
		return
	}
	// Continue as a faulted session in the same critical section, so the
	// link is never observed as ready without a transport.
	l.replacing = false
	l.state = linkReady
	l.faultLocked(c.attempt)
	l.mu.Unlock()
}
