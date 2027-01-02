package messenger

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// startDialLocked dials the peer in the background.
func (l *Link) startDialLocked() {
	l.state = linkConnecting
	l.attempt++
	ctx, cancel := context.WithCancel(l.reg.ctx)
	l.cancelDial = cancel
	l.reg.wg.Add(1)
	go l.redial(ctx, cancel, l.attempt)
	l.signal()
}

// redial retries while this attempt owns the link. Losing ownership
// cancels both an active handshake and a backoff wait.
func (l *Link) redial(ctx context.Context, cancel context.CancelFunc, attempt uint64) {
	defer l.reg.wg.Done()
	defer cancel()
	cfg := l.reg.config
	delay := time.Duration(0)
	backoff := cfg.InitialBackoff
	for {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
		}
		if ctx.Err() != nil {
			return
		}
		err := l.connect(ctx, attempt, nil)
		if err == nil || errors.Is(err, errSuperseded) {
			return
		}
		if owned, closed := l.attemptFailed(attempt, err, false); !owned || closed {
			return
		}
		if errors.Is(err, ErrLinkWait) {
			delay = cfg.MaxBackoff
		} else {
			delay = backoff
			backoff = min(2*backoff, cfg.MaxBackoff)
		}
	}
}

// ownsLocked reports that attempt is still the link's connection attempt
// in progress (mu held). Only that attempt may install a session, fail the
// link or close it; any other attempt or claim superseded it.
func (l *Link) ownsLocked(attempt uint64) bool {
	return l.attempt == attempt && l.state == linkConnecting
}

// attemptFailed ends the failed connection attempt of attempt when it
// still owns the link: a terminal error, or any error when final (Dial's
// single attempt), closes and removes the link in the same section that
// ends its admission; otherwise the attempt may retry. owned is false when
// the attempt was superseded, and nothing is changed then.
func (l *Link) attemptFailed(attempt uint64, err error, final bool) (owned, closed bool) {
	l.mu.Lock()
	if !l.ownsLocked(attempt) {
		l.mu.Unlock()
		return false, false
	}
	if final || terminalLinkError(err) {
		l.closeLocked(err)
		l.mu.Unlock()
		l.reg.remove(l)
		return true, true
	}
	if l.serverCookie != 0 {
		l.connectSeq++
	}
	l.mu.Unlock()
	return true, false
}

// terminalLinkError reports a failure that retrying cannot change.
func terminalLinkError(err error) bool {
	var refusal *ceph.AuthenticationError
	return errors.As(err, &refusal) || errors.Is(err, ceph.ErrFeatures) || errors.Is(err, ErrSessionPolicy) || errors.Is(err, errGlobalSeqExhausted) || errors.Is(err, ErrClosed)
}

// Dial returns the link to the peer whose address vector is target,
// establishing it first when none exists: one connection attempt, whose
// failure is returned and leaves no link. When that attempt identifies a
// new session, admit (if not nil) decides it, without locks, before it is
// installed; a non-nil error refuses it the same way. An existing link is
// returned as it is, established or not, once its first session is no
// longer being set up (admitting). If an accepted connection from the peer
// takes the link over while the attempt is in progress, the attempt no
// longer owns it: its failure ends nothing, and the link is then treated
// as one that already existed (the acceptor admitted the peer). A link
// that closes before it was admitted is replaced as if none existed. ctx
// and Close both end the attempt and admit's context, and Close returns
// only after the attempt has. ErrLinkWait means a competing connection
// won the race before this dial could publish a link.
func (r *Lossless) Dial(ctx context.Context, target []ceph.Address, admit func(context.Context, LinkIdentity) error) (*Link, error) {
	if r.config.Policy.server() {
		return nil, errors.New("ceph messenger: a server-only lossless session does not dial")
	}
	if len(target) == 0 || !msgr2Of(target).Endpoint.IsValid() {
		return nil, errors.New("ceph messenger: lossless peer needs an address with an endpoint")
	}
	for {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return nil, ErrClosed
		}
		l := r.links[msgr2Of(target)]
		if l == nil {
			l = r.newLinkLocked(target)
			l.attempt = 1
			l.admitting = true
			attemptCtx, cancel := context.WithCancel(ctx)
			l.cancelDial = cancel
			r.wg.Add(1)
			r.mu.Unlock()
			if owned, err := r.firstAttempt(attemptCtx, cancel, l, admit); owned {
				if err != nil {
					return nil, err
				}
				return l, nil
			}
			// Taken over by an accepted connection: its outcome decides,
			// as for a link that already existed.
		} else {
			r.mu.Unlock()
		}
		if out, err := r.await(ctx, l); out != nil || !errors.Is(err, errLinkGone) {
			return out, err
		}
	}
}

// errLinkGone tells Dial that a link it found closed before it was
// admitted, so a new one may be established.
var errLinkGone = errors.New("ceph messenger: link closed before admission")

// await returns l once its first session is no longer being set up, or
// an error once it closed (errLinkGone wrapping its cause).
func (r *Lossless) await(ctx context.Context, l *Link) (*Link, error) {
	for {
		l.mu.Lock()
		closed, admitting, changed, cause := l.state == linkClosed, l.admitting, l.changed, l.err
		l.mu.Unlock()
		switch {
		case closed:
			r.remove(l)
			return nil, fmt.Errorf("%w: %w", errLinkGone, cause)
		case !admitting:
			return l, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.ctx.Done():
			return nil, ErrClosed
		}
	}
}

// firstAttempt runs the first connection attempt of a link Dial created
// (r.wg counted for it). ctx ends with cancel, which the link holds. owned is
// false when another connection took the link over; the attempt then ended
// nothing.
func (r *Lossless) firstAttempt(ctx context.Context, cancel context.CancelFunc, l *Link, admit func(context.Context, LinkIdentity) error) (owned bool, err error) {
	defer r.wg.Done()
	defer cancel()
	defer context.AfterFunc(r.ctx, cancel)()
	err = l.connect(ctx, 1, admit)
	if err == nil {
		// Installed by this attempt, which ended the admission.
		l.mu.Lock()
		closed, cause := l.state == linkClosed, l.err
		l.mu.Unlock()
		if closed {
			r.remove(l)
			return true, cause
		}
		return true, nil
	}
	if r.ctx.Err() != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, errSuperseded) {
		err = fmt.Errorf("%w: %w", ErrClosed, err)
	}
	owned, _ = l.attemptFailed(1, err, true)
	return owned, err
}

// connect runs one outgoing connection attempt of attempt; admit, when not
// nil, decides a newly identified session before it is installed.
func (l *Link) connect(ctx context.Context, attempt uint64, admit func(context.Context, LinkIdentity) error) (err error) {
	cfg := l.reg.config
	ctx, cancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	defer cancel()
	conn, err := cfg.Dial(ctx, l.key)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	published := false
	defer func() {
		stop()
		if !published {
			_ = conn.Close()
		}
		if err != nil && ctx.Err() != nil && !errors.Is(err, errSuperseded) && !terminalLinkError(err) {
			err = ctx.Err()
		}
	}()
	if d, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(d); err != nil {
			return err
		}
	}
	auth, err := cfg.Authenticator()
	if err != nil {
		return err
	}
	stage := "banner"
	channel, err := authenticateChannel(conn, &stage, channelConfig{target: l.key, peer: cfg.PeerType, auth: auth, mode: cfg.Mode, limit: cfg.HandshakeLimit, self: cfg.Self, methods: cfg.Compression})
	if err != nil {
		return err
	}
	first, err := l.firstFrame(attempt)
	if err != nil {
		return err
	}
	if err := channel.write(first.Tag, first.Segments[0]); err != nil {
		return err
	}
	for range maxAcceptFrames {
		f, err := channel.r.Read()
		if err != nil {
			return err
		}
		if len(f.Segments) != 1 {
			return message.ErrFrame
		}
		next, t, err := l.answer(attempt, f, channel)
		if err != nil {
			return err
		}
		if t != nil {
			if admit != nil {
				l.mu.Lock()
				fresh, id := !l.pending.resume, l.pending.identity
				l.mu.Unlock()
				if fresh {
					id.Addresses = slices.Clone(id.Addresses)
					if err := admit(ctx, id); err != nil {
						return err
					}
				}
			}
			if !stop() {
				return ctx.Err()
			}
			if err := conn.SetDeadline(time.Time{}); err != nil {
				return err
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			if !l.ownsLocked(attempt) {
				return errSuperseded
			}
			channel.r.SetLimit(cfg.MessageLimit)
			channel.w.SetLimit(cfg.MessageLimit)
			t.Conn, t.reader, t.writer = conn, channel.r, channel.w
			l.commitLocked()
			l.installLocked(t)
			published = true
			return nil
		}
		if err := channel.write(next.Tag, next.Segments[0]); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: session establishment did not complete", message.ErrFrame)
}

// connectResult carries what an establishing answer decided, applied by
// commitLocked once the transport is published.
type connectResult struct {
	resume       bool
	serverCookie uint64
	peerSeq      uint64
	identity     LinkIdentity
}

// commitLocked applies the establishing answer with the transport (mu
// held).
func (l *Link) commitLocked() {
	c := l.pending
	l.pending = connectResult{}
	if c.resume {
		l.discardRequeuedUpToLocked(c.peerSeq)
		l.resumes++
		return
	}
	l.serverCookie = c.serverCookie
	l.peerGlobalSeq = c.identity.PeerGlobalSeq
	c.identity.Generation = l.identity.Generation
	l.identity = c.identity
}

// firstFrame is CLIENT_IDENT or SESSION_RECONNECT for attempt.
func (l *Link) firstFrame(attempt uint64) (transport.Frame, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownsLocked(attempt) {
		return transport.Frame{}, errSuperseded
	}
	var err error
	l.globalSeq, err = l.reg.instance.nextGlobalSeq(0)
	if err != nil {
		return transport.Frame{}, err
	}
	if l.serverCookie != 0 {
		return l.reconnectFrameLocked(), nil
	}
	return l.clientIdentLocked()
}

func (l *Link) reconnectFrameLocked() transport.Frame {
	rc := reconnectRequest{addresses: l.reg.config.Addresses, clientCookie: l.clientCookie, serverCookie: l.serverCookie, globalSeq: l.globalSeq, connectSeq: l.connectSeq, messageSeq: l.inSeq}
	return transport.Frame{Tag: transport.SessionReconnect, Segments: [][]byte{rc.payload()}}
}

func (l *Link) clientIdentLocked() (transport.Frame, error) {
	if l.clientCookie == 0 {
		c, err := newCookie()
		if err != nil {
			return transport.Frame{}, err
		}
		l.clientCookie = c
	}
	l.beginSessionLocked()
	cfg := l.reg.config
	name, epoch := cfg.Name, uint64(0)
	if cfg.NameOf != nil {
		name, epoch = cfg.NameOf()
	}
	l.identName, l.identEpoch = name, epoch
	ident := clientIdentification{addresses: cfg.Addresses, target: l.key, name: name, globalSeq: l.globalSeq, supported: cfg.Supported, required: cfg.Required, cookie: l.clientCookie}
	return transport.Frame{Tag: transport.ClientIdent, Segments: [][]byte{ident.payload()}}, nil
}

// answer handles one frame answering CLIENT_IDENT or SESSION_RECONNECT:
// the next frame to send, or the transport fields of an established
// session (whose state commitLocked applies).
func (l *Link) answer(attempt uint64, f transport.Frame, channel *authenticatedChannel) (transport.Frame, *Transport, error) {
	cfg := l.reg.config
	d := wire.NewDecoder(f.Segments[0])
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownsLocked(attempt) {
		return transport.Frame{}, nil, errSuperseded
	}
	// serverCookie selected the frame this attempt sent (firstFrame) and
	// changes only with the next one, so it tells which answers belong to it.
	reconnecting := l.serverCookie != 0
	switch f.Tag {
	case transport.ServerIdent, transport.IdentMissingFeatures:
		if reconnecting {
			return transport.Frame{}, nil, fmt.Errorf("%w: tag %d answers SESSION_RECONNECT", message.ErrFrame, f.Tag)
		}
	case transport.SessionReconnectOK, transport.SessionRetry, transport.SessionRetryGlobal, transport.SessionReset:
		if !reconnecting {
			return transport.Frame{}, nil, fmt.Errorf("%w: tag %d answers CLIENT_IDENT", message.ErrFrame, f.Tag)
		}
	}
	switch f.Tag {
	case transport.ServerIdent:
		id, err := decodeServerIdentification(d)
		if err != nil {
			return transport.Frame{}, nil, err
		}
		addresses, gid, globalSeq, supported, required, flags, cookie := id.addresses, id.name, id.globalSeq, id.supported, id.required, id.flags, id.cookie
		if !slices.Contains(addresses, l.key) {
			return transport.Frame{}, nil, fmt.Errorf("%w: server identification does not include the target", transport.ErrAuthentication)
		}
		if flags != 0 || cookie == 0 {
			return transport.Frame{}, nil, fmt.Errorf("%w: a lossless session requires flags 0 and a server cookie, got flags %#x", ErrSessionPolicy, flags)
		}
		if cfg.Required&^supported != 0 || required&^cfg.Supported != 0 {
			return transport.Frame{}, nil, fmt.Errorf("%w: peer supports %#x, requires %#x", ceph.ErrFeatures, supported, required)
		}
		features := supported & cfg.Supported
		l.pending = connectResult{serverCookie: cookie, identity: LinkIdentity{Dialed: true, PeerID: gid, Addresses: addresses, PeerGlobalSeq: globalSeq, Features: features, Name: l.identName, NameEpoch: l.identEpoch}}
		return transport.Frame{}, &Transport{GlobalID: channel.globalID, Features: features, Compression: Compression(channel.compression)}, nil
	case transport.SessionReconnectOK, transport.SessionRetry, transport.SessionRetryGlobal, transport.SessionReset:
		reply, err := decodeReconnectAnswer(f.Tag, d, l.reg.instance, true)
		if err != nil {
			return transport.Frame{}, nil, err
		}
		switch f.Tag {
		case transport.SessionReconnectOK:
			seq := reply.sequence
			if seq > l.sentUpToLocked() {
				// Received more than was ever written: the attempt fails
				// before any session state changes.
				return transport.Frame{}, nil, fmt.Errorf("%w: reconnect acknowledges sequence %d, never written", message.ErrFrame, seq)
			}
			l.pending = connectResult{resume: true, peerSeq: seq}
			return transport.Frame{}, &Transport{GlobalID: channel.globalID, Features: l.identity.Features, Compression: Compression(channel.compression)}, nil
		case transport.SessionRetry:
			l.connectSeq = reply.sequence
			return l.reconnectFrameLocked(), nil, nil
		case transport.SessionRetryGlobal:
			l.globalSeq = reply.sequence
			return l.reconnectFrameLocked(), nil, nil
		}
		if reply.full {
			l.resetSessionLocked(ErrPeerReset)
		} else {
			l.serverCookie, l.connectSeq, l.inSeq = 0, 0, 0
		}
		// The session the following CLIENT_IDENT establishes is a new one.
		l.established = true
		f, err := l.clientIdentLocked()
		return f, nil, err
	case transport.Wait:
		if err := d.Done(); err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return transport.Frame{}, nil, ErrLinkWait
	case transport.IdentMissingFeatures:
		missing := d.U64()
		if err := d.Done(); err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return transport.Frame{}, nil, fmt.Errorf("%w: peer requires 0x%016x", ceph.ErrFeatures, missing)
	}
	return transport.Frame{}, nil, fmt.Errorf("%w: tag %d during session establishment", message.ErrFrame, f.Tag)
}
