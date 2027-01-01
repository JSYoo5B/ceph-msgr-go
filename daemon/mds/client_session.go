package mds

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// mdsReconnectRecord is the CephFS features of the last MClientSession
// OPEN a CLIENT session's consumer sent, with its generation.
type mdsReconnectRecord struct {
	generation uint64
	features   []byte
}

// mdsClientDecoded is a received client message's decoded form.
type mdsClientDecoded struct {
	inbound *mdsproto.ClientInbound
	command *cephcommand.MgrCommandRequest
}

// decodeClient decodes a client's message on receipt, before it is
// acknowledged (LosslessConfig.DecodeSession), with the features of the
// session it arrived in: a refusal ends the session, wrapping
// message.ErrFrame. MCommand is decoded as a tell command; other types
// are delivered raw (nil).
func (n *Messenger) decodeClient(l *messenger.Link, id messenger.LinkIdentity, m message.Message) (any, error) {
	limit := n.options.MaxFrameSize
	if m.Type == ceph.TellCommandMessage {
		c, err := command.DecodeMgrCommandRequest(m, limit)
		if err != nil {
			return nil, malformed(err)
		}
		return &mdsClientDecoded{command: &c}, nil
	}
	in, known, err := mdsproto.DecodeClientInbound(m, id.Features, limit)
	if err != nil {
		return nil, malformed(err)
	}
	if !known {
		return nil, nil
	}
	if in.Reconnect != nil {
		n.recordMu.Lock()
		r, ok := n.reconnect[l]
		n.recordMu.Unlock()
		if ok && r.generation == id.Generation {
			if err := mdsproto.CheckReconnectVersion(in.Reconnect.Version, r.features); err != nil {
				return nil, malformed(err)
			}
		}
	}
	return &mdsClientDecoded{inbound: &in}, nil
}

// ClientIdentity is what a CLIENT's current session established. It
// holds no key or ticket material.
type ClientIdentity struct {
	// Generation numbers the session's generations from 1; it is 0 in
	// AuthorizeClient.
	Generation uint64
	// Entity (client.<id>), GlobalID, SecretID, TicketExpires and Caps are
	// the verified ticket's. The client's CLIENT_IDENT numeric name is its
	// GlobalID (checked).
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// Addresses is the client's presented address vector, the key of its
	// session: a client binds no socket, so what identifies it is the
	// client instance's nonce.
	Addresses     []ceph.Address
	PeerGlobalSeq uint64
	Features      uint64
	// PeerRestarted: the CLIENT_IDENT that began this generation carried a
	// client cookie different from the session it replaced (a restarted
	// client instance at the same address vector).
	PeerRestarted  bool
	ConnectionMode messenger.ConnectionMode
	// Remote is the socket peer of an accepted connection in
	// AuthorizeClient.
	Remote netip.AddrPort
}

func (id ClientIdentity) clone() ClientIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

func (n *Messenger) acceptedClientIdentity(peer messenger.AcceptedPeer, remote netip.AddrPort) ClientIdentity {
	t := policy.PeerTicket(peer.Auth)
	return ClientIdentity{
		Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID, TicketExpires: t.Expires,
		Caps: identityCaps(t), Addresses: daemon.DetachedAddresses(peer.Addresses), PeerGlobalSeq: peer.PeerGlobalSeq,
		Features: peer.Features, ConnectionMode: connect.Mode(n.options.ConnectionMode), Remote: remote,
	}
}

func (n *Messenger) clientIdentity(id messenger.LinkIdentity) ClientIdentity {
	t := policy.PeerTicket(id.Auth)
	return ClientIdentity{
		Generation: id.Generation, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: identityCaps(t), Addresses: daemon.DetachedAddresses(id.Addresses),
		PeerGlobalSeq: id.PeerGlobalSeq, Features: id.Features, PeerRestarted: id.PeerRestarted, ConnectionMode: connect.Mode(n.options.ConnectionMode),
	}
}

// ClientSession is the server side of one client's lossless session.
// It outlives its transports; its methods are safe for concurrent use.
//
// Daemon.Serve accepts CLIENT sessions. The client-traffic codecs
// in internal/proto/mds document the pinned
// encoders, the header versions each session's features admit and what
// stays raw. A client's messages are decoded with the features its current
// session negotiated; session state, capabilities, leases, locking and
// every reply's content stay with the consumer.
//
// A stock client writes MClientReconnect 5
// when the CephFS features of the MDS session it reconnects (the
// supported_features of the MClientSession OPEN it last received from that
// MDS) include MULTI_RECONNECT, and 3 otherwise (Client::send_reconnect).
// The library records the supported_features of each MClientSession OPEN
// the consumer sends, for the session generation it is sent in, before it
// is queued (and drops the record if the send is refused), and refuses, on
// receipt, a reconnect of the same generation whose header version is not
// the one they select (internal/proto/mds CheckReconnectVersion): the session
// ends with an error wrapping message.ErrFrame. A reconnect in any
// other generation, or before the consumer sent an OPEN, is not checked:
// after an MDS failover a stock client reconnects to the new instance with
// the features the previous instance sent it, which this session never
// saw.
type ClientSession struct {
	messenger *Messenger
	link      *messenger.Link
	// opens serializes the sends that record a reconnect selector.
	opens sync.Mutex

	formatMu         sync.Mutex
	formatGeneration uint64
	formats          mdsproto.ClientFormats
	capsObserved     bool
}

// A v5 session alone does not identify the release. In particular an
// early Reef client can send a v6 request. Prefer the actual fscrypt
// layout when known. A v1 renewal has no bearing on either trailer.
func (s *ClientSession) observeClientFormat(generation uint64, m message.Message) {
	if m.Type != ceph.ClientSessionMessage && m.Type != ceph.ClientRequestMessage && m.Type != ceph.ClientCapsMessage {
		return
	}
	s.formatMu.Lock()
	defer s.formatMu.Unlock()
	if generation < s.formatGeneration {
		return
	}
	if generation != s.formatGeneration {
		s.formatGeneration, s.formats, s.capsObserved = generation, mdsproto.ClientFormats{}, false
	}
	switch m.Type {
	case ceph.ClientSessionMessage:
		if m.Version != 1 {
			s.formats.Session5 = m.Version == 5
			if !s.capsObserved {
				s.formats.Caps11 = s.formats.Session5
			}
		}
	case ceph.ClientRequestMessage, ceph.ClientCapsMessage:
		s.capsObserved = true
		s.formats.Caps11 = m.Version == 5 || m.Version == 11
	}
}

func (s *ClientSession) clientFormats(generation uint64) mdsproto.ClientFormats {
	s.formatMu.Lock()
	defer s.formatMu.Unlock()
	if s.formatGeneration == generation {
		return s.formats
	}
	return mdsproto.ClientFormats{}
}

// Identity returns the current session's identity; its slices are copies.
func (s *ClientSession) Identity() ClientIdentity {
	return s.messenger.clientIdentity(s.link.Identity())
}

// State returns a local snapshot.
func (s *ClientSession) State() presence.LinkState { return daemoncore.LinkState(s.link) }

// Break closes the current transport as a transport fault would; the
// session stays in standby until the client resumes it.
func (s *ClientSession) Break() { s.link.Break() }

// Done is closed when the session has closed; Err is then its cause.
func (s *ClientSession) Done() <-chan struct{} { return s.link.Done() }

// Err is the session's terminal cause, nil while it is open.
func (s *ClientSession) Err() error { return s.link.Err() }

// Close is idempotent and ends the session: queued messages finish as not
// sent and written ones as uncertain, and the client's next reconnect is
// answered with a full SESSION_RESET.
func (s *ClientSession) Close() error {
	s.link.Close()
	return nil
}

// ClientMessage is one message a client delivered, in arrival order:
// the generation of the session it arrived in and that session's client
// identity, its header, owned copies of its segments and at most one
// decoded field: one of the client-traffic messages, or Command for an
// MCommand (`ceph tell mds.<name>` from a client). Every other type is raw.
// The exported fields report what arrived: Reply and Command.Reply answer
// on the session and generation, with the features and TID, captured at
// receipt. Version distinguishes absent fields from empty values. A 5/1
// Session carries no CapAuths or OldestClientTID. A 5/1 Request and an
// 11/1 Caps carry no FscryptAuth or FscryptFile. Only 13/1 Caps carries a
// SubvolumeID. Request.HeadVersion describes the embedded head separately.
type ClientMessage struct {
	Generation                             uint64
	Identity                               ClientIdentity
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Session    *cephmds.ClientSession
	Reconnect  *cephmds.InboundReconnect
	Reclaim    *cephmds.Reclaim
	Request    *cephmds.InboundRequest
	Caps       *cephmds.Caps
	CapRelease *cephmds.CapRelease
	Lease      *cephmds.Lease
	Metrics    *cephmds.ClientMetrics
	Command    *ClientCommand

	reply *mdsClientReply
}

// mdsClientReply is where a received message is answered, fixed at
// receipt.
type mdsClientReply struct {
	answered   daemon.Reply
	session    *ClientSession
	generation uint64
	features   uint64
}

// ClientCommand is a received MCommand: its TID, FSID field, command
// strings and bulk input (the data segment). Executing it, and the reply's
// content (a stock MDS answers -EACCES unless the caps allow everything,
// MDSDaemon::handle_command), are the consumer's.
type ClientCommand struct {
	Transaction uint64
	FSID        ceph.FSID
	Command     []string
	Input       []byte

	reply       *mdsClientReply
	transaction uint64
}

// Next returns the session's oldest undelivered message. Messages accepted
// before the session ended drain first; then Next returns an error
// wrapping ErrPeerExpired and the cause. ctx bounds only this call; a
// canceled call consumes nothing.
func (s *ClientSession) Next(ctx context.Context) (*ClientMessage, error) {
	m, err := s.link.Next(ctx)
	if err != nil {
		return nil, mdsLinkExpired(ctx, err)
	}
	d := m.Message
	reply := &mdsClientReply{session: s, generation: m.Generation, features: m.Identity.Features}
	out := &ClientMessage{
		Generation: m.Generation, Identity: s.messenger.clientIdentity(m.Identity).clone(),
		Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type, Priority: d.Priority,
		Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data,
		reply: reply,
	}
	if v, ok := m.Decoded.(*mdsClientDecoded); ok {
		if c := v.command; c != nil {
			out.Command = &ClientCommand{Transaction: d.Transaction, FSID: c.FSID, Command: c.Command, Input: d.Data, reply: reply, transaction: d.Transaction}
		}
		if in := v.inbound; in != nil {
			s.observeClientFormat(m.Generation, d)
			out.Session, out.Reconnect, out.Reclaim, out.Request = in.Session, in.Reconnect, in.Reclaim, in.Request
			out.Caps, out.CapRelease, out.Lease, out.Metrics = in.Caps, in.CapRelease, in.Lease, in.Metrics
		}
	}
	return out, nil
}

// Send encodes o for the session of generation, with that session's
// features, and queues it. After Next delivers a 5/1 session message,
// extended session replies use 5/1 and caps use 11/1. A request or caps
// message selects the caps layout independently by its fscrypt trailer.
// Head-only replies stay at 1/1. Supply zero for the automatic session
// version and omit fields the selected format lacks. Content the pinned encoder would not write for
// those features (cephmds.ErrServerMessageContent, cephmds.ErrServerMessageVersion), a frame over
// MaxFrameSize with its 41-byte header (messenger.ErrLimitExceeded), a stale
// generation (messenger.ErrStaleGeneration), a full queue or a closed session refuse
// it before any write, wrapping messenger.ErrNotSent. An MClientSession OPEN records
// its supported_features as the session's reconnect selector (see ClientSession).
// ctx bounds only that decision.
func (s *ClientSession) Send(ctx context.Context, generation uint64, o cephmds.ClientOutbound) (presence.Send, error) {
	id := s.link.Identity()
	if id.Generation != generation {
		return nil, daemon.NotSent(messenger.ErrStaleGeneration)
	}
	return s.send(ctx, generation, id.Features, o)
}

func (s *ClientSession) send(ctx context.Context, generation, features uint64, o cephmds.ClientOutbound) (presence.Send, error) {
	n := s.messenger
	data, err := s.clientFormats(generation).EncodeClientOutbound(o, features, n.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	if o.Session == nil || o.Session.Op != cephmds.SessionOpen {
		return sendLink(ctx, s.link, generation, data)
	}
	s.opens.Lock()
	defer s.opens.Unlock()
	l := s.link
	n.recordMu.Lock()
	previous, had := n.reconnect[l]
	n.reconnect[l] = mdsReconnectRecord{generation: generation, features: slices.Clone(o.Session.SupportedFeatures)}
	n.recordMu.Unlock()
	out, err := sendLink(ctx, l, generation, data)
	if err != nil {
		n.recordMu.Lock()
		// OPENs are serialized. Only the Done watcher can remove our
		// selector during Send. Its deletion must remain final.
		if _, present := n.reconnect[l]; had && present {
			n.reconnect[l] = previous
		} else {
			delete(n.reconnect, l)
		}
		n.recordMu.Unlock()
	}
	return out, err
}

// Reply sends o to the client that delivered m, for the session generation
// m arrived in and with its features, as Send does: once that generation
// is no longer current it is refused with messenger.ErrStaleGeneration. The header
// TID is o's (MClientReply and MClientRequestForward carry the request's
// TID, which is m.Transaction as received).
func (m *ClientMessage) Reply(ctx context.Context, o cephmds.ClientOutbound) (presence.Send, error) {
	h := m.reply
	if h == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received client message"))
	}
	return h.session.send(ctx, h.generation, h.features, o)
}

// Reply answers the command with MCommandReply and the TID captured at
// receipt: the signed result, the status string and output as the data
// segment, for the session generation the command arrived in. Copies share
// one handle. While a reply is in progress or once it has been queued,
// a second attempt returns an error wrapping presence.ErrReplyDuplicate
// and messenger.ErrNotSent.
// This refusal does not reopen the handle. Only the original attempt can
// release its claim by failing before the reply is queued. After session
// loss a retry remains bound to the original generation.
func (c *ClientCommand) Reply(ctx context.Context, result int32, status string, output []byte) (presence.Send, error) {
	h := c.reply
	if h == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received command"))
	}
	m, err := command.CommandReplyFor(ceph.TellCommandMessage, c.transaction, ceph.Result{Code: result, Message: status, Data: output}, h.session.messenger.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	if !h.answered.Claim() {
		return nil, daemon.NotSent(presence.ErrReplyDuplicate)
	}
	out, err := sendLink(ctx, h.session.link, h.generation, m)
	if errors.Is(err, messenger.ErrNotSent) {
		h.answered.Release()
	}
	return out, err
}
