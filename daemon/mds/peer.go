package mds

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Daemon.Serve accepts MDS peers. The cache and migrator codecs in
// internal/proto/mds document the pinned encoders, the versions admitted
// and what stays raw.

// Message types of the cache and migrator messages, and of MMDSMap.
const (
	// ResolveMessage selects the resolve message on the MDS peer session.
	ResolveMessage = ceph.MDSResolveMessage
	// ResolveAckMessage selects the resolve ack message on the MDS peer session.
	ResolveAckMessage = ceph.MDSResolveAckMessage
	// CacheRejoinMessage selects the cache rejoin message on the MDS peer session.
	CacheRejoinMessage = ceph.MDSCacheRejoinMessage
	// DiscoverMessage selects the discover message on the MDS peer session.
	DiscoverMessage = ceph.MDSDiscoverMessage
	// DiscoverReplyMessage selects the discover reply message on the MDS peer session.
	DiscoverReplyMessage = ceph.MDSDiscoverReplyMessage
	// DirUpdateMessage selects the dir update message on the MDS peer session.
	DirUpdateMessage = ceph.MDSDirUpdateMessage
	// CacheExpireMessage selects the cache expire message on the MDS peer session.
	CacheExpireMessage = ceph.MDSCacheExpireMessage
	// DentryUnlinkMessage selects the dentry unlink message on the MDS peer session.
	DentryUnlinkMessage = ceph.MDSDentryUnlinkMessage
	// FragmentNotifyMessage selects the fragment notify message on the MDS peer session.
	FragmentNotifyMessage = ceph.MDSFragmentNotifyMessage
	// DentryLinkMessage selects the dentry link message on the MDS peer session.
	DentryLinkMessage = ceph.MDSDentryLinkMessage
	// FindInoMessage selects the find ino message on the MDS peer session.
	FindInoMessage = ceph.MDSFindInoMessage
	// FindInoReplyMessage selects the find ino reply message on the MDS peer session.
	FindInoReplyMessage = ceph.MDSFindInoReplyMessage
	// OpenInoMessage selects the open ino message on the MDS peer session.
	OpenInoMessage = ceph.MDSOpenInoMessage
	// OpenInoReplyMessage selects the open ino reply message on the MDS peer session.
	OpenInoReplyMessage = ceph.MDSOpenInoReplyMessage
	// SnapUpdateMessage selects the snap update message on the MDS peer session.
	SnapUpdateMessage = ceph.MDSSnapUpdateMessage
	// FragmentNotifyAckMessage selects the fragment notify ack message on the MDS peer session.
	FragmentNotifyAckMessage = ceph.MDSFragmentNotifyAckMessage
	// ExportDirDiscoverMessage selects the export dir discover message on the MDS peer session.
	ExportDirDiscoverMessage = ceph.MDSExportDirDiscoverMessage
	// ExportDirDiscoverAckMessage selects the export dir discover ack message on the MDS peer session.
	ExportDirDiscoverAckMessage = ceph.MDSExportDirDiscoverAckMessage
	// ExportDirCancelMessage selects the export dir cancel message on the MDS peer session.
	ExportDirCancelMessage = ceph.MDSExportDirCancelMessage
	// ExportDirPrepMessage selects the export dir prep message on the MDS peer session.
	ExportDirPrepMessage = ceph.MDSExportDirPrepMessage
	// ExportDirPrepAckMessage selects the export dir prep ack message on the MDS peer session.
	ExportDirPrepAckMessage = ceph.MDSExportDirPrepAckMessage
	// ExportDirMessage selects the export dir message on the MDS peer session.
	ExportDirMessage = ceph.MDSExportDirMessage
	// ExportDirAckMessage selects the export dir ack message on the MDS peer session.
	ExportDirAckMessage = ceph.MDSExportDirAckMessage
	// ExportDirNotifyMessage selects the export dir notify message on the MDS peer session.
	ExportDirNotifyMessage = ceph.MDSExportDirNotifyMessage
	// ExportDirNotifyAckMessage selects the export dir notify ack message on the MDS peer session.
	ExportDirNotifyAckMessage = ceph.MDSExportDirNotifyAckMessage
	// ExportDirFinishMessage selects the export dir finish message on the MDS peer session.
	ExportDirFinishMessage = ceph.MDSExportDirFinishMessage
	// ExportCapsMessage selects the export caps message on the MDS peer session.
	ExportCapsMessage = ceph.MDSExportCapsMessage
	// ExportCapsAckMessage selects the export caps ack message on the MDS peer session.
	ExportCapsAckMessage = ceph.MDSExportCapsAckMessage
	// GatherCapsMessage selects the gather caps message on the MDS peer session.
	GatherCapsMessage = ceph.MDSGatherCapsMessage
	// MapMessage selects the map message on the MDS peer session.
	MapMessage = ceph.MDSMapMessage
)

// PeerIdentity is what an MDS peer's current session established. It
// holds no key or ticket material.
type PeerIdentity struct {
	// Generation numbers the peer's sessions from 1; it is 0 in
	// AuthorizePeer.
	Generation uint64
	// Dialed reports that this daemon identified the session
	// (CLIENT_IDENT).
	Dialed bool
	// PeerName is the peer's presented messenger name (CLIENT_IDENT or
	// SERVER_IDENT numeric name: RankNone, a rank or its GID). It is not
	// covered by authentication: nothing binds it to the ticket.
	PeerName uint64
	// Entity, GlobalID, SecretID, TicketExpires and Caps are the verified
	// ticket's (accepted sessions only; a dialed peer proved only the MDS
	// service secret).
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// Addresses is the peer's presented address vector.
	Addresses     []ceph.Address
	PeerGlobalSeq uint64
	Features      uint64
	// PeerRestarted: the accepted CLIENT_IDENT that began this generation
	// carried a client cookie different from the session it replaced.
	PeerRestarted  bool
	ConnectionMode messenger.ConnectionMode
	// Remote is the socket peer of an accepted connection in AuthorizePeer.
	Remote netip.AddrPort
}

func (n *Messenger) acceptedPeerIdentity(peer messenger.AcceptedPeer, remote netip.AddrPort) PeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return PeerIdentity{
		PeerName: peer.PeerID, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: identityCaps(t), Addresses: daemon.DetachedAddresses(peer.Addresses),
		PeerGlobalSeq: peer.PeerGlobalSeq, Features: peer.Features, ConnectionMode: connect.Mode(n.options.ConnectionMode), Remote: remote,
	}
}

// peerIdentity is a peer's identity from its link.
func (n *Messenger) peerIdentity(id messenger.LinkIdentity) PeerIdentity {
	out := PeerIdentity{
		Generation: id.Generation, Dialed: id.Dialed, PeerName: id.PeerID, Addresses: daemon.DetachedAddresses(id.Addresses),
		PeerGlobalSeq: id.PeerGlobalSeq, Features: id.Features, PeerRestarted: id.PeerRestarted, ConnectionMode: connect.Mode(n.options.ConnectionMode),
	}
	if !id.Dialed {
		t := policy.PeerTicket(id.Auth)
		out.Entity, out.GlobalID, out.SecretID, out.TicketExpires, out.Caps = ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), t.GlobalID, t.SecretID, t.Expires, identityCaps(t)
	}
	return out
}

// mdsPeerDecoded is a received message's decoded form.
type mdsPeerDecoded struct {
	content *cephmds.PeerMessage
	mdsMap  *mdsclient.MapUpdate
}

// decodeMDSPeer decodes each cache and migrator message, and MMDSMap, on
// receipt, before it is acknowledged (LosslessConfig.Decode): a refusal
// ends the peer, wrapping ErrMalformedMessage. Other types are delivered
// raw (nil).
func decodeMDSPeer(limit uint32) func(message.Message) (any, error) {
	return func(m message.Message) (any, error) {
		if m.Type == ceph.MDSMapMessage {
			decoded, err := mdsproto.DecodeMDSMapMessage(m, limit)
			if err != nil {
				return nil, malformed(err)
			}
			update := mdsConversions.MapUpdate(decoded, -1, 0)
			return &mdsPeerDecoded{mdsMap: &update}, nil
		}
		p, known, err := mdsproto.DecodePeerMessage(m, limit)
		if err != nil {
			return nil, malformed(err)
		}
		if !known {
			return nil, nil
		}
		return &mdsPeerDecoded{content: &p}, nil
	}
}

// malformed wraps a decoder's refusal in ErrMalformedMessage.
func malformed(err error) error {
	if errors.Is(err, message.ErrFrame) {
		return err
	}
	return fmt.Errorf("%w: %w", message.ErrFrame, err)
}

// Peer is the lossless session with one MDS peer address vector. It
// outlives its transports; its methods are safe for concurrent use.
type Peer struct {
	messenger *Messenger
	link      *messenger.Link
}

// Identity returns the current session's identity; its slices are copies.
func (p *Peer) Identity() PeerIdentity { return p.messenger.peerIdentity(p.link.Identity()) }

// State returns a local snapshot.
func (p *Peer) State() LinkState { return linkState(p.link) }

// Break closes the current transport as a transport fault would; the
// session resumes as native does (standby until a message is queued, or
// reconnecting at once).
func (p *Peer) Break() { p.link.Break() }

// Done is closed when the peer has closed; Err is then its cause.
func (p *Peer) Done() <-chan struct{} { return p.link.Done() }

// Err is the peer's terminal cause, nil while it is open.
func (p *Peer) Err() error { return p.link.Err() }

// Close is idempotent and ends the session: queued messages finish as not
// sent and written ones as uncertain. A later DialPeer or accepted
// connection from the peer begins a new session.
func (p *Peer) Close() error {
	p.link.Close()
	return nil
}

// PeerMessage is one message an MDS peer delivered, in arrival order:
// the generation of the session it arrived in and that session's peer
// identity (its slices owned), its header, owned copies of
// its segments and, for a cache or migrator message, Content (exactly one
// field set), for an MMDSMap, MDSMap (the map as decoded, FilesystemID -1
// and SourceGeneration the session generation); every other type is raw.
// Decoded structures alias the segments. The exported fields report what
// arrived: Reply answers on the session and generation captured at
// receipt, so editing them never changes where a reply goes.
type PeerMessage struct {
	Generation uint64
	// Identity is the identity of the session the message arrived in, as
	// it stood at receipt; Peer.Identity may already describe a later
	// session (another generation or peer name) when the message drains.
	Identity                               PeerIdentity
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Content *cephmds.PeerMessage
	MDSMap  *mdsclient.MapUpdate

	peer       *Peer
	generation uint64
}

// Next returns the peer's oldest undelivered message. Messages accepted
// before the peer ended drain first; then Next returns an error wrapping
// ErrPeerExpired and the cause. ctx bounds only this call; a canceled
// call consumes nothing.
func (p *Peer) Next(ctx context.Context) (*PeerMessage, error) {
	m, err := p.link.Next(ctx)
	if err != nil {
		return nil, mdsLinkExpired(ctx, err)
	}
	d := m.Message
	out := &PeerMessage{
		Generation: m.Generation, Identity: p.messenger.peerIdentity(m.Identity), Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type, Priority: d.Priority,
		Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data,
		peer: p, generation: m.Generation,
	}
	if v, ok := m.Decoded.(*mdsPeerDecoded); ok {
		out.Content, out.MDSMap = v.content, v.mdsMap
		if out.MDSMap != nil {
			out.MDSMap.SourceGeneration = m.Generation
		}
	}
	return out, nil
}

// PeerMap is an MMDSMap to send: the filesystem's FSID, the encoded
// MDSMap (the current form, which DecodeMDSMap admits) and the map's
// filesystem name, which a stock rank leaves empty.
type PeerMap struct {
	FSID   ceph.FSID
	Map    []byte
	FSName string
}

// PeerOutbound is one message to send to an MDS peer: exactly one field
// set. Content and MDSMap are encoded as the pinned encoder writes them;
// Raw is any other message, sent as given (the library assigns its
// sequence).
type PeerOutbound struct {
	Content *cephmds.PeerMessage
	MDSMap  *PeerMap
	Raw     *presence.OutboundMessage
}

func (o PeerOutbound) encode(limit uint32) (message.Message, error) {
	n := 0
	for _, set := range []bool{o.Content != nil, o.MDSMap != nil, o.Raw != nil} {
		if set {
			n++
		}
	}
	switch {
	case n != 1:
		return message.Message{}, fmt.Errorf("%w: an outbound MDS-peer message needs exactly one field, %d set", cephmds.ErrPeerMessageContent, n)
	case o.Content != nil:
		return mdsproto.EncodePeerMessage(*o.Content, limit)
	case o.MDSMap != nil:
		return mdsproto.EncodeMDSMapMessage(o.MDSMap.FSID, o.MDSMap.Map, o.MDSMap.FSName, limit)
	}
	r := o.Raw
	return message.Message{Transaction: r.Transaction, Type: r.Type, Priority: r.Priority, Version: r.Version,
		CompatVersion: r.CompatVersion, Front: r.Front, Middle: r.Middle, Data: r.Data}, nil
}

// Send encodes m and queues it for the session of generation. Content the
// pinned encoder would not write (cephmds.ErrPeerMessageContent), a frame over
// MaxFrameSize with its 41-byte header (messenger.ErrLimitExceeded), a stale
// generation (presence.ErrStaleGeneration), a full queue or a closed peer refuse it
// before any write, wrapping messenger.ErrNotSent. ctx bounds only that decision.
func (p *Peer) Send(ctx context.Context, generation uint64, m PeerOutbound) (*Send, error) {
	data, err := m.encode(p.messenger.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	return sendLink(ctx, p.link, generation, data)
}

// Reply sends r to the peer that delivered m, for the session generation m
// arrived in, as Send does: once that generation is no longer current it is
// refused with presence.ErrStaleGeneration. Any number of replies may answer one
// message; which ones a message needs is the consumer's.
func (m *PeerMessage) Reply(ctx context.Context, r PeerOutbound) (*Send, error) {
	if m.peer == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received MDS-peer message"))
	}
	return m.peer.Send(ctx, m.generation, r)
}
