package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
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

// MDS-peer sessions of the MDS messenger (internal/mdsrole part 2;
// mds_messenger.go states the session policy). The cache and migrator
// messages are the codec's (internal/proto/mds peer_messages.go, peer_cache.go
// and peer_migrator.go), whose comments name the pinned encoders, the
// versions admitted and what stays raw.

// Cache and migrator message content (internal/proto/mds).
type (
	MDSDirFrag              = mdsproto.DirFrag
	MDSEntityName           = mdsproto.EntityName
	MDSMetaReqID            = mdsproto.MetaReqID
	MDSAuthority            = mdsproto.Authority
	MDSBackpointer          = mdsproto.Backpointer
	MDSSubtreeBounds        = mdsproto.SubtreeBounds
	MDSResolve              = mdsproto.Resolve
	MDSResolveCommit        = mdsproto.ResolveCommit
	MDSResolveAck           = mdsproto.ResolveAck
	MDSCacheRejoin          = mdsproto.CacheRejoin
	MDSDiscover             = mdsproto.Discover
	MDSDiscoverReply        = mdsproto.DiscoverReply
	MDSDirUpdate            = mdsproto.DirUpdate
	MDSExpireInode          = mdsproto.ExpireInode
	MDSExpireDir            = mdsproto.ExpireDir
	MDSExpireDentry         = mdsproto.ExpireDentry
	MDSExpireDentries       = mdsproto.ExpireDentries
	MDSExpireRealm          = mdsproto.ExpireRealm
	MDSCacheExpire          = mdsproto.CacheExpire
	MDSDentryUnlink         = mdsproto.DentryUnlink
	MDSDentryLink           = mdsproto.DentryLink
	MDSFragmentNotify       = mdsproto.FragmentNotify
	MDSFragmentNotifyAck    = mdsproto.FragmentNotifyAck
	MDSFindIno              = mdsproto.FindIno
	MDSFindInoReply         = mdsproto.FindInoReply
	MDSOpenIno              = mdsproto.OpenIno
	MDSOpenInoReply         = mdsproto.OpenInoReply
	MDSSnapUpdate           = mdsproto.SnapUpdate
	MDSExportDirDiscover    = mdsproto.ExportDirDiscover
	MDSExportDirDiscoverAck = mdsproto.ExportDirDiscoverAck
	MDSExportDirCancel      = mdsproto.ExportDirCancel
	MDSExportDirPrep        = mdsproto.ExportDirPrep
	MDSExportDirPrepAck     = mdsproto.ExportDirPrepAck
	MDSExportDir            = mdsproto.ExportDir
	MDSExportDirAck         = mdsproto.ExportDirAck
	MDSExportDirNotify      = mdsproto.ExportDirNotify
	MDSExportDirNotifyAck   = mdsproto.ExportDirNotifyAck
	MDSExportDirFinish      = mdsproto.ExportDirFinish
	MDSExportCaps           = mdsproto.ExportCaps
	MDSExportCapsAck        = mdsproto.ExportCapsAck
	MDSGatherCaps           = mdsproto.GatherCaps
)

// Message types of the cache and migrator messages, and of MMDSMap.
const (
	MDSResolveMessage              = ceph.MDSResolveMessage
	MDSResolveAckMessage           = ceph.MDSResolveAckMessage
	MDSCacheRejoinMessage          = ceph.MDSCacheRejoinMessage
	MDSDiscoverMessage             = ceph.MDSDiscoverMessage
	MDSDiscoverReplyMessage        = ceph.MDSDiscoverReplyMessage
	MDSDirUpdateMessage            = ceph.MDSDirUpdateMessage
	MDSCacheExpireMessage          = ceph.MDSCacheExpireMessage
	MDSDentryUnlinkMessage         = ceph.MDSDentryUnlinkMessage
	MDSFragmentNotifyMessage       = ceph.MDSFragmentNotifyMessage
	MDSDentryLinkMessage           = ceph.MDSDentryLinkMessage
	MDSFindInoMessage              = ceph.MDSFindInoMessage
	MDSFindInoReplyMessage         = ceph.MDSFindInoReplyMessage
	MDSOpenInoMessage              = ceph.MDSOpenInoMessage
	MDSOpenInoReplyMessage         = ceph.MDSOpenInoReplyMessage
	MDSSnapUpdateMessage           = ceph.MDSSnapUpdateMessage
	MDSFragmentNotifyAckMessage    = ceph.MDSFragmentNotifyAckMessage
	MDSExportDirDiscoverMessage    = ceph.MDSExportDirDiscoverMessage
	MDSExportDirDiscoverAckMessage = ceph.MDSExportDirDiscoverAckMessage
	MDSExportDirCancelMessage      = ceph.MDSExportDirCancelMessage
	MDSExportDirPrepMessage        = ceph.MDSExportDirPrepMessage
	MDSExportDirPrepAckMessage     = ceph.MDSExportDirPrepAckMessage
	MDSExportDirMessage            = ceph.MDSExportDirMessage
	MDSExportDirAckMessage         = ceph.MDSExportDirAckMessage
	MDSExportDirNotifyMessage      = ceph.MDSExportDirNotifyMessage
	MDSExportDirNotifyAckMessage   = ceph.MDSExportDirNotifyAckMessage
	MDSExportDirFinishMessage      = ceph.MDSExportDirFinishMessage
	MDSExportCapsMessage           = ceph.MDSExportCapsMessage
	MDSExportCapsAckMessage        = ceph.MDSExportCapsAckMessage
	MDSGatherCapsMessage           = ceph.MDSGatherCapsMessage
	MDSMapMessage                  = ceph.MDSMapMessage
)

// MMDSCacheRejoin ops.
const (
	MDSCacheRejoinWeak   = mdsproto.CacheRejoinWeak
	MDSCacheRejoinStrong = mdsproto.CacheRejoinStrong
	MDSCacheRejoinAck    = mdsproto.CacheRejoinAck
)

// MDSPeerContent holds exactly one decoded cache or migrator message.
type MDSPeerContent = mdsproto.PeerMessage

var (
	// ErrMDSPeerContent refuses MDS-peer content the pinned encoder could
	// not have written, or an outbound message with not exactly one field
	// set; nothing was sent. A received message the decoder refuses this
	// way ends its session (ErrMalformedMessage).
	ErrMDSPeerContent = mdsproto.ErrPeerMessageContent
	// ErrMDSPeerVersion identifies an MDS-peer message whose header version
	// is not the one the pinned encoder writes.
	ErrMDSPeerVersion = mdsproto.ErrPeerMessageVersion
)

// MDSPeerIdentity is what an MDS peer's current session established. It
// holds no key or ticket material.
type MDSPeerIdentity struct {
	// Generation numbers the peer's sessions from 1; it is 0 in
	// AuthorizePeer.
	Generation uint64
	// Dialed reports that this daemon identified the session
	// (CLIENT_IDENT).
	Dialed bool
	// PeerName is the peer's presented messenger name (CLIENT_IDENT or
	// SERVER_IDENT numeric name: MDSRankNone, a rank or its GID). It is not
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
	Addresses     []presence.ManagerAddress
	PeerGlobalSeq uint64
	Features      uint64
	// PeerRestarted: the accepted CLIENT_IDENT that began this generation
	// carried a client cookie different from the session it replaced.
	PeerRestarted  bool
	ConnectionMode messenger.ConnectionMode
	// Remote is the socket peer of an accepted connection in AuthorizePeer.
	Remote netip.AddrPort
}

func (n *MDSMessenger) acceptedPeerIdentity(peer messenger.AcceptedPeer, remote netip.AddrPort) MDSPeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return MDSPeerIdentity{
		PeerName: peer.PeerID, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: identityCaps(t), Addresses: presence.ManagerAddresses(peer.Addresses),
		PeerGlobalSeq: peer.PeerGlobalSeq, Features: peer.Features, ConnectionMode: connect.Mode(n.options.ConnectionMode), Remote: remote,
	}
}

// peerIdentity is a peer's identity from its link.
func (n *MDSMessenger) peerIdentity(id messenger.LinkIdentity) MDSPeerIdentity {
	out := MDSPeerIdentity{
		Generation: id.Generation, Dialed: id.Dialed, PeerName: id.PeerID, Addresses: presence.ManagerAddresses(id.Addresses),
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
	content *MDSPeerContent
	mdsMap  *mds.MapUpdate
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

// MDSPeer is the lossless session with one MDS peer address vector. It
// outlives its transports; its methods are safe for concurrent use.
type MDSPeer struct {
	messenger *MDSMessenger
	link      *messenger.Link
}

// Identity returns the current session's identity; its slices are copies.
func (p *MDSPeer) Identity() MDSPeerIdentity { return p.messenger.peerIdentity(p.link.Identity()) }

// State returns a local snapshot.
func (p *MDSPeer) State() MDSLinkState { return linkState(p.link) }

// Break closes the current transport as a transport fault would; the
// session resumes as native does (standby until a message is queued, or
// reconnecting at once).
func (p *MDSPeer) Break() { p.link.Break() }

// Done is closed when the peer has closed; Err is then its cause.
func (p *MDSPeer) Done() <-chan struct{} { return p.link.Done() }

// Err is the peer's terminal cause, nil while it is open.
func (p *MDSPeer) Err() error { return p.link.Err() }

// Close is idempotent and ends the session: queued messages finish as not
// sent and written ones as uncertain. A later DialPeer or accepted
// connection from the peer begins a new session.
func (p *MDSPeer) Close() error {
	p.link.Close()
	return nil
}

// MDSPeerMessage is one message an MDS peer delivered, in arrival order:
// the generation of the session it arrived in and that session's peer
// identity (its slices owned), its header, owned copies of
// its segments and, for a cache or migrator message, Content (exactly one
// field set), for an MMDSMap, MDSMap (the map as decoded, FilesystemID -1
// and SourceGeneration the session generation); every other type is raw.
// Decoded structures alias the segments. The exported fields report what
// arrived: Reply answers on the session and generation captured at
// receipt, so editing them never changes where a reply goes.
type MDSPeerMessage struct {
	Generation uint64
	// Identity is the identity of the session the message arrived in, as
	// it stood at receipt; MDSPeer.Identity may already describe a later
	// session (another generation or peer name) when the message drains.
	Identity                               MDSPeerIdentity
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Content *MDSPeerContent
	MDSMap  *mds.MapUpdate

	peer       *MDSPeer
	generation uint64
}

// Next returns the peer's oldest undelivered message. Messages accepted
// before the peer ended drain first; then Next returns an error wrapping
// ErrMDSPeerExpired and the cause. ctx bounds only this call; a canceled
// call consumes nothing.
func (p *MDSPeer) Next(ctx context.Context) (*MDSPeerMessage, error) {
	m, err := p.link.Next(ctx)
	if err != nil {
		return nil, mdsLinkExpired(ctx, err)
	}
	d := m.Message
	out := &MDSPeerMessage{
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

// MDSPeerMap is an MMDSMap to send: the filesystem's FSID, the encoded
// MDSMap (the current form, which DecodeMDSMap admits) and the map's
// filesystem name, which a stock rank leaves empty.
type MDSPeerMap struct {
	FSID   ceph.FSID
	Map    []byte
	FSName string
}

// MDSPeerOutbound is one message to send to an MDS peer: exactly one field
// set. Content and MDSMap are encoded as the pinned encoder writes them;
// Raw is any other message, sent as given (the library assigns its
// sequence).
type MDSPeerOutbound struct {
	Content *MDSPeerContent
	MDSMap  *MDSPeerMap
	Raw     *presence.OutboundMessage
}

func (o MDSPeerOutbound) encode(limit uint32) (message.Message, error) {
	n := 0
	for _, set := range []bool{o.Content != nil, o.MDSMap != nil, o.Raw != nil} {
		if set {
			n++
		}
	}
	switch {
	case n != 1:
		return message.Message{}, fmt.Errorf("%w: an outbound MDS-peer message needs exactly one field, %d set", ErrMDSPeerContent, n)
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
// pinned encoder would not write (ErrMDSPeerContent), a frame over
// MaxFrameSize with its 41-byte header (messenger.ErrLimitExceeded), a stale
// generation (ErrStaleGeneration), a full queue or a closed peer refuse it
// before any write, wrapping messenger.ErrNotSent. ctx bounds only that decision.
func (p *MDSPeer) Send(ctx context.Context, generation uint64, m MDSPeerOutbound) (*MDSSend, error) {
	data, err := m.encode(p.messenger.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	return sendLink(ctx, p.link, generation, data)
}

// Reply sends r to the peer that delivered m, for the session generation m
// arrived in, as Send does: once that generation is no longer current it is
// refused with ErrStaleGeneration. Any number of replies may answer one
// message; which ones a message needs is the consumer's.
func (m *MDSPeerMessage) Reply(ctx context.Context, r MDSPeerOutbound) (*MDSSend, error) {
	if m.peer == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received MDS-peer message"))
	}
	return m.peer.Send(ctx, m.generation, r)
}
