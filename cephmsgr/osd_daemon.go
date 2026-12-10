package cephmsgr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD daemon role, part 1 (internal/osdrole states the source facts it rests
// on; these doc comments are its contract): an OSD identity's MON control
// channel, its MGR session (osd_manager.go) and its heartbeat sessions
// (osd_heartbeat.go). The library is the protocol layer
// only: it decides nothing about failure, placement or map application.
//
// Identity. An OSDDaemon authenticates osd.<id> to a MON with the native
// OSD want_keys (MON, OSD, MGR and AUTH) and presents, on every MON session,
// HELLO entity type OSD, CLIENT_IDENT numeric name <id> and the consumer's
// public address vector, as a stock OSD's ms_public does. A stock MON takes
// the OSD's ID from that name and records and checks that address vector as
// the OSD's public address (OSDMonitor::preprocess_boot and the checks of
// every later control message), so it must be the address the consumer's
// public endpoint serves. The authenticated entity is osd.<id> by
// construction: the identity and the presented name come from the same
// Identity option.
//
// MON control channel. The authentication, in-session ticket renewal,
// rotating-secret refresh (the OSD service's rotating secrets, which verify
// heartbeat authorizers) and MON reconnection are those of the MGR daemon
// role (DialMgrDaemon), including which causes end the daemon. The daemon
// itself subscribes only to the MonMap; the consumer subscribes to osdmap,
// osd_pg_creates and mgrmap (OSDMonitorSession.Subscribe). No message is
// sent on the consumer's behalf: no boot, beacon, alive or failure report,
// also not after reconnection (a stock OSD resends its state on a new MON
// session, OSD::ms_handle_connect; that is the consumer's schedule).
//
// Inbound messages. Every message of a MON session other than MonMap and
// MAuth replies is queued for that session's handle in arrival order, with
// its owned raw segments and, for MOSDMap 4/3, MMgrMap, MOSDPGCreate2,
// MMonGetPurgedSnapsReply, the MOSDMarkMeDown echo, MOSDScrub2 and
// MOSDForceRecovery 2/2, its decoded form (MMgrConfigure and MMgrClose only
// from a MGR, MOSDPing 5/4 only from an OSD); other types are delivered raw. A
// message of a decoded type that does not decode, or that is in a version
// the pinned MON does not write to this session (MOSDMap 1/1 or 2/2,
// MOSDForceRecovery 1/1), ends the session with that cause. Undelivered
// bytes are bounded per session by MaxInboundBytes; overflow ends the
// session with ErrOSDInboundOverflow, never by dropping a message. A
// session's queue is drained through its handle after the session ended.

// ErrOSDInboundOverflow ends an OSD-role session whose undelivered inbound
// messages exceeded the session's byte bound.
var ErrOSDInboundOverflow = errors.New("ceph: OSD role inbound queue exceeded its bound")

// ErrOSDMonitorExpired refuses a send through an OSDMonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrOSDMonitorExpired = errors.New("ceph: OSD daemon MON session handle expired")

// ErrOSDControlContent refuses consumer content the pinned encoder could not
// have written: a malformed raw structure, map keys out of order or
// duplicated, or a frame over MaxFrameSize. Nothing was sent.
var ErrOSDControlContent = osdproto.ErrOSDControlContent

// Wire types of the OSD role's control messages, shared with the encoders
// and decoders (internal/proto/osd osd_control.go). PaxosVersion is the
// PaxosServiceMessage version a stock OSD sets to its current OSDMap epoch;
// a MON holds a message whose version it has not committed until it has.
type (
	OSDAddress             = ceph.Address
	PGID                   = osdproto.PGID
	SPGID                  = osdproto.SPGID
	EVersion               = osdproto.EVersion
	UTime                  = codec.UTime
	SnapInterval           = osdproto.SnapInterval
	OSDBoot                = osdproto.OSDBoot
	OSDAlive               = osdproto.OSDAlive
	OSDFailure             = osdproto.OSDFailure
	OSDMarkMeDown          = osdproto.OSDMarkMeDown
	OSDMarkMeDead          = osdproto.OSDMarkMeDead
	OSDFull                = osdproto.OSDFull
	OSDBeacon              = osdproto.OSDBeacon
	OSDPGTemp              = osdproto.OSDPGTemp
	OSDPGTempEntry         = osdproto.PGTempEntry
	OSDPGCreated           = osdproto.OSDPGCreated
	OSDPGReadyToMerge      = osdproto.OSDPGReadyToMerge
	MonGetPurgedSnaps      = osdproto.MonGetPurgedSnaps
	MonGetPurgedSnapsReply = osdproto.MonGetPurgedSnapsReply
	PurgedSnapsEpoch       = osdproto.PurgedSnapsEpoch
	PurgedSnapsPool        = osdproto.PurgedSnapsPool
	OSDPGCreate2           = osdproto.OSDPGCreate2
	OSDPGCreate            = osdproto.PGCreate
	OSDPGCreateExtra       = osdproto.PGCreateExtra
	OSDScrub2              = osdproto.OSDScrub2
	OSDForceRecovery       = osdproto.OSDForceRecovery
)

// MonSubscribeItem is one MMonSubscribe entry of a daemon role's
// Subscribe: the map name, the first epoch wanted (0: the latest) and the
// flags (1: one time).
type MonSubscribeItem = mon.SubscribeItem

// MOSDFailure flags.
const (
	OSDFailureAlive     = osdproto.OSDFailureAlive
	OSDFailureFailed    = osdproto.OSDFailureFailed
	OSDFailureImmediate = osdproto.OSDFailureImmediate
)

// OSDDaemonOptions configures DialOSDDaemon. Fields mean what they mean on
// MgrDaemonOptions unless stated otherwise.
type OSDDaemonOptions struct {
	Monitors []string
	// Identity is the programmatic osd.<id> principal, <id> a decimal OSD
	// ID; Key is its secret.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	ExpectedFSID   string
	Hostname       string
	// PublicAddresses is the address vector of the consumer's public
	// endpoint, presented in CLIENT_IDENT on every MON and MGR session.
	// Each address needs a valid endpoint; the MON refuses a boot from a
	// blank IP.
	PublicAddresses  []OSDAddress
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each session's undelivered inbound messages
	// (default 64 MiB, at least MaxFrameSize, at most 1 GiB). Each counts
	// 256 bytes plus twice its segments, for its raw and decoded copies.
	// The bound refuses a message only behind others: one MaxFrameSize
	// admitted is always queued when nothing is undelivered. See
	// ErrOSDInboundOverflow.
	MaxInboundBytes   int
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
}

// OSDDaemonIdentity is the identity an OSDDaemon was admitted with.
type OSDDaemonIdentity struct {
	Entity   string // The principal, osd.<id>.
	ID       int32
	GlobalID uint64    // MON-assigned authentication global ID.
	FSID     ceph.FSID // From the authenticated MonMap.
}

// OSDDaemonState is a local point-in-time view without I/O or secrets.
type OSDDaemonState struct {
	Closed   bool
	Err      error
	Identity OSDDaemonIdentity
	Monitor  struct {
		Ready      bool
		Endpoint   string
		Generation uint64
		MapEpoch   uint32 // MonMap epoch.
		AuthEpoch  uint32
		Features   uint64 // Negotiated on the current MON session.
	}
	Tickets      []MgrDaemonTicket
	Renewals     uint64
	RotatingKeys MgrRotatingKeys // The held rotating OSD service secrets.
	// StaleRotatingReplies counts verified rotating replies not published.
	StaleRotatingReplies uint64
}

// osdRole is the OSD role's part of a MON control channel.
type osdRole struct {
	id              int32
	public          []ceph.Address
	maxInboundBytes uint64
}

func (r *osdRole) monitorIdentity() policy.DaemonIdentity {
	return policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(r.id), Addresses: r.public, Supported: policy.OSDMonFeatures, Required: policy.OSDPeerRequiredFeatures}
}

// uint8(ceph.EntityTypeOSD) and uint8(ceph.EntityTypeMon) are CEPH_ENTITY_TYPE_OSD and _MON.
const ()

// OSDDaemon is one OSD identity's MON control channel. Its methods are safe
// for concurrent use. Close releases its connection and worker.
type OSDDaemon struct {
	core *MgrDaemon
	role *osdRole
	id   int32
	// generations counts the MGR and heartbeat sessions this daemon dialed.
	generations atomic.Uint64
}

func checkOSDAddresses(addresses []OSDAddress) error {
	if len(addresses) == 0 || len(addresses) > 16 {
		return errors.New("ceph: an OSD address vector needs 1 to 16 addresses")
	}
	for _, a := range addresses {
		if (a.Type != 1 && a.Type != 2) || !a.Endpoint.IsValid() || a.Endpoint.Addr().IsUnspecified() {
			return errors.New("ceph: an OSD address needs type 1 or 2 and a specific endpoint")
		}
	}
	return nil
}

func osdID(identity string) (int32, error) {
	text, ok := strings.CutPrefix(identity, "osd.")
	id, err := strconv.ParseInt(text, 10, 32)
	if !ok || err != nil || id < 0 || strconv.FormatInt(id, 10) != text {
		return 0, errors.New("ceph: identity must be osd.<id>")
	}
	return int32(id), nil
}

// DialOSDDaemon authenticates options.Identity to a MON as the OSD entity
// type and returns once a MonMap with a Tentacle minimum release and the
// expected FSID has arrived on that session; ctx bounds setup only. See the
// package section above for what the daemon does afterwards.
func DialOSDDaemon(ctx context.Context, options OSDDaemonOptions) (*OSDDaemon, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, err := osdID(options.Identity)
	if err != nil {
		return nil, err
	}
	if err := checkOSDAddresses(options.PublicAddresses); err != nil {
		return nil, err
	}
	core := MgrDaemonOptions{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize,
	}
	core.DialContext = options.DialContext
	if err := checkDaemonOptions(&core); err != nil {
		return nil, err
	}
	limit, err := inboundLimit(options.MaxInboundBytes, core.MaxFrameSize)
	if err != nil {
		return nil, err
	}
	auth, err := cephx.NewOSDDaemon(options.Identity, cephx.FromKey(options.Key))
	if err != nil {
		return nil, err
	}
	role := &osdRole{id: id, public: slices.Clone(options.PublicAddresses), maxInboundBytes: limit}
	d, err := startDaemon(ctx, core, auth, role)
	if err != nil {
		return nil, err
	}
	return &OSDDaemon{core: d, role: role, id: id}, nil
}

func inboundLimit(configured int, frame uint32) (uint64, error) {
	if configured == 0 {
		configured = 64 << 20
	}
	if configured < int(frame) || configured > 1<<30 {
		return 0, errors.New("ceph: MaxInboundBytes must be between MaxFrameSize and 1 GiB")
	}
	return uint64(configured), nil
}

// Identity returns the admitted identity.
func (o *OSDDaemon) Identity() OSDDaemonIdentity {
	i := o.core.Identity()
	return OSDDaemonIdentity{Entity: i.Entity, ID: o.id, GlobalID: i.GlobalID, FSID: i.FSID}
}

// State returns a local snapshot without I/O.
func (o *OSDDaemon) State() OSDDaemonState {
	s := o.core.State()
	var state OSDDaemonState
	state.Closed, state.Err = s.Closed, s.Err
	state.Identity = OSDDaemonIdentity{Entity: s.Identity.Entity, ID: o.id, GlobalID: s.Identity.GlobalID, FSID: s.Identity.FSID}
	state.Monitor.Ready, state.Monitor.Endpoint, state.Monitor.Generation = s.Monitor.Ready, s.Monitor.Endpoint, s.Monitor.Generation
	state.Monitor.MapEpoch, state.Monitor.AuthEpoch = s.Monitor.MapEpoch, s.Monitor.AuthEpoch
	o.core.mu.Lock()
	state.Monitor.Features = o.core.monFeatures
	o.core.mu.Unlock()
	state.Tickets, state.Renewals, state.RotatingKeys, state.StaleRotatingReplies = s.Tickets, s.Renewals, s.RotatingKeys, s.StaleRotatingReplies
	return state
}

// WaitRotatingKeys waits for a published set of rotating OSD service secrets
// whose Generation exceeds after. ctx bounds only this wait.
func (o *OSDDaemon) WaitRotatingKeys(ctx context.Context, after uint64) (MgrRotatingKeys, error) {
	return o.core.WaitRotatingKeys(ctx, after)
}

// Close ends the MON session, the worker, every MGR and heartbeat session
// and heartbeat listener of this daemon and every send in progress, and
// joins their workers; a failure of the daemon ends them the same way. It
// sends no MOSDMarkMeDown; that is the consumer's decision.
func (o *OSDDaemon) Close() error { return o.core.Close() }

// rotatingKey is the exact-ID lookup of a held rotating OSD secret.
func (o *OSDDaemon) rotatingKey(id uint64) (cephx.Key, bool) { return o.core.rotatingKey(id) }

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (o *OSDDaemon) ticket() *cephx.Client {
	o.core.mu.Lock()
	defer o.core.mu.Unlock()
	return connect.CopyAuth(o.core.auth)
}

// OSDControlMessage is one inbound message of an OSD-role session, in arrival
// order. Peer is the sender's entity type (1 MON, 0x10 MGR, 4 OSD); Front,
// Middle and Data are owned copies of the three raw segments as received,
// for every message, decoded or not. At most one decoded field is set, by
// Type; none for a type delivered raw.
type OSDControlMessage struct {
	Peer                   uint8
	Generation             uint64
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	OSDMap        *osd.OSDMapBatch
	MgrMap        *ManagerMap
	PGCreate      *OSDPGCreate2
	PurgedSnaps   *MonGetPurgedSnapsReply
	MarkMeDown    *OSDMarkMeDown
	Scrub         *OSDScrub2
	ForceRecovery *OSDForceRecovery
	MgrConfigure  *mgrservice.Configure
	MgrClose      bool
	Ping          *OSDPing
	// Public sessions (osd_client_traffic.go).
	ClientOp *OSDClientOp
	Backoff  *OSDClientBackoff
	Command  *OSDClientCommand
}

// rawOSDControl is m as delivered without decoding: its header and owned
// copies of all three segments.
func rawOSDControl(m message.Message, peer uint8, generation uint64) OSDControlMessage {
	return OSDControlMessage{Peer: peer, Generation: generation, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: bytes.Clone(m.Front), Middle: bytes.Clone(m.Middle), Data: bytes.Clone(m.Data)}
}

// decodeOSDControl builds the delivered form of m from peer. limit is the
// session's frame limit.
func decodeOSDControl(m message.Message, peer uint8, generation uint64, limit uint32) (OSDControlMessage, error) {
	out := rawOSDControl(m, peer, generation)
	var err error
	switch m.Type {
	case ceph.OSDMapMessage:
		if m.Version != 4 || m.CompatVersion != 3 {
			return out, fmt.Errorf("%w: MOSDMap %d/%d is not written to this session", message.ErrFrame, m.Version, m.CompatVersion)
		}
		var decoded maps.OSDMessage
		if decoded, err = maps.DecodeOSDMessage(m, limit); err == nil {
			batch := osdConversions.MapBatch(m, decoded)
			out.OSDMap = &batch
		}
	case ceph.MgrMapMessage:
		if err = connect.ValidateMapMessageHeader(m); err == nil {
			var mgr maps.Mgr
			if mgr, err = maps.DecodeMgr(m.Front); err == nil {
				mapped := managerMap(mgr)
				out.MgrMap = &mapped
			}
		}
	case ceph.OSDPGCreate2Message:
		var c osdproto.OSDPGCreate2
		if c, err = osdproto.DecodeOSDPGCreate2(m, limit); err == nil {
			out.PGCreate = &c
		}
	case ceph.MonGetPurgedSnapsReplyMessage:
		var r osdproto.MonGetPurgedSnapsReply
		if r, err = osdproto.DecodeMonGetPurgedSnapsReply(m, limit); err == nil {
			out.PurgedSnaps = &r
		}
	case ceph.OSDMarkMeDownMessage:
		var r osdproto.OSDMarkMeDown
		if r, err = osdproto.DecodeOSDMarkMeDown(m, limit); err == nil {
			out.MarkMeDown = &r
		}
	case ceph.OSDScrub2Message:
		var r osdproto.OSDScrub2
		if r, err = osdproto.DecodeOSDScrub2(m, limit); err == nil {
			out.Scrub = &r
		}
	case ceph.OSDForceRecoveryMessage:
		var r osdproto.OSDForceRecovery
		if r, err = osdproto.DecodeOSDForceRecovery(m, limit); err == nil {
			out.ForceRecovery = &r
		}
	case ceph.MgrConfigureMessage:
		if peer == uint8(ceph.EntityTypeMgr) {
			var c mgr.MgrConfigure
			if c, err = mgr.DecodeMgrConfigure(m, limit); err == nil {
				out.MgrConfigure = &mgrservice.Configure{StatsPeriod: time.Duration(c.StatsPeriod) * time.Second, StatsThreshold: c.StatsThreshold, Extension: c.Extension}
			}
		}
	case ceph.OSDPingMessage:
		if peer == uint8(ceph.EntityTypeOSD) {
			var p osdproto.OSDPing
			if p, err = osdproto.DecodeOSDPing(m, limit); err == nil {
				out.Ping = &p
			}
		}
	case ceph.MgrCloseMessage:
		if peer == uint8(ceph.EntityTypeMgr) {
			if _, _, err = mgr.DecodeMgrClose(m, limit); err == nil {
				out.MgrClose = true
			}
		}
	}
	if err != nil {
		return OSDControlMessage{}, fmt.Errorf("ceph: OSD role message type %d refused: %w", m.Type, err)
	}
	return out, nil
}

// monitorInbound queues the OSD role's MON session messages; overflow ends
// the session with ErrOSDInboundOverflow.
func (r *osdRole) monitorInbound(h *mgrDaemonSession, _ *messenger.Transport) (any, func(message.Message) error) {
	queue := newInboundQueue[OSDControlMessage](r.maxInboundBytes)
	return queue, func(m message.Message) error {
		out, err := decodeOSDControl(m, uint8(ceph.EntityTypeMon), h.generation, h.daemon.options.MaxFrameSize)
		if err != nil {
			return err
		}
		return pushOSD(queue, out, m)
	}
}

// pushOSD queues out, the delivered form of m, refusing it with
// ErrOSDInboundOverflow when the queue would exceed its bound.
func pushOSD(queue *inboundQueue[OSDControlMessage], out OSDControlMessage, m message.Message) error {
	if !queue.push(out, messageCost(m)) {
		return ErrOSDInboundOverflow
	}
	return nil
}

// OSDMonitorSession is a handle bound to one admitted MON session of an
// OSDDaemon. Sends through it follow MgrMonitorSession.SendReport: refused
// with ErrOSDMonitorExpired once the session has ended, nil once the frame
// was written (never MON acceptance: most OSD control messages have no
// reply), an messenger.OutcomeUnknownError when the write started and then failed.
// Nothing is resent on a replacement session.
type OSDMonitorSession struct {
	daemon     *OSDDaemon
	session    *messenger.Session
	inbound    *inboundQueue[OSDControlMessage]
	generation uint64
	endpoint   string
	features   uint64
}

func osdMonitorExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrOSDMonitorExpired, notSent(cause))
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it.
func (o *OSDDaemon) Monitor(ctx context.Context) (*OSDMonitorSession, error) {
	d := o.core
	done := ctx.Done()
	for {
		d.mu.Lock()
		if err := d.terminalLocked(); err != nil {
			d.mu.Unlock()
			return nil, err
		}
		if signaled(done) {
			d.mu.Unlock()
			return nil, ctx.Err()
		}
		if s := d.mon; s != nil && d.monReady && s.Err() == nil {
			m := &OSDMonitorSession{daemon: o, session: s, inbound: d.monInbound.(*inboundQueue[OSDControlMessage]), generation: d.monGeneration, features: d.monFeatures}
			if remote := s.RemoteAddr(); remote != nil {
				m.endpoint = remote.String()
			}
			d.mu.Unlock()
			return m, nil
		}
		changed := d.changed
		d.mu.Unlock()
		select {
		case <-changed:
		case <-done:
			return nil, ctx.Err()
		}
	}
}

// Generation is the MON session's local admission count.
func (m *OSDMonitorSession) Generation() uint64 { return m.generation }

// Endpoint is the MON session's peer address.
func (m *OSDMonitorSession) Endpoint() string { return m.endpoint }

// Features are the session's negotiated features, for consumer encodings.
func (m *OSDMonitorSession) Features() uint64 { return m.features }

// Done is closed once the MON session has ended.
func (m *OSDMonitorSession) Done() <-chan struct{} { return m.session.Done() }

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrOSDMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (m *OSDMonitorSession) Next(ctx context.Context) (OSDControlMessage, error) {
	return m.inbound.next(ctx, m.session, osdMonitorExpired)
}

func (m *OSDMonitorSession) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	return m.daemon.core.monitorSend(ctx, m.session, message, osdMonitorExpired)
}

// Subscribe sends MMonSubscribe for exactly items (a stock OSD subscribes
// to osdmap from its next epoch, osd_pg_creates and mgrmap); the MON keeps
// the session's other subscriptions. Items the shared encoder refuses
// (empty or repeated names, more than 64, a frame over MaxFrameSize) are
// refused with ErrOSDControlContent before anything is sent.
func (m *OSDMonitorSession) Subscribe(ctx context.Context, items []MonSubscribeItem) error {
	message, err := mon.SubscribeItems(items, m.daemon.core.options.Hostname, m.limit())
	return m.send(ctx, message, osdContent(err))
}

// osdContent marks a refusal of a daemon encoder the OSD role shares with
// the MDS role (internal/proto/mgr mgr_daemon_client.go) as ErrOSDControlContent.
func osdContent(err error) error {
	if err != nil {
		return fmt.Errorf("%w: %w", ErrOSDControlContent, err)
	}
	return nil
}

// GetOSDMaps sends MMonGetOSDMap for inclusive full and incremental ranges.
func (m *OSDMonitorSession) GetOSDMaps(ctx context.Context, fullFirst, fullLast, incrementalFirst, incrementalLast uint32) error {
	return m.send(ctx, mon.GetOSDMaps(fullFirst, fullLast, incrementalFirst, incrementalLast), nil)
}

func (m *OSDMonitorSession) limit() uint32 { return m.daemon.core.options.MaxFrameSize }

// SendBoot sends MOSDBoot 7/7. OSDFeatures is the consumer's claim, carried
// unchanged; a stock MON ignores a boot whose claim lacks the full
// SERVER_REEF mask and logs why (OSDMonitor::preprocess_boot).
func (m *OSDMonitorSession) SendBoot(ctx context.Context, b OSDBoot) error {
	message, err := osdproto.EncodeOSDBoot(b, m.limit())
	return m.send(ctx, message, err)
}

// SendAlive sends MOSDAlive 1/0.
func (m *OSDMonitorSession) SendAlive(ctx context.Context, a OSDAlive) error {
	message, err := osdproto.EncodeOSDAlive(a, m.limit())
	return m.send(ctx, message, err)
}

// SendFailure sends MOSDFailure 4/4: a failure report, or with
// OSDFailureAlive the cancellation of one.
func (m *OSDMonitorSession) SendFailure(ctx context.Context, f OSDFailure) error {
	message, err := osdproto.EncodeOSDFailure(f, m.limit())
	return m.send(ctx, message, err)
}

// SendMarkMeDown sends MOSDMarkMeDown 4/3. With RequestAck the MON echoes
// it, delivered through Next.
func (m *OSDMonitorSession) SendMarkMeDown(ctx context.Context, r OSDMarkMeDown) error {
	message, err := osdproto.EncodeOSDMarkMeDown(r, m.limit())
	return m.send(ctx, message, err)
}

// SendMarkMeDead sends MOSDMarkMeDead 1/1.
func (m *OSDMonitorSession) SendMarkMeDead(ctx context.Context, r OSDMarkMeDead) error {
	message, err := osdproto.EncodeOSDMarkMeDead(r, m.limit())
	return m.send(ctx, message, err)
}

// SendFull sends MOSDFull 1/0.
func (m *OSDMonitorSession) SendFull(ctx context.Context, f OSDFull) error {
	message, err := osdproto.EncodeOSDFull(f, m.limit())
	return m.send(ctx, message, err)
}

// SendBeacon sends MOSDBeacon 3/1.
func (m *OSDMonitorSession) SendBeacon(ctx context.Context, b OSDBeacon) error {
	message, err := osdproto.EncodeOSDBeacon(b, m.limit())
	return m.send(ctx, message, err)
}

// SendPGTemp sends MOSDPGTemp 2/1; entries in ascending PG order.
func (m *OSDMonitorSession) SendPGTemp(ctx context.Context, t OSDPGTemp) error {
	message, err := osdproto.EncodeOSDPGTemp(t, m.limit())
	return m.send(ctx, message, err)
}

// SendPGCreated sends MOSDPGCreated 1/0.
func (m *OSDMonitorSession) SendPGCreated(ctx context.Context, c OSDPGCreated) error {
	message, err := osdproto.EncodeOSDPGCreated(c, m.limit())
	return m.send(ctx, message, err)
}

// SendPGReadyToMerge sends MOSDPGReadyToMerge 1/0.
func (m *OSDMonitorSession) SendPGReadyToMerge(ctx context.Context, r OSDPGReadyToMerge) error {
	message, err := osdproto.EncodeOSDPGReadyToMerge(r, m.limit())
	return m.send(ctx, message, err)
}

// GetPurgedSnaps sends MMonGetPurgedSnaps 1/0; the reply arrives through
// Next.
func (m *OSDMonitorSession) GetPurgedSnaps(ctx context.Context, g MonGetPurgedSnaps) error {
	message, err := osdproto.EncodeMonGetPurgedSnaps(g, m.limit())
	return m.send(ctx, message, err)
}
