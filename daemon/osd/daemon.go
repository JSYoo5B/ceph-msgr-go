package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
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

// presenceCore reaches the daemon core's constructor and CephX state, which
// package presence keeps out of its API.
var presenceCore = daemon.PresenceOf[presence.Daemon, presence.Options, presence.Role]()

// OSD daemon role, part 1 (internal/osdrole states the source facts it rests
// on; these doc comments are its contract): an OSD identity's MON control
// channel, its MGR session (manager.go) and its heartbeat sessions
// (heartbeat.go). The library is the protocol layer
// only: it decides nothing about failure, placement or map application.
//
// Identity. An Daemon authenticates osd.<id> to a MON with the native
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
// heartbeat authorizers) and MON reconnection are those of the daemon core
// (Daemon), including which causes end the daemon. The daemon
// itself subscribes only to the MonMap; the consumer subscribes to osdmap,
// osd_pg_creates and mgrmap (MonitorSession.Subscribe). No message is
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
// session with ErrInboundOverflow, never by dropping a message. A
// session's queue is drained through its handle after the session ended.

// ErrInboundOverflow ends an OSD-role session whose undelivered inbound
// messages exceeded the session's byte bound.
var ErrInboundOverflow = errors.New("ceph: OSD role inbound queue exceeded its bound")

// ErrMonitorExpired refuses a send through an MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: OSD daemon MON session handle expired")

// ErrControlContent refuses consumer content the pinned encoder could not
// have written: a malformed raw structure, map keys out of order or
// duplicated, or a frame over MaxFrameSize. Nothing was sent.
var ErrControlContent = osdproto.ErrOSDControlContent

// Wire types of the OSD role's control messages, shared with the encoders
// and decoders (internal/proto/osd osd_control.go). PaxosVersion is the
// PaxosServiceMessage version a stock OSD sets to its current OSDMap epoch;
// a MON holds a message whose version it has not committed until it has.
type (
	Address           = ceph.Address
	PGID              = osdproto.PGID
	SPGID             = osdproto.SPGID
	EVersion          = osdproto.EVersion
	UTime             = codec.UTime
	SnapInterval      = osdproto.SnapInterval
	Boot              = osdproto.OSDBoot
	Alive             = osdproto.OSDAlive
	Failure           = osdproto.OSDFailure
	MarkMeDead        = osdproto.OSDMarkMeDead
	Full              = osdproto.OSDFull
	Beacon            = osdproto.OSDBeacon
	PGTemp            = osdproto.OSDPGTemp
	PGTempEntry       = osdproto.PGTempEntry
	PGCreated         = osdproto.OSDPGCreated
	PGReadyToMerge    = osdproto.OSDPGReadyToMerge
	MonGetPurgedSnaps = osdproto.MonGetPurgedSnaps
	PurgedSnapsEpoch  = osdproto.PurgedSnapsEpoch
	PurgedSnapsPool   = osdproto.PurgedSnapsPool
	PGCreate          = osdproto.PGCreate
	PGCreateExtra     = osdproto.PGCreateExtra
	Scrub2            = osdproto.OSDScrub2
	ForceRecovery     = osdproto.OSDForceRecovery
)

// MOSDFailure flags.
const (
	FailureAlive     = osdproto.OSDFailureAlive
	FailureFailed    = osdproto.OSDFailureFailed
	FailureImmediate = osdproto.OSDFailureImmediate
)

// Options configures Dial. Fields mean what they mean on
// Options unless stated otherwise.
type Options struct {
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
	PublicAddresses  []Address
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each session's undelivered inbound messages
	// (default 64 MiB, at least MaxFrameSize, at most 1 GiB). Each counts
	// 256 bytes plus twice its segments, for its raw and decoded copies.
	// The bound refuses a message only behind others: one MaxFrameSize
	// admitted is always queued when nothing is undelivered. See
	// ErrInboundOverflow.
	MaxInboundBytes   int
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
}

// Identity is the identity an Daemon was admitted with.
type Identity struct {
	Entity   string // The principal, osd.<id>.
	ID       int32
	GlobalID uint64    // MON-assigned authentication global ID.
	FSID     ceph.FSID // From the authenticated MonMap.
}

// State is a local point-in-time view without I/O or secrets.
type State struct {
	Closed   bool
	Err      error
	Identity Identity
	Monitor  struct {
		Ready      bool
		Endpoint   string
		Generation uint64
		MapEpoch   uint32 // MonMap epoch.
		AuthEpoch  uint32
		Features   uint64 // Negotiated on the current MON session.
	}
	Tickets      []presence.Ticket
	Renewals     uint64
	RotatingKeys presence.RotatingKeys // The held rotating OSD service secrets.
	// StaleRotatingReplies counts verified rotating replies not published.
	StaleRotatingReplies uint64
}

// presenceRole is the OSD role's part of a MON control channel.
type presenceRole struct {
	id              int32
	public          []ceph.Address
	maxInboundBytes uint64
}

func (r *presenceRole) MonitorIdentity() (presence.MonitorIdentity, bool) {
	return presence.MonitorIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(r.id), Addresses: r.public, Supported: policy.OSDMonFeatures, Required: policy.OSDPeerRequiredFeatures}, true
}

// MonitorSubscribe subscribes to the MonMap only: the consumer subscribes
// to everything else (MonitorSession.Subscribe).
func (r *presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	return mon.SubscribeItems([]mon.SubscribeItem{{What: "monmap"}}, hostname, limit)
}

// uint8(ceph.EntityTypeOSD) and uint8(ceph.EntityTypeMon) are CEPH_ENTITY_TYPE_OSD and _MON.
const ()

// Daemon is one OSD identity's MON control channel. Its methods are safe
// for concurrent use. Close releases its connection and worker.
type Daemon struct {
	core *presence.Daemon
	role *presenceRole
	id   int32
	// generations counts the MGR and heartbeat sessions this daemon dialed.
	generations atomic.Uint64
}

func checkOSDAddresses(addresses []Address) error {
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

// Dial authenticates options.Identity to a MON as the OSD entity
// type and returns once a MonMap with a Tentacle minimum release and the
// expected FSID has arrived on that session; ctx bounds setup only. See the
// package section above for what the daemon does afterwards.
func Dial(ctx context.Context, options Options) (*Daemon, error) {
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
	core := presence.Options{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize,
	}
	core.DialContext = options.DialContext
	if err := presence.CheckOptions(&core); err != nil {
		return nil, err
	}
	limit, err := daemon.Limit(options.MaxInboundBytes, core.MaxFrameSize)
	if err != nil {
		return nil, err
	}
	auth, err := cephx.NewOSDDaemon(options.Identity, cephx.FromKey(options.Key))
	if err != nil {
		return nil, err
	}
	role := &presenceRole{id: id, public: slices.Clone(options.PublicAddresses), maxInboundBytes: limit}
	d, err := presenceCore.New(ctx, core, auth, role)
	if err != nil {
		return nil, err
	}
	if err := d.Start(ctx); err != nil {
		return nil, err
	}
	return &Daemon{core: d, role: role, id: id}, nil
}

// Identity returns the admitted identity.
func (o *Daemon) Identity() Identity {
	i := o.core.Identity()
	return Identity{Entity: i.Entity, ID: o.id, GlobalID: i.GlobalID, FSID: i.FSID}
}

// State returns a local snapshot without I/O.
func (o *Daemon) State() State {
	s := o.core.State()
	var state State
	state.Closed, state.Err = s.Closed, s.Err
	state.Identity = Identity{Entity: s.Identity.Entity, ID: o.id, GlobalID: s.Identity.GlobalID, FSID: s.Identity.FSID}
	state.Monitor.Ready, state.Monitor.Endpoint, state.Monitor.Generation = s.Monitor.Ready, s.Monitor.Endpoint, s.Monitor.Generation
	state.Monitor.MapEpoch, state.Monitor.AuthEpoch = s.Monitor.MapEpoch, s.Monitor.AuthEpoch
	state.Monitor.Features = o.core.MonitorFeatures()
	state.Tickets, state.Renewals, state.RotatingKeys, state.StaleRotatingReplies = s.Tickets, s.Renewals, s.RotatingKeys, s.StaleRotatingReplies
	return state
}

// WaitRotatingKeys waits for a published set of rotating OSD service secrets
// whose Generation exceeds after. ctx bounds only this wait.
func (o *Daemon) WaitRotatingKeys(ctx context.Context, after uint64) (presence.RotatingKeys, error) {
	return o.core.WaitRotatingKeys(ctx, after)
}

// Close ends the MON session, the worker, every MGR and heartbeat session
// and heartbeat listener of this daemon and every send in progress, and
// joins their workers; a failure of the daemon ends them the same way. It
// sends no MOSDMarkMeDown; that is the consumer's decision.
func (o *Daemon) Close() error { return o.core.Close() }

// rotatingKey is the exact-ID lookup of a held rotating OSD secret.
func (o *Daemon) rotatingKey(id uint64) (cephx.Key, bool) {
	return presenceCore.RotatingKey(o.core, id)
}

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (o *Daemon) ticket() *cephx.Client {
	return presenceCore.Ticket(o.core)
}

// ControlMessage is one inbound message of an OSD-role session, in arrival
// order. Peer is the sender's entity type (1 MON, 0x10 MGR, 4 OSD); Front,
// Middle and Data are owned copies of the three raw segments as received,
// for every message, decoded or not. At most one decoded field is set, by
// Type; none for a type delivered raw.
type ControlMessage struct {
	Peer                   uint8
	Generation             uint64
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	OSDMap        *osdclient.MapBatch
	MgrMap        *presence.ManagerMap
	PGCreate      *presence.OSDPGCreate2
	PurgedSnaps   *presence.MonGetPurgedSnapsReply
	MarkMeDown    *presence.OSDMarkMeDown
	Scrub         *Scrub2
	ForceRecovery *ForceRecovery
	MgrConfigure  *mgrservice.Configure
	MgrClose      bool
	Ping          *Ping
	// Public sessions (client_traffic.go).
	ClientOp *ClientOp
	Backoff  *ClientBackoff
	Command  *ClientCommand
}

// rawOSDControl is m as delivered without decoding: its header and owned
// copies of all three segments.
func rawOSDControl(m message.Message, peer uint8, generation uint64) ControlMessage {
	return ControlMessage{Peer: peer, Generation: generation, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: bytes.Clone(m.Front), Middle: bytes.Clone(m.Middle), Data: bytes.Clone(m.Data)}
}

// decodeOSDControl builds the delivered form of m from peer. limit is the
// session's frame limit.
func decodeOSDControl(m message.Message, peer uint8, generation uint64, limit uint32) (ControlMessage, error) {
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
				mapped := presence.NewManagerMap(mgr)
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
		return ControlMessage{}, fmt.Errorf("ceph: OSD role message type %d refused: %w", m.Type, err)
	}
	return out, nil
}

// monitorInbound queues the OSD role's MON session messages; overflow ends
// the session with ErrInboundOverflow.
func (r *presenceRole) MonitorInbound(admission *presence.Admission, _ *messenger.Transport) presence.Delivery {
	queue := daemon.NewQueue[ControlMessage](r.maxInboundBytes)
	return presence.Delivery{Queue: queue, Inbound: true, Deliver: func(m message.Message) error {
		out, err := decodeOSDControl(m, uint8(ceph.EntityTypeMon), admission.Generation, admission.MaxFrameSize)
		if err != nil {
			return err
		}
		return pushOSD(queue, out, m)
	}}
}

// pushOSD queues out, the delivered form of m, refusing it with
// ErrInboundOverflow when the queue would exceed its bound.
func pushOSD(queue *daemon.Queue[ControlMessage], out ControlMessage, m message.Message) error {
	if !queue.Push(out, daemon.Cost(m)) {
		return ErrInboundOverflow
	}
	return nil
}

// MonitorSession is a handle bound to one admitted MON session of an
// Daemon. Sends through it follow mgr.MonitorSession.SendReport: refused
// with ErrMonitorExpired once the session has ended, nil once the frame
// was written (never MON acceptance: most OSD control messages have no
// reply), an messenger.OutcomeUnknownError when the write started and then failed.
// Nothing is resent on a replacement session.
type MonitorSession struct {
	daemon     *Daemon
	session    *messenger.Session
	inbound    *daemon.Queue[ControlMessage]
	generation uint64
	endpoint   string
	features   uint64
}

func osdMonitorExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMonitorExpired, daemon.NotSent(cause))
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it.
func (o *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	h, err := o.core.Monitor(ctx)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{daemon: o, session: h.Session, inbound: h.Inbound.(*daemon.Queue[ControlMessage]), generation: h.Generation, features: h.Features, endpoint: h.Endpoint}, nil
}

// Generation is the MON session's local admission count.
func (m *MonitorSession) Generation() uint64 { return m.generation }

// Endpoint is the MON session's peer address.
func (m *MonitorSession) Endpoint() string { return m.endpoint }

// Features are the session's negotiated features, for consumer encodings.
func (m *MonitorSession) Features() uint64 { return m.features }

// Done is closed once the MON session has ended.
func (m *MonitorSession) Done() <-chan struct{} { return m.session.Done() }

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (m *MonitorSession) Next(ctx context.Context) (ControlMessage, error) {
	return m.inbound.Next(ctx, m.session, osdMonitorExpired)
}

func (m *MonitorSession) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	return m.daemon.core.MonitorSend(ctx, m.session, message, osdMonitorExpired)
}

// Subscribe sends MMonSubscribe for exactly items (a stock OSD subscribes
// to osdmap from its next epoch, osd_pg_creates and mgrmap); the MON keeps
// the session's other subscriptions. Items the shared encoder refuses
// (empty or repeated names, more than 64, a frame over MaxFrameSize) are
// refused with ErrControlContent before anything is sent.
func (m *MonitorSession) Subscribe(ctx context.Context, items []presence.SubscribeItem) error {
	message, err := mon.SubscribeItems(items, m.daemon.core.Options().Hostname, m.limit())
	return m.send(ctx, message, osdContent(err))
}

// osdContent marks a refusal of a daemon encoder the OSD role shares with
// the MDS role (internal/proto/mgr mgr_daemon_client.go) as ErrControlContent.
func osdContent(err error) error {
	if err != nil {
		return fmt.Errorf("%w: %w", ErrControlContent, err)
	}
	return nil
}

// GetOSDMaps sends MMonGetOSDMap for inclusive full and incremental ranges.
func (m *MonitorSession) GetOSDMaps(ctx context.Context, fullFirst, fullLast, incrementalFirst, incrementalLast uint32) error {
	return m.send(ctx, mon.GetOSDMaps(fullFirst, fullLast, incrementalFirst, incrementalLast), nil)
}

func (m *MonitorSession) limit() uint32 { return m.daemon.core.Options().MaxFrameSize }

// SendBoot sends MOSDBoot 7/7. OSDFeatures is the consumer's claim, carried
// unchanged; a stock MON ignores a boot whose claim lacks the full
// SERVER_REEF mask and logs why (OSDMonitor::preprocess_boot).
func (m *MonitorSession) SendBoot(ctx context.Context, b Boot) error {
	message, err := osdproto.EncodeOSDBoot(b, m.limit())
	return m.send(ctx, message, err)
}

// SendAlive sends MOSDAlive 1/0.
func (m *MonitorSession) SendAlive(ctx context.Context, a Alive) error {
	message, err := osdproto.EncodeOSDAlive(a, m.limit())
	return m.send(ctx, message, err)
}

// SendFailure sends MOSDFailure 4/4: a failure report, or with
// FailureAlive the cancellation of one.
func (m *MonitorSession) SendFailure(ctx context.Context, f Failure) error {
	message, err := osdproto.EncodeOSDFailure(f, m.limit())
	return m.send(ctx, message, err)
}

// SendMarkMeDown sends MOSDMarkMeDown 4/3. With RequestAck the MON echoes
// it, delivered through Next.
func (m *MonitorSession) SendMarkMeDown(ctx context.Context, r presence.OSDMarkMeDown) error {
	message, err := osdproto.EncodeOSDMarkMeDown(r, m.limit())
	return m.send(ctx, message, err)
}

// SendMarkMeDead sends MOSDMarkMeDead 1/1.
func (m *MonitorSession) SendMarkMeDead(ctx context.Context, r MarkMeDead) error {
	message, err := osdproto.EncodeOSDMarkMeDead(r, m.limit())
	return m.send(ctx, message, err)
}

// SendFull sends MOSDFull 1/0.
func (m *MonitorSession) SendFull(ctx context.Context, f Full) error {
	message, err := osdproto.EncodeOSDFull(f, m.limit())
	return m.send(ctx, message, err)
}

// SendBeacon sends MOSDBeacon 3/1.
func (m *MonitorSession) SendBeacon(ctx context.Context, b Beacon) error {
	message, err := osdproto.EncodeOSDBeacon(b, m.limit())
	return m.send(ctx, message, err)
}

// SendPGTemp sends MOSDPGTemp 2/1; entries in ascending PG order.
func (m *MonitorSession) SendPGTemp(ctx context.Context, t PGTemp) error {
	message, err := osdproto.EncodeOSDPGTemp(t, m.limit())
	return m.send(ctx, message, err)
}

// SendPGCreated sends MOSDPGCreated 1/0.
func (m *MonitorSession) SendPGCreated(ctx context.Context, c PGCreated) error {
	message, err := osdproto.EncodeOSDPGCreated(c, m.limit())
	return m.send(ctx, message, err)
}

// SendPGReadyToMerge sends MOSDPGReadyToMerge 1/0.
func (m *MonitorSession) SendPGReadyToMerge(ctx context.Context, r PGReadyToMerge) error {
	message, err := osdproto.EncodeOSDPGReadyToMerge(r, m.limit())
	return m.send(ctx, message, err)
}

// GetPurgedSnaps sends MMonGetPurgedSnaps 1/0; the reply arrives through
// Next.
func (m *MonitorSession) GetPurgedSnaps(ctx context.Context, g MonGetPurgedSnaps) error {
	message, err := osdproto.EncodeMonGetPurgedSnaps(g, m.limit())
	return m.send(ctx, message, err)
}
