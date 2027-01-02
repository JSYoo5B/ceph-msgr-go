package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrInboundOverflow ends an OSD-role session whose undelivered inbound
// messages exceeded the session's byte bound.
var ErrInboundOverflow = fmt.Errorf("ceph: OSD role inbound queue exceeded its bound: %w", messenger.ErrLimitExceeded)

// ErrMonitorExpired refuses a send through a MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: OSD daemon MON session handle expired")

// Options configures Dial. Fields mean what they mean on
// control.Options unless stated otherwise.
type Options struct {
	Monitors []string
	// EnableOSDDefaultCrush offers default CRUSH features on OSD
	// cluster, heartbeat and object sessions. Set it only when the consumer
	// evaluates straw2, the retry and chooseleaf tunables and primary
	// affinity. Otherwise a stock OSD requiring these features refuses
	// identification with ceph.ErrFeatures. Placement stays with the caller.
	// Negotiating chooseleaf_stable selects v8 replies to v6 requests.
	EnableOSDDefaultCrush bool
	// Identity is the programmatic osd.<id> principal, <id> a decimal OSD
	// ID; Key is its secret.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	// Compression lists the onwire methods this OSD offers an OSD peer it
	// dials, in order of preference, and accepts from an OSD peer that
	// dials it, on cluster, heartbeat and public sessions in CRC mode.
	// Empty, the default, negotiates none, as a stock OSD with
	// ms_osd_compress_mode=none. Dial copies the list and rejects any
	// method other than snappy or zstd.
	Compression  []messenger.Compression
	ExpectedFSID string
	Hostname     string
	// PublicAddresses is the address vector of the consumer's public
	// endpoint, presented in CLIENT_IDENT on every MON and MGR session.
	// Each address needs a valid endpoint; the MON refuses a boot from a
	// blank IP.
	PublicAddresses  []ceph.Address
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each session's undelivered inbound messages
	// from MaxFrameSize to 1 GiB. Zero selects the larger of 64 MiB and
	// MaxFrameSize. Each message counts
	// 256 bytes plus twice its segments, for its raw and decoded copies.
	// The bound refuses a message only behind others: one MaxFrameSize
	// admitted is always queued when nothing is undelivered. See
	// ErrInboundOverflow.
	MaxInboundBytes int
	// MaxInFlight limits outstanding object requests across all targets.
	// Zero selects 64. Valid explicit values are 1 through 1024.
	MaxInFlight int
	// ConnectTimeout bounds setup per target and defaults to ten seconds.
	// MON targets are tried sequentially, the lost endpoint last. Only
	// refusal by every target ends the role for authentication failure.
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	// DialContext opens TCP connections. Nil uses net.Dialer. For a
	// hostname seed the connection's RemoteAddr must be a *net.TCPAddr
	// or have a numeric IP:port string for the peer identity check.
	DialContext func(context.Context, string, string) (net.Conn, error)
}

// Identity is the identity a Daemon was admitted with.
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
	osdCrush        uint64
	id              int32
	public          []ceph.Address
	compression     []messenger.Compression
	maxInboundBytes uint64
}

func (r *presenceRole) MonitorIdentity() (daemoncore.MonitorIdentity, bool) {
	return daemoncore.MonitorIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(r.id), Addresses: r.public, Supported: policy.OSDMonFeatures, Required: policy.OSDPeerRequiredFeatures}, true
}

// MonitorSubscribe subscribes to the MonMap only: the consumer subscribes
// to everything else (MonitorSession.Subscribe).
func (r *presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	return daemoncore.SubscribeMonMap(hostname, limit)
}

// Daemon is one OSD identity's MON control channel. Its methods are safe
// for concurrent use. Close releases its connection and worker.
//
// Daemon also manages MGR sessions (ManagerSession) and heartbeat
// sessions (HeartbeatSession). The consumer decides how to handle
// failures, place objects and apply maps.
//
// A Daemon authenticates osd.<id> to a MON with the native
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
// The daemon renews tickets in session and refreshes the rotating secrets
// used to verify heartbeat authorizers. See package presence for MON recovery
// and final authentication refusal. The daemon subscribes to MonMap.
// The consumer uses MonitorSession.Subscribe for osdmap, osd_pg_creates
// and mgrmap. No message is
// sent on the consumer's behalf: no boot, beacon, alive or failure report,
// also not after reconnection (a stock OSD resends its state on a new MON
// session, OSD::ms_handle_connect; that is the consumer's schedule).
//
// Every message of a MON session other than MonMap and
// MAuth replies is queued for that session's handle in arrival order, with
// its owned raw segments and, for MOSDMap 4/3, MMgrMap, MOSDPGCreate2,
// MMonGetPurgedSnapsReply, the MOSDMarkMeDown echo, MMonCommandAck,
// MMonGetVersionReply, MLogAck, MConfig, MOSDScrub2 and
// MOSDForceRecovery 2/2, its decoded form (MMgrConfigure and MMgrClose only
// from a MGR, MOSDPing 5/4 only from an OSD); other types are delivered raw. A
// message of a decoded type that does not decode, or that is in a version
// the pinned MON does not write to this session (MOSDMap 1/1 or 2/2,
// MOSDForceRecovery 1/1), ends the session with that cause. Undelivered
// bytes are bounded per session by MaxInboundBytes; overflow ends the
// session with ErrInboundOverflow, never by dropping a message. A
// session's queue is drained through its handle after the session ended.
type Daemon struct {
	objects *objectsession.Sessions[ControlMessage]
	core    *daemoncore.Daemon
	role    *presenceRole
	id      int32
	// generations counts the MGR and heartbeat sessions this daemon dialed.
	generations atomic.Uint64
}

func checkOSDAddresses(addresses []ceph.Address) error {
	if len(addresses) == 0 || len(addresses) > 16 {
		return errors.New("ceph: an OSD address vector needs 1 to 16 addresses")
	}
	for _, a := range addresses {
		if (a.Type != ceph.AddressLegacy && a.Type != ceph.AddressMsgr2) || !a.Endpoint.IsValid() || a.Endpoint.Addr().IsUnspecified() {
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
// expected FSID has arrived on that session; ctx bounds setup only. See Daemon
// for the control channel lifecycle.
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
	core := daemoncore.Options{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize,
	}
	core.DialContext = options.DialContext
	if err := daemoncore.CheckOptions(&core); err != nil {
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
	for _, method := range options.Compression {
		if method != messenger.CompressionSnappy && method != messenger.CompressionZstd {
			return nil, fmt.Errorf("ceph: compression method %d is not implemented", method)
		}
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 64
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return nil, errors.New("ceph: MaxInFlight must be between 1 and 1024")
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		return nil, err
	}
	role := &presenceRole{osdCrush: policy.DaemonOSDCrush(options.EnableOSDDefaultCrush), id: id, compression: slices.Clone(options.Compression), public: slices.Clone(options.PublicAddresses), maxInboundBytes: limit}
	d, err := daemoncore.New(ctx, core, auth, role)
	if err != nil {
		return nil, err
	}
	if err := d.Start(ctx); err != nil {
		return nil, err
	}
	return &Daemon{core: d, role: role, id: id, objects: objectsession.New(d, role.objectRole(instance), options.MaxInFlight)}, nil
}

// Identity returns the admitted identity.
func (o *Daemon) Identity() Identity {
	i := o.core.Identity()
	return Identity{Entity: i.Entity, ID: o.id, GlobalID: i.GlobalID, FSID: i.FSID}
}

// State returns a local snapshot without I/O.
func (o *Daemon) State() State {
	s, features := o.core.State()
	var state State
	state.Closed, state.Err = s.Closed, s.Err
	state.Identity = Identity{Entity: s.Identity.Entity, ID: o.id, GlobalID: s.Identity.GlobalID, FSID: s.Identity.FSID}
	state.Monitor.Ready, state.Monitor.Endpoint, state.Monitor.Generation = s.Monitor.Ready, s.Monitor.Endpoint, s.Monitor.Generation
	state.Monitor.MapEpoch, state.Monitor.AuthEpoch = s.Monitor.MapEpoch, s.Monitor.AuthEpoch
	state.Monitor.Features = features
	state.Tickets, state.Renewals, state.RotatingKeys, state.StaleRotatingReplies = s.Tickets, s.Renewals, s.RotatingKeys, s.StaleRotatingReplies
	return state
}

// WaitRotatingKeys waits for a published set of rotating OSD service secrets
// whose Generation exceeds after. ctx bounds only this wait.
func (o *Daemon) WaitRotatingKeys(ctx context.Context, after uint64) (presence.RotatingKeys, error) {
	return o.core.WaitRotatingKeys(ctx, after)
}

// Close ends the MON, MGR, heartbeat and object sessions, the heartbeat
// and public listeners, the cluster messenger, their sessions and all
// pending sends. It joins the workers. Daemon failure also ends these
// sessions and sends. The consumer decides whether to send MOSDMarkMeDown
// before Close.
func (o *Daemon) Close() error { return o.core.Close() }

// rotatingKey is the exact-ID lookup of a held rotating OSD secret.
func (o *Daemon) rotatingKey(id uint64) (cephx.Key, bool) {
	return o.core.RotatingKey(id)
}

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (o *Daemon) ticket() *cephx.Client {
	return o.core.Ticket()
}

// ControlMessage is one inbound message of an OSD-role session, in arrival
// order. Type, Version, CompatVersion and Transaction (TID) come from the
// header. Priority and sequence are omitted. Peer is the sender's entity
// type (1 MON, 4 OSD, 8 CLIENT or 0x10 MGR). Front, Middle and Data are
// owned copies of the three raw segments as received,
// for every message, decoded or not. At most one decoded field is set, by
// Type; none for a type delivered raw.
type ControlMessage struct {
	Peer                   uint8
	Generation             uint64
	Transaction            uint64
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	CommandReply *cephmon.MonCommandReply
	MapVersion   *cephmon.MapVersion
	// LogAck acknowledges a batch through its last sequence.
	LogAck *cephmon.LogAck
	// Config is the full replacement map for this entity, non-nil even
	// when all central options were removed. The caller owns the map.
	Config        map[string]string
	OSDMap        *osdclient.MapBatch
	MgrMap        *presence.ManagerMap
	PGCreate      *cephosd.OSDPGCreate2
	PurgedSnaps   *cephosd.MonGetPurgedSnapsReply
	MarkMeDown    *cephosd.OSDMarkMeDown
	Scrub         *cephosd.OSDScrub2
	ForceRecovery *cephosd.OSDForceRecovery
	MgrConfigure  *cephmgr.Configure
	MgrClose      bool
	Ping          *cephosd.OSDPing
	// Public sessions.
	ClientOp *ClientOp
	Backoff  *ClientBackoff
	Command  *ClientCommand
}

// rawOSDControl is m as delivered without decoding: selected header fields
// and ownership of all three segments.
func rawOSDControl(m message.Message, peer uint8, generation uint64) ControlMessage {
	return ControlMessage{Peer: peer, Generation: generation, Transaction: m.Transaction, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: m.Front, Middle: m.Middle, Data: m.Data}
}

func decodeOSDMapBatch(m message.Message, limit uint32) (*osdclient.MapBatch, error) {
	decoded, err := maps.DecodeOSDMessage(m, limit)
	if err != nil {
		return nil, err
	}
	batch := osdConversions.MapBatch(m, decoded)
	return &batch, nil
}

// decodeOSDControl builds the delivered form of m from peer. limit is the
// session's frame limit.
func decodeOSDControl(m message.Message, peer uint8, generation uint64, limit uint32) (ControlMessage, error) {
	// Control decoders may retain views of the wire bytes. Keep their
	// storage independent of the raw result.
	out := rawOSDControl(m, peer, generation)
	out.Front, out.Middle, out.Data = bytes.Clone(m.Front), bytes.Clone(m.Middle), bytes.Clone(m.Data)
	var err error
	switch m.Type {
	case ceph.OSDMapMessage:
		if m.Version < 4 {
			return out, fmt.Errorf("%w: %w: MOSDMap %d/%d, need 4/3 or a compatible extension", message.ErrFrame, wire.ErrVersion, m.Version, m.CompatVersion)
		}
		out.OSDMap, err = decodeOSDMapBatch(m, limit)
	case ceph.MgrMapMessage:
		if err = connect.ValidateMapMessageHeader(m); err == nil {
			var mgr cephmaps.Mgr
			if mgr, err = maps.DecodeMgr(m.Front, limit); err == nil {
				mapped := presence.NewManagerMap(mgr)
				out.MgrMap = &mapped
			}
		}
	case ceph.OSDPGCreate2Message:
		var c cephosd.OSDPGCreate2
		if c, err = osdproto.DecodeOSDPGCreate2(m, limit); err == nil {
			out.PGCreate = &c
		}
	case ceph.MonGetPurgedSnapsReplyMessage:
		var r cephosd.MonGetPurgedSnapsReply
		if r, err = osdproto.DecodeMonGetPurgedSnapsReply(m, limit); err == nil {
			out.PurgedSnaps = &r
		}
	case ceph.OSDMarkMeDownMessage:
		var r cephosd.OSDMarkMeDown
		if r, err = osdproto.DecodeOSDMarkMeDown(m, limit); err == nil {
			out.MarkMeDown = &r
		}
	case ceph.OSDScrub2Message:
		var r cephosd.OSDScrub2
		if r, err = osdproto.DecodeOSDScrub2(m, limit); err == nil {
			out.Scrub = &r
		}
	case ceph.OSDForceRecoveryMessage:
		var r cephosd.OSDForceRecovery
		if r, err = osdproto.DecodeOSDForceRecovery(m, limit); err == nil {
			out.ForceRecovery = &r
		}
	case ceph.MonCommandReplyMessage, ceph.MonGetVersionReplyMessage, ceph.LogAckMessage, ceph.ConfigMessage:
		if peer == uint8(ceph.EntityTypeMon) {
			var r daemoncore.MonitorReply
			if r, err = daemoncore.DecodeMonitorReply(m, limit); err == nil {
				out.CommandReply, out.MapVersion = r.Command, r.MapVersion
				out.LogAck, out.Config = r.LogAck, r.Config
			}
		}
	case ceph.MgrConfigureMessage:
		if peer == uint8(ceph.EntityTypeMgr) {
			var c mgr.MgrConfigure
			if c, err = mgr.DecodeMgrConfigure(m, limit); err == nil {
				cfg := c.Configure()
				out.MgrConfigure = &cfg
			}
		}
	case ceph.OSDPingMessage:
		if peer == uint8(ceph.EntityTypeOSD) {
			var p cephosd.OSDPing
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
func (r *presenceRole) MonitorInbound(admission *daemoncore.Admission, _ *messenger.Transport) daemoncore.Delivery {
	return daemoncore.QueueDelivery(r.maxInboundBytes, func(m message.Message) (ControlMessage, error) {
		return decodeOSDControl(m, uint8(ceph.EntityTypeMon), admission.Generation, admission.MaxFrameSize)
	}, func() error { return ErrInboundOverflow }).Monitor()
}

// pushOSD queues out, the delivered form of m, refusing it with
// ErrInboundOverflow when the queue would exceed its bound.
func pushOSD(queue *daemon.Queue[ControlMessage], out ControlMessage, m message.Message) error {
	if !queue.Push(out, daemon.Cost(m)) {
		return ErrInboundOverflow
	}
	return nil
}

// MonitorSession is a handle bound to one admitted MON session of a
// Daemon. Refusals before writing wrap messenger.ErrNotSent and the cause.
// Sends through it follow mgr.MonitorSession.SendReport: refused
// with ErrMonitorExpired once the session has ended, nil once the frame
// was written (never MON acceptance: most OSD control messages have no
// reply), a messenger.OutcomeUnknownError when the write started and then failed.
// Nothing is resent on a replacement session.
type MonitorSession struct {
	// monitor is the role-neutral part every daemon role's handle shares.
	monitor *daemoncore.MonitorSession[ControlMessage]
}

func osdMonitorExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMonitorExpired, daemon.NotSent(cause))
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it.
func (o *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	monitor, err := daemoncore.OpenMonitor[ControlMessage](ctx, o.core, osdMonitorExpired)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{monitor: monitor}, nil
}

// Generation is the local MON session number, counting failed admissions.
func (m *MonitorSession) Generation() uint64 { return m.monitor.Generation() }

// Endpoint is the MON session's peer address.
func (m *MonitorSession) Endpoint() string { return m.monitor.Endpoint() }

// Features are the session's negotiated features, for consumer encodings.
func (m *MonitorSession) Features() uint64 { return m.monitor.Features() }

// Done is closed once the MON session has ended.
func (m *MonitorSession) Done() <-chan struct{} { return m.monitor.Done() }

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (m *MonitorSession) Next(ctx context.Context) (ControlMessage, error) {
	return m.monitor.Next(ctx)
}

// Subscribe sends MMonSubscribe for exactly items (a stock OSD subscribes
// to osdmap from its next epoch, osd_pg_creates and mgrmap); the MON keeps
// the session's other subscriptions. Items the shared encoder refuses
// (empty or repeated names, more than 64, a frame over MaxFrameSize) are
// refused with cephosd.ErrOSDControlContent before anything is sent.
func (m *MonitorSession) Subscribe(ctx context.Context, items []cephmon.SubscribeItem) error {
	return m.monitor.Subscribe(ctx, items, osdContent)
}

// SendLog writes 1 to 65536 entries within the frame limit, supplying
// only the cluster FSID. Keep entries unchanged until return. The caller
// owns the queue, identity, timestamps, priorities, channels and retries.
// Order by increasing sequence. Next delivers LogAck through the last
// sequence in the batch. Subscribe to config for ordered option snapshots.
// A local refusal wraps messenger.ErrNotSent. Frame overflow also wraps
// messenger.ErrLimitExceeded. A successful write does not confirm
// commit. On session loss unacknowledged entries may already be committed.
// Nothing is replayed. The MON may silently ignore an all-duplicate batch.
func (s *MonitorSession) SendLog(ctx context.Context, entries []cephmon.LogEntry) error {
	return s.monitor.SendLog(ctx, entries, osdContent)
}

// SendCommand writes a raw MON command of 1 to 1024 strings and optional
// input under the daemon's FSID. Choose a distinct nonzero transaction for
// each outstanding request. Next delivers the signed result in CommandReply,
// output in Data and the header TID in Transaction, even for unknown TIDs.
// Keep cmd and input unchanged until return. Content refusals match
// cephosd.ErrOSDControlContent and ceph.ErrDaemonClientContent.
// A nil return confirms only the write. A send error matching messenger.ErrNotSent
// means nothing was written. A messenger.OutcomeUnknownError or session loss
// before the reply leaves execution uncertain. No request is replayed.
// An expiry error from Next says nothing about a previous send.
func (s *MonitorSession) SendCommand(ctx context.Context, transaction uint64, cmd []string, input []byte) error {
	return s.monitor.SendCommand(ctx, transaction, cmd, input, osdContent)
}

// QueryMapVersion writes a query for osdmap, monmap, mdsmap or fsmap.
// The caller's transaction is both header TID and payload handle. Next
// delivers the range in MapVersion with that Transaction. A mismatched
// handle or inverted range ends the session. SendCommand's write outcomes
// and caller responsibility for correlation apply here too. Invalid names
// match cephosd.ErrOSDControlContent and ceph.ErrDaemonClientContent.
func (s *MonitorSession) QueryMapVersion(ctx context.Context, transaction uint64, what string) error {
	return s.monitor.QueryMapVersion(ctx, transaction, what, osdContent)
}

// osdContent marks MON request encoding refusals as cephosd.ErrOSDControlContent.
func osdContent(err error) error {
	if err != nil {
		return fmt.Errorf("%w: %w", cephosd.ErrOSDControlContent, err)
	}
	return nil
}

// GetOSDMaps sends MMonGetOSDMap for inclusive full and incremental ranges.
// Only MapRequest's fields apply here. Both ranges are sent verbatim,
// without ordering checks. All zeros sends two 0..0 ranges and does
// not select the client's latest-full-map operation.
func (m *MonitorSession) GetOSDMaps(ctx context.Context, request osdclient.MapRequest) error {
	return m.monitor.Send(ctx, mon.GetOSDMaps(request.FullFirst, request.FullLast, request.IncrementalFirst, request.IncrementalLast))
}

// SendBoot sends MOSDBoot 7/7. OSDFeatures is the consumer's claim, carried
// unchanged; a stock MON ignores a boot whose claim lacks the full
// SERVER_REEF (Tentacle) or SERVER_SQUID (Umbrella) mask and logs
// why (OSDMonitor::preprocess_boot).
func (m *MonitorSession) SendBoot(ctx context.Context, b cephosd.OSDBoot) error {
	return daemoncore.SendMonitor(ctx, m.monitor, b, osdproto.EncodeOSDBoot)
}

// SendAlive sends MOSDAlive 1/1.
func (m *MonitorSession) SendAlive(ctx context.Context, a cephosd.OSDAlive) error {
	return daemoncore.SendMonitor(ctx, m.monitor, a, osdproto.EncodeOSDAlive)
}

// SendFailure sends MOSDFailure 4/4: a failure report, or with
// cephosd.OSDFailureAlive the cancellation of one.
func (m *MonitorSession) SendFailure(ctx context.Context, f cephosd.OSDFailure) error {
	return daemoncore.SendMonitor(ctx, m.monitor, f, osdproto.EncodeOSDFailure)
}

// SendMarkMeDown sends MOSDMarkMeDown 4/3. With RequestAck the MON echoes
// it, delivered through Next.
func (m *MonitorSession) SendMarkMeDown(ctx context.Context, r cephosd.OSDMarkMeDown) error {
	return daemoncore.SendMonitor(ctx, m.monitor, r, osdproto.EncodeOSDMarkMeDown)
}

// SendMarkMeDead sends MOSDMarkMeDead 1/1.
func (m *MonitorSession) SendMarkMeDead(ctx context.Context, r cephosd.OSDMarkMeDead) error {
	return daemoncore.SendMonitor(ctx, m.monitor, r, osdproto.EncodeOSDMarkMeDead)
}

// SendFull sends MOSDFull 1/1.
func (m *MonitorSession) SendFull(ctx context.Context, f cephosd.OSDFull) error {
	return daemoncore.SendMonitor(ctx, m.monitor, f, osdproto.EncodeOSDFull)
}

// SendBeacon sends MOSDBeacon 3/1.
func (m *MonitorSession) SendBeacon(ctx context.Context, b cephosd.OSDBeacon) error {
	return daemoncore.SendMonitor(ctx, m.monitor, b, osdproto.EncodeOSDBeacon)
}

// SendPGTemp sends MOSDPGTemp 2/1; entries in ascending PG order.
func (m *MonitorSession) SendPGTemp(ctx context.Context, t cephosd.OSDPGTemp) error {
	return daemoncore.SendMonitor(ctx, m.monitor, t, osdproto.EncodeOSDPGTemp)
}

// SendPGCreated sends MOSDPGCreated 1/1.
func (m *MonitorSession) SendPGCreated(ctx context.Context, c cephosd.OSDPGCreated) error {
	return daemoncore.SendMonitor(ctx, m.monitor, c, osdproto.EncodeOSDPGCreated)
}

// SendPGReadyToMerge sends MOSDPGReadyToMerge 1/1.
func (m *MonitorSession) SendPGReadyToMerge(ctx context.Context, r cephosd.OSDPGReadyToMerge) error {
	return daemoncore.SendMonitor(ctx, m.monitor, r, osdproto.EncodeOSDPGReadyToMerge)
}

// GetPurgedSnaps sends MMonGetPurgedSnaps 1/1; the reply arrives through
// Next.
func (m *MonitorSession) GetPurgedSnaps(ctx context.Context, g cephosd.MonGetPurgedSnaps) error {
	return daemoncore.SendMonitor(ctx, m.monitor, g, osdproto.EncodeMonGetPurgedSnaps)
}
