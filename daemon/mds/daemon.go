package mds

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// presenceCore reaches the daemon core's constructor and CephX state, which
// package presence keeps out of its API.
var presenceCore = daemon.PresenceOf[presence.Daemon, presence.Options, presence.Role]()

// MDS daemon role, part 1: MON/MGR control and rank identity (protocol stage
// 3, SPEC.md "Protocol stages"). internal/mdsrole states the source facts
// the role rests on; these doc comments are the part's contract. The
// library is the protocol layer only: the consumer that implements a
// metadata server above it decides rank ownership, state, every transition
// and what each beacon says. Native reference
// (ceph/ceph/blob/v20.2.4/src/): ceph_mds.cc main, mds/MDSDaemon.cc,
// mds/Beacon.cc, mon/MDSMonitor.cc, mon/OSDMonitor.cc, mgr/MgrClient.cc and
// mgr/DaemonServer.cc.
//
// Identity. An Daemon authenticates mds.<name> to a MON with the native
// MDS want_keys (MON, OSD, MDS, MGR and AUTH) and presents, on every MON
// and MGR session it dials, HELLO entity type MDS, the consumer's address
// vector and CLIENT_IDENT numeric name the daemon's messenger name:
// RankNone until the consumer sets a rank it holds, or the daemon's
// global ID in standby-replay (SetMessengerName). The library does not
// decide the rank. A stock MON records the MON session's address vector as
// the daemon's MDSMap address, maps the daemon's mdsmap subscription to its
// MDSMap entry by it, and ignores a beacon from a source address without a
// port (MDSMonitor::preprocess_beacon, prepare_beacon and check_sub); the
// addresses are therefore those of the consumer's MDS messenger (Serve).
// The MON-assigned global ID is fixed for the daemon's lifetime:
// a MON that assigns another one on reconnection or renewal ends the daemon
// with presence.ErrIdentityChanged.
//
// MON control channel. Authentication, in-session ticket renewal,
// rotating-secret refresh (the MDS service's rotating secrets, which verify
// the authorizers of peers dialing this MDS) and MON reconnection are those
// of the daemon core (Daemon), including which causes end the daemon. The daemon itself subscribes only to the MonMap; the consumer
// subscribes to mdsmap, mgrmap and osdmap (MonitorSession.Subscribe), as
// a stock MDS does. Nothing is sent on the consumer's behalf: no beacon
// schedule, no beacon-seq bookkeeping, no resend after reconnection.
//
// Beacons. SendBeacon carries the consumer's MMDSBeacon 8/6 (state, seq,
// health, CompatSet, mds_features, sys_info in the boot state, fs) as given.
// mds_features and the CompatSet are claims about the consumer's daemon and
// are never defaulted. A beacon whose global_id is not the global ID this
// daemon authenticated with is refused before anything is sent
// (ErrBeaconIdentity): the MON identifies a beacon's daemon by that
// payload field, not by the session.
//
// Inbound messages. Every message of a MON session other than MonMap and
// MAuth replies is queued for that session's handle in arrival order, with
// owned copies of its three segments and, for MMDSMap, the MMDSBeacon
// reply, MRemoveSnaps, MMgrMap and MMonCommandReply, its decoded form;
// other types (MOSDMap, MConfig, MMonSubscribeAck) are delivered raw. An
// MMDSMap is delivered with this daemon's own entry, looked up by global
// ID, and the map as decoded, so that a consumer sees its GID, rank, state
// and incarnation and every active/standby transition the MON publishes;
// the library decides none of them. A message of a decoded type that does
// not decode ends the session with that cause. Undelivered bytes are
// bounded per session by MaxInboundBytes; overflow ends the daemon with
// ErrInboundOverflow, so no MDSMap transition is ever dropped. A
// session's queue drains through its handle after the session ended.
//
// MGR session (DialManager): see manager.go. MDS messenger (Serve):
// see messenger.go.

// ErrInboundOverflow ends an MDS daemon whose MON session's undelivered
// messages exceeded MaxInboundBytes, or ends an MDS-role MGR or OSD session
// whose own queue did.
var ErrInboundOverflow = errors.New("ceph: MDS role inbound queue exceeded its bound")

// ErrMonitorExpired refuses a send through an MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: MDS daemon MON session handle expired")

// ErrBeaconIdentity refuses a beacon whose global_id differs from the
// global ID this daemon authenticated with. Nothing was sent.
var ErrBeaconIdentity = errors.New("ceph: MDS beacon global ID is not the daemon's")

// ErrControlContent refuses consumer content of an MDS control message the
// pinned encoder could not have written, or that would exceed MaxFrameSize.
// Nothing was sent.
var ErrControlContent = mdsproto.ErrDaemonControlContent

// RankNone is MDS_RANK_NONE as a messenger name: entity_name_t::MDS(-1),
// the name of a daemon that holds no rank.
const RankNone = math.MaxUint64

// MMDSBeacon, MMDSLoadTargets and MRemoveSnaps content (internal/proto/mds
// daemon_control.go states each field and refusal).
type (
	HealthMetric = mdsproto.HealthMetric
	LoadTargets  = mdsproto.LoadTargets
	CompatSet    = mdsproto.CompatSet
	FeatureSet   = mdsproto.FeatureSet
	NamedFeature = mdsproto.NamedFeature
)

// MDS daemon states of a beacon and an MDSMap entry (MDSMap::DaemonState).
const (
	StateBoot          = mdsproto.StateBoot
	StateStandby       = mdsproto.StateStandby
	StateStandbyReplay = mdsproto.StateStandbyReplay
)

// MDS health severities of HealthMetric.Severity.
const (
	HealthError = mdsproto.HealthError
	HealthWarn  = mdsproto.HealthWarn
	HealthOK    = mdsproto.HealthOK
)

// Options configures Dial. Fields mean what they mean on
// Options unless stated otherwise.
type Options struct {
	Monitors []string
	// Identity is the programmatic mds.<name> principal (a name not
	// starting with a digit, as ceph_mds requires); Key is its secret.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	ExpectedFSID   string
	Hostname       string
	// Addresses is the address vector of the consumer's MDS messenger
	// (Serve), presented in CLIENT_IDENT on every MON, MGR and MDS-peer
	// session and in SERVER_IDENT: 1 to 16 msgr2 addresses, each with a
	// specific IP and a nonzero port.
	Addresses        []presence.ManagerAddress
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each session's undelivered inbound messages
	// (default 64 MiB, at least MaxFrameSize, at most 1 GiB). Each counts
	// 256 bytes plus twice its segments, for its raw and decoded copies.
	// The bound refuses a message only behind others: one MaxFrameSize
	// admitted is always queued when nothing is undelivered. See
	// ErrInboundOverflow.
	MaxInboundBytes int
	// MaxInFlight bounds the object requests outstanding at once across
	// all of the daemon's OSD sessions (osd.Open), as
	// control.Options.MaxInFlight does for a control.Client: default 64, at
	// least 1, at most 1024. A request beyond it waits for a slot before
	// anything is encoded or sent.
	MaxInFlight       int
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
}

// Identity is the identity an Daemon was admitted with.
type Identity struct {
	Entity   string    // The principal, mds.<name>.
	Name     string    // The bare <name> a beacon and the MDSMap carry.
	GlobalID uint64    // MON-assigned; the MDSMap's GID of this daemon.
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
	// MessengerName is the CLIENT_IDENT numeric name later sessions
	// present (SetMessengerName).
	MessengerName uint64
	Tickets       []presence.Ticket
	Renewals      uint64
	RotatingKeys  presence.RotatingKeys // The held rotating MDS service secrets.
	// StaleRotatingReplies counts verified rotating replies not published.
	StaleRotatingReplies uint64
}

// presenceRole is the MDS role's part of a MON control channel.
type presenceRole struct {
	addresses       []ceph.Address
	naming          atomic.Pointer[mdsNaming]
	maxInboundBytes uint64
}

func (r *presenceRole) identity(supported, required uint64) policy.DaemonIdentity {
	return policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeMDS), ID: r.naming.Load().name, Addresses: r.addresses, Supported: supported, Required: required}
}

func (r *presenceRole) MonitorIdentity() (presence.MonitorIdentity, bool) {
	i := r.identity(policy.MDSMonFeatures, policy.MDSMonRequiredFeatures)
	return presence.MonitorIdentity{EntityType: i.EntityType, ID: i.ID, Addresses: i.Addresses, Supported: i.Supported, Required: i.Required}, true
}

// MonitorSubscribe subscribes to the MonMap only: the consumer subscribes
// to everything else (MonitorSession.Subscribe).
func (r *presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	return mon.SubscribeItems([]cephmon.SubscribeItem{{What: "monmap"}}, hostname, limit)
}

// Daemon is one MDS identity's MON control channel. Its methods are safe
// for concurrent use. Close releases its connections and workers.
type Daemon struct {
	core *presence.Daemon
	role *presenceRole
	// generations counts the MGR sessions this daemon dialed,
	// objectGenerations its OSD sessions; objectTransactions is the TID
	// counter of its object requests (objects.go).
	generations        atomic.Uint64
	objectGenerations  atomic.Uint64
	objectTransactions mdsObjectTransactions
	// objectCalls holds one slot per outstanding object request
	// (MaxInFlight); objectInstance supplies its OSD sessions' increasing
	// CLIENT_IDENT global sequence (objects.go).
	objectCalls    chan struct{}
	objectInstance *messenger.Instance
	// messenger is the open MDS messenger (Serve), at most one.
	messenger atomic.Pointer[Messenger]
}

func checkMDSAddresses(addresses []presence.ManagerAddress) error {
	if len(addresses) == 0 || len(addresses) > 16 {
		return errors.New("ceph: an MDS address vector needs 1 to 16 addresses")
	}
	for _, a := range addresses {
		if a.Type != 2 || !a.Endpoint.IsValid() || a.Endpoint.Addr().IsUnspecified() || a.Endpoint.Port() == 0 {
			return errors.New("ceph: an MDS address needs type 2, a specific IP and a nonzero port")
		}
	}
	return nil
}

// Dial authenticates options.Identity to a MON as the MDS entity
// type, with messenger name RankNone, and returns once a MonMap with a
// Tentacle minimum release and the expected FSID has arrived on that
// session; ctx bounds setup only. See the package section above for what
// the daemon does afterwards.
func Dial(ctx context.Context, options Options) (*Daemon, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkMDSAddresses(options.Addresses); err != nil {
		return nil, err
	}
	core := presence.Options{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize, DialContext: options.DialContext,
	}
	if err := presence.CheckOptions(&core); err != nil {
		return nil, err
	}
	limit, err := daemon.Limit(options.MaxInboundBytes, core.MaxFrameSize)
	if err != nil {
		return nil, err
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 64
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return nil, errors.New("ceph: MaxInFlight must be between 1 and 1024")
	}
	auth, err := cephx.NewMDSDaemon(options.Identity, cephx.FromKey(options.Key))
	if err != nil {
		return nil, err
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		return nil, err
	}
	role := &presenceRole{addresses: presence.WireAddresses(options.Addresses), maxInboundBytes: limit}
	role.naming.Store(&mdsNaming{name: RankNone})
	d, err := presenceCore.New(ctx, core, auth, role)
	if err != nil {
		return nil, err
	}
	if err := d.Start(ctx); err != nil {
		return nil, err
	}
	return &Daemon{core: d, role: role, objectCalls: make(chan struct{}, options.MaxInFlight), objectInstance: instance}, nil
}

// Identity returns the admitted identity.
func (m *Daemon) Identity() Identity {
	i := m.core.Identity()
	return Identity{Entity: i.Entity, Name: i.Name, GlobalID: i.GlobalID, FSID: i.FSID}
}

// State returns a local snapshot without I/O.
func (m *Daemon) State() State {
	s := m.core.State()
	var state State
	state.Closed, state.Err = s.Closed, s.Err
	state.Identity = Identity{Entity: s.Identity.Entity, Name: s.Identity.Name, GlobalID: s.Identity.GlobalID, FSID: s.Identity.FSID}
	state.Monitor.Ready, state.Monitor.Endpoint, state.Monitor.Generation = s.Monitor.Ready, s.Monitor.Endpoint, s.Monitor.Generation
	state.Monitor.MapEpoch, state.Monitor.AuthEpoch = s.Monitor.MapEpoch, s.Monitor.AuthEpoch
	state.Monitor.Features = m.core.MonitorFeatures()
	state.MessengerName = m.role.naming.Load().name
	state.Tickets, state.Renewals, state.RotatingKeys, state.StaleRotatingReplies = s.Tickets, s.Renewals, s.RotatingKeys, s.StaleRotatingReplies
	return state
}

// SetMessengerName sets the CLIENT_IDENT and SERVER_IDENT numeric name of
// the sessions this daemon establishes from now on: RankNone, a rank
// the consumer holds (0 to MaxInt32), or the daemon's global ID in
// standby-replay, as a stock MDS's set_myname does
// (MDSRankDispatcher::handle_mds_map). Sessions already established keep
// the name they presented; a stock MON keys nothing on it. A different
// name closes the MDS-peer sessions of the daemon's messenger (Serve) with
// ErrMessengerRenamed. Any other value is refused. Which name is right
// is the consumer's decision.
func (m *Daemon) SetMessengerName(name uint64) error {
	if name != RankNone && name > math.MaxInt32 && name != m.Identity().GlobalID {
		return fmt.Errorf("ceph: MDS messenger name %d is neither MDSRankNone, a rank nor the daemon's global ID", name)
	}
	for {
		old := m.role.naming.Load()
		if old.name == name {
			return nil
		}
		if m.role.naming.CompareAndSwap(old, &mdsNaming{name: name, epoch: old.epoch + 1}) {
			break
		}
	}
	if n := m.messenger.Load(); n != nil {
		n.renamed()
	}
	return nil
}

// MessengerName returns the name later sessions present.
func (m *Daemon) MessengerName() uint64 { return m.role.naming.Load().name }

// mdsNaming is the messenger name and its epoch, which grows with every
// change: a session identified under a name changed away and back has an
// older epoch than the current one.
type mdsNaming struct{ name, epoch uint64 }

// nameOf is LosslessConfig.NameOf of the MDS messenger.
func (r *presenceRole) nameOf() (name, epoch uint64) {
	n := r.naming.Load()
	return n.name, n.epoch
}

// WaitRotatingKeys waits for a published set of rotating MDS service secrets
// whose Generation exceeds after. ctx bounds only this wait.
func (m *Daemon) WaitRotatingKeys(ctx context.Context, after uint64) (presence.RotatingKeys, error) {
	return m.core.WaitRotatingKeys(ctx, after)
}

// Close ends the MON session, the worker, every MGR session and the MDS
// messenger of this daemon and every send in progress, and joins their
// workers; a failure of the daemon ends them the same way. It sends nothing
// (no final beacon); that is the consumer's decision.
func (m *Daemon) Close() error { return m.core.Close() }

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (m *Daemon) ticket() *cephx.Client {
	return presenceCore.Ticket(m.core)
}

// RoleMap is a received MMDSMap as this daemon sees it. Update is the map
// as decoded (its FilesystemID is -1: the MON selects an MDS's map by the
// session's address vector, not by a subscription binding). Self is this
// daemon's entry, looked up by its global ID, or nil when the map has
// none. NullEpoch is set for a map whose epoch is the largest epoch_t, the
// null map a MON answers a non-boot beacon of an unknown GID with
// (MDSMonitor::preprocess_beacon, MDSMap::create_null_mdsmap); a stock MDS
// respawns on it. What either means for the daemon is the consumer's.
type RoleMap struct {
	Update    mdsclient.MapUpdate
	Self      *mdsclient.MapDaemon
	NullEpoch bool
}

// MonCommandReply is a decoded MMonCommandReply: the signed result and
// the status string; the output is the message's Data.
type MonCommandReply struct {
	Result int32
	Status string
}

// ControlMessage is one inbound message of an MDS-role MON, MGR or OSD
// session, in arrival order. Peer is the sender's entity type (1 MON, 0x10
// MGR, 4 OSD: an OSD session delivers only messages that answer no pending
// request, such as an OSDMap, and all of them raw); Transaction is the header TID; Front, Middle and Data are owned
// copies of the raw segments. At most one decoded field is set, by Type;
// none for a type delivered raw.
type ControlMessage struct {
	Peer                   uint8
	Generation             uint64
	Transaction            uint64
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	MDSMap       *RoleMap
	BeaconReply  *presence.MDSBeacon
	RemoveSnaps  *presence.MDSRemoveSnaps
	MgrMap       *presence.ManagerMap
	CommandReply *MonCommandReply
	MgrConfigure *mgrservice.Configure
	MgrClose     bool
}

// decodeMDSControl builds the delivered form of m from peer; gid is this
// daemon's global ID and limit the session's frame limit.
func decodeMDSControl(m message.Message, peer uint8, generation, gid uint64, limit uint32) (ControlMessage, error) {
	out := ControlMessage{Peer: peer, Generation: generation, Transaction: m.Transaction, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data)}
	var err error
	switch {
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.MDSMapMessage:
		var decoded mdsproto.MDSMapMessage
		if decoded, err = mdsproto.DecodeMDSMapMessage(m, limit); err == nil {
			update := mdsConversions.MapUpdate(decoded, -1, generation)
			role := &RoleMap{Update: update, NullEpoch: decoded.Epoch == math.MaxUint32}
			for i := range update.Map.Daemons {
				if update.Map.Daemons[i].GID == gid {
					self := update.Map.Daemons[i]
					role.Self = &self
				}
			}
			out.MDSMap = role
		}
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.MDSBeaconMessage:
		var b mdsproto.Beacon
		if b, err = mdsproto.DecodeBeacon(m, limit); err == nil {
			out.BeaconReply = &b
		}
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.RemoveSnapsMessage:
		var r mdsproto.RemoveSnaps
		if r, _, err = mdsproto.DecodeRemoveSnaps(m, limit); err == nil {
			out.RemoveSnaps = &r
		}
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.MonCommandReplyMessage:
		var reply MonCommandReply
		if reply.Result, reply.Status, err = command.CommandReply(m, limit); err == nil {
			out.CommandReply = &reply
		}
	case m.Type == ceph.MgrMapMessage && peer == uint8(ceph.EntityTypeMon):
		if err = connect.ValidateMapMessageHeader(m); err == nil {
			var mgr cephmaps.Mgr
			if mgr, err = maps.DecodeMgr(m.Front); err == nil {
				mapped := presence.NewManagerMap(mgr)
				out.MgrMap = &mapped
			}
		}
	case peer == uint8(ceph.EntityTypeMgr) && m.Type == ceph.MgrConfigureMessage:
		var c mgr.MgrConfigure
		if c, err = mgr.DecodeMgrConfigure(m, limit); err == nil {
			out.MgrConfigure = &mgrservice.Configure{StatsPeriod: time.Duration(c.StatsPeriod) * time.Second, StatsThreshold: c.StatsThreshold, Extension: c.Extension}
		}
	case peer == uint8(ceph.EntityTypeMgr) && m.Type == ceph.MgrCloseMessage:
		if _, _, err = mgr.DecodeMgrClose(m, limit); err == nil {
			out.MgrClose = true
		}
	}
	if err != nil {
		return ControlMessage{}, fmt.Errorf("ceph: MDS role message type %d refused: %w", m.Type, err)
	}
	return out, nil
}

// MonitorInbound queues the MDS role's MON session messages, an MDSMap with
// the entry of the global ID the transport authenticated. Overflow ends the
// daemon (presence.TerminalError), so no MDSMap transition is dropped.
func (r *presenceRole) MonitorInbound(admission *presence.Admission, transport *messenger.Transport) presence.Delivery {
	queue, globalID := daemon.NewQueue[ControlMessage](r.maxInboundBytes), transport.GlobalID
	return presence.Delivery{Queue: queue, Inbound: true, Deliver: func(m message.Message) error {
		out, err := decodeMDSControl(m, uint8(ceph.EntityTypeMon), admission.Generation, globalID, admission.MaxFrameSize)
		if err != nil {
			return err
		}
		if !queue.Push(out, daemon.Cost(m)) {
			return &presence.TerminalError{Err: ErrInboundOverflow}
		}
		return nil
	}}
}

// MonitorSession is a handle bound to one admitted MON session of an
// Daemon. Sends through it follow mgr.MonitorSession.SendReport: refused
// with ErrMonitorExpired once the session has ended, nil once the frame
// was written (never MON acceptance: a beacon reply, if any, arrives
// through Next), an messenger.OutcomeUnknownError when the write started and then
// failed. Nothing is resent on a replacement session.
type MonitorSession struct {
	daemon     *Daemon
	session    *messenger.Session
	inbound    *daemon.Queue[ControlMessage]
	generation uint64
	endpoint   string
	features   uint64
}

func mdsMonitorExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMonitorExpired, daemon.NotSent(cause))
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it.
func (m *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	h, err := m.core.Monitor(ctx)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{daemon: m, session: h.Session, inbound: h.Inbound.(*daemon.Queue[ControlMessage]), generation: h.Generation, features: h.Features, endpoint: h.Endpoint}, nil
}

// Generation is the MON session's local admission count.
func (s *MonitorSession) Generation() uint64 { return s.generation }

// Endpoint is the MON session's peer address.
func (s *MonitorSession) Endpoint() string { return s.endpoint }

// Features are the session's negotiated features.
func (s *MonitorSession) Features() uint64 { return s.features }

// Done is closed once the MON session has ended.
func (s *MonitorSession) Done() <-chan struct{} { return s.session.Done() }

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (s *MonitorSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.inbound.Next(ctx, s.session, mdsMonitorExpired)
}

func (s *MonitorSession) limit() uint32 { return s.daemon.core.Options().MaxFrameSize }

func (s *MonitorSession) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	return s.daemon.core.MonitorSend(ctx, s.session, message, mdsMonitorExpired)
}

// Subscribe sends MMonSubscribe 3/1 for exactly items (a stock MDS
// subscribes to mdsmap, then mgrmap and, through its Objecter, osdmap); the
// MON keeps the session's other subscriptions. The MON answers an MDS's
// mdsmap subscription with the map of the filesystem whose entry carries
// this session's address vector, or a null map holding only the daemon's
// own standby entry (MDSMonitor::check_sub).
func (s *MonitorSession) Subscribe(ctx context.Context, items []cephmon.SubscribeItem) error {
	message, err := mon.SubscribeItems(items, s.daemon.core.Options().Hostname, s.limit())
	return s.send(ctx, message, err)
}

// SendBeacon sends MMDSBeacon 8/6 with b as given. b.GlobalID must be this
// daemon's global ID (ErrBeaconIdentity); content the pinned encoder
// could not write is refused with ErrControlContent. Both refusals
// happen before anything is sent. A stock MON ignores a beacon without mds
// caps X or with another FSID, answers a non-boot beacon of a GID it does
// not know with a null MMDSMap, ignores a seq older than the last, and
// otherwise answers with an MMDSBeacon of the same seq or by publishing a
// new map (MDSMonitor::preprocess_beacon); each answer arrives through
// Next.
func (s *MonitorSession) SendBeacon(ctx context.Context, b presence.MDSBeacon) error {
	if gid := s.daemon.Identity().GlobalID; b.GlobalID != gid {
		return fmt.Errorf("%w: beacon %d, daemon %d", ErrBeaconIdentity, b.GlobalID, gid)
	}
	message, err := mdsproto.EncodeBeacon(b, s.limit())
	return s.send(ctx, message, err)
}

// SendLoadTargets sends MMDSLoadTargets 1/1: a global ID and the ranks it
// exports load to, ascending without repeats. A stock MON applies it only
// for a GID that holds a rank and answers nothing
// (MDSMonitor::preprocess_offload_targets).
func (s *MonitorSession) SendLoadTargets(ctx context.Context, t LoadTargets) error {
	message, err := mdsproto.EncodeLoadTargets(t, s.limit())
	return s.send(ctx, message, err)
}

// SendRemoveSnaps sends MRemoveSnaps 1/1: snapshot IDs by pool. A stock MON
// requires "osd pool rmsnap" caps and answers with the same MRemoveSnaps
// on this session, which negotiates the SERVER_OCTOPUS mask the answer
// needs (OSDMonitor::preprocess_remove_snaps).
func (s *MonitorSession) SendRemoveSnaps(ctx context.Context, r presence.MDSRemoveSnaps) error {
	message, err := mdsproto.EncodeRemoveSnaps(r, s.limit())
	return s.send(ctx, message, err)
}

// SendCommand sends MMonCommand 1/1 with header TID transaction, the
// daemon's FSID, command and input (a stock MDS blocklists a client with
// "osd blocklist", MDSRank::evict_client). The reply arrives through Next
// with the same Transaction; correlating it is the consumer's.
func (s *MonitorSession) SendCommand(ctx context.Context, transaction uint64, cmd []string, input []byte) error {
	if len(cmd) == 0 || len(cmd) > maxCommandWords {
		return errors.New("ceph: a MON command needs 1 to 1024 strings")
	}
	d := s.daemon.core
	d.Lock()
	fsid := d.FSIDLocked()
	d.Unlock()
	message := command.CommandMessage(false, fsid, cmd, input)
	message.Transaction = transaction
	size := uint64(len(message.Front)) + uint64(len(message.Data)) + 41
	if size > uint64(s.limit()) {
		return fmt.Errorf("%w: MON command exceeds the frame limit", ErrControlContent)
	}
	return s.send(ctx, message, nil)
}

// maxCommandWords bounds the strings of one command, as the MGR acceptor's
// decoder does.
const maxCommandWords = 1024
