package mds

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrInboundOverflow ends an MDS daemon whose MON session's undelivered
// messages exceeded MaxInboundBytes, or ends an MDS-role MGR or OSD session
// whose own queue did.
var ErrInboundOverflow = fmt.Errorf("ceph: MDS role inbound queue exceeded its bound: %w", messenger.ErrLimitExceeded)

// ErrMonitorExpired refuses a send through a MonitorSession whose MON
// session has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrMonitorExpired = errors.New("ceph: MDS daemon MON session handle expired")

// ErrBeaconIdentity refuses a beacon whose global_id differs from the
// global ID this daemon authenticated with. Nothing was sent.
var ErrBeaconIdentity = errors.New("ceph: MDS beacon global ID is not the daemon's")

// RankNone is MDS_RANK_NONE as a messenger name: entity_name_t::MDS(-1),
// the name of a daemon that holds no rank.
const RankNone = math.MaxUint64

// Options configures Dial. Fields mean what they mean on
// control.Options unless stated otherwise.
type Options struct {
	Monitors []string
	// EnableOSDDefaultCrush offers default CRUSH features on OSD
	// object sessions. Set it only when the consumer
	// evaluates straw2, the retry and chooseleaf tunables and primary
	// affinity. Otherwise a stock OSD requiring these features refuses
	// identification with ceph.ErrFeatures. Placement stays with the caller.
	// Negotiating chooseleaf_stable selects v8 replies to v6 requests.
	EnableOSDDefaultCrush bool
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
	Addresses        []ceph.Address
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each session's undelivered inbound messages
	// from MaxFrameSize to 1 GiB. Zero selects the larger of 64 MiB and
	// MaxFrameSize. Each message counts
	// 256 bytes plus twice its segments, for its raw and decoded copies.
	// The bound refuses a message only behind others: one MaxFrameSize
	// admitted is always queued when nothing is undelivered. See
	// ErrInboundOverflow.
	MaxInboundBytes int
	// MaxInFlight bounds the object requests outstanding at once across
	// all of the daemon's OSD sessions (Daemon.OpenOSD), as
	// control.Options.MaxInFlight does for a control.Client: default 64, at
	// least 1, at most 1024. A request beyond it waits for a slot before
	// anything is encoded or sent.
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
	osdCrush        uint64
	addresses       []ceph.Address
	naming          atomic.Pointer[mdsNaming]
	maxInboundBytes uint64
}

func (r *presenceRole) identity(supported, required uint64) policy.DaemonIdentity {
	return policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeMDS), ID: r.naming.Load().name, Addresses: r.addresses, Supported: supported, Required: required}
}

func (r *presenceRole) MonitorIdentity() (daemoncore.MonitorIdentity, bool) {
	i := r.identity(policy.MDSMonFeatures, policy.MDSMonRequiredFeatures)
	return daemoncore.MonitorIdentity{EntityType: i.EntityType, ID: i.ID, Addresses: i.Addresses, Supported: i.Supported, Required: i.Required}, true
}

// MonitorSubscribe subscribes to the MonMap only: the consumer subscribes
// to everything else (MonitorSession.Subscribe).
func (r *presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	return daemoncore.SubscribeMonMap(hostname, limit)
}

// Daemon is one MDS identity's MON control channel. Its methods are safe
// for concurrent use. Close releases its connections and workers.
//
// The MDS daemon role covers MON/MGR control and rank identity.
// The library handles the protocol. The consumer that implements a
// metadata server above it decides rank ownership, state, every transition
// and what each beacon says. Native reference
// (ceph/ceph/blob/v20.2.4/src/): ceph_mds.cc main, mds/MDSDaemon.cc,
// mds/Beacon.cc, mon/MDSMonitor.cc, mon/OSDMonitor.cc, mgr/MgrClient.cc and
// mgr/DaemonServer.cc.
//
// A Daemon authenticates mds.<name> to a MON with the native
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
// The daemon renews tickets in session and refreshes the rotating secrets
// used to verify incoming peers. See package presence for MON recovery
// and final authentication refusal. The daemon subscribes to MonMap.
// The consumer uses MonitorSession.Subscribe for mdsmap, mgrmap and osdmap
// and handles beacon scheduling, sequencing and resends after reconnection.
//
// SendBeacon carries the consumer's MMDSBeacon 8/6 (state, seq,
// health, CompatSet, mds_features, sys_info in the boot state, fs) as given.
// mds_features and the CompatSet are claims about the consumer's daemon and
// are never defaulted. A beacon whose global_id is not the global ID this
// daemon authenticated with is refused before anything is sent
// (ErrBeaconIdentity): the MON identifies a beacon's daemon by that
// payload field, not by the session.
//
// Every message of a MON session other than MonMap and
// MAuth replies is queued for that session's handle in arrival order, with
// owned copies of its three segments and, for MMDSMap, the MMDSBeacon
// reply, MRemoveSnaps, MMgrMap, MMonCommandAck, MMonGetVersionReply, MLogAck
// and MConfig, its decoded form;
// other types (MOSDMap, MMonSubscribeAck) are delivered raw. An
// MMDSMap is delivered with this daemon's own entry, looked up by global
// ID, and the map as decoded, so that a consumer sees its GID, rank, state
// and incarnation and every active/standby transition the MON publishes;
// the library decides none of them. A message of a decoded type that does
// not decode ends the session with that cause. Undelivered bytes are
// bounded per session by MaxInboundBytes; overflow ends the daemon with
// ErrInboundOverflow, so no MDSMap transition is ever dropped. A
// session's queue drains through its handle after the session ended.
//
// Daemon.DialManager opens the MGR session. Daemon.Serve accepts
// MDS, CLIENT and MGR connections.
type Daemon struct {
	core        *daemoncore.Daemon
	role        *presenceRole
	generations atomic.Uint64
	objects     *objectsession.Sessions[ControlMessage]
	// messenger is the open MDS messenger (Serve), at most one.
	messenger atomic.Pointer[Messenger]
}

func checkMDSAddresses(addresses []ceph.Address) error {
	if len(addresses) == 0 || len(addresses) > 16 {
		return errors.New("ceph: an MDS address vector needs 1 to 16 addresses")
	}
	for _, a := range addresses {
		if a.Type != ceph.AddressMsgr2 || !a.Endpoint.IsValid() || a.Endpoint.Addr().IsUnspecified() || a.Endpoint.Port() == 0 {
			return errors.New("ceph: an MDS address needs type 2, a specific IP and a nonzero port")
		}
	}
	return nil
}

// Dial authenticates options.Identity to a MON as the MDS entity
// type, with messenger name RankNone, and returns once a MonMap with a
// Tentacle minimum release and the expected FSID has arrived on that
// session; ctx bounds setup only. See Daemon for the control channel lifecycle.
func Dial(ctx context.Context, options Options) (*Daemon, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkMDSAddresses(options.Addresses); err != nil {
		return nil, err
	}
	core := daemoncore.Options{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize, DialContext: options.DialContext,
	}
	if err := daemoncore.CheckOptions(&core); err != nil {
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
	role := &presenceRole{osdCrush: policy.DaemonOSDCrush(options.EnableOSDDefaultCrush), addresses: slices.Clone(options.Addresses), maxInboundBytes: limit}
	role.naming.Store(&mdsNaming{name: RankNone})
	d, err := daemoncore.New(ctx, core, auth, role)
	if err != nil {
		return nil, err
	}
	if err := d.Start(ctx); err != nil {
		return nil, err
	}
	return &Daemon{core: d, role: role, objects: objectsession.New(d, role.objectRole(instance), options.MaxInFlight)}, nil
}

// Identity returns the admitted identity.
func (m *Daemon) Identity() Identity {
	i := m.core.Identity()
	return Identity{Entity: i.Entity, Name: i.Name, GlobalID: i.GlobalID, FSID: i.FSID}
}

// State returns a local snapshot without I/O.
func (m *Daemon) State() State {
	s, features := m.core.State()
	var state State
	state.Closed, state.Err = s.Closed, s.Err
	state.Identity = Identity{Entity: s.Identity.Entity, Name: s.Identity.Name, GlobalID: s.Identity.GlobalID, FSID: s.Identity.FSID}
	state.Monitor.Ready, state.Monitor.Endpoint, state.Monitor.Generation = s.Monitor.Ready, s.Monitor.Endpoint, s.Monitor.Generation
	state.Monitor.MapEpoch, state.Monitor.AuthEpoch = s.Monitor.MapEpoch, s.Monitor.AuthEpoch
	state.Monitor.Features = features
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
		return fmt.Errorf("ceph: MDS messenger name %d is neither RankNone, a rank nor the daemon's global ID", name)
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

// Close ends the MON, MGR and OSD sessions, the MDS messenger and its
// sessions, and all pending sends. It joins the workers. Daemon failure
// also ends these sessions and sends. Close sends nothing
// (no final beacon); that is the consumer's decision.
func (m *Daemon) Close() error { return m.core.Close() }

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (m *Daemon) ticket() *cephx.Client {
	return m.core.Ticket()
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
	Self      *cephmds.Daemon
	NullEpoch bool
}

// ControlMessage is one inbound message in arrival order on an MDS-role MON,
// MGR or OSD session. Peer identifies the sender (1 MON, 0x10 MGR, 4 OSD).
// OSD sessions deliver only raw messages that answer no pending request,
// such as an OSDMap. Transaction is the header TID. Front, Middle and Data
// are owned copies of the raw segments. Type selects at most one decoded
// field. Raw messages have none.
type ControlMessage struct {
	Peer                   uint8
	Generation             uint64
	Transaction            uint64
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	MDSMap       *RoleMap
	BeaconReply  *cephmds.Beacon
	RemoveSnaps  *cephmds.RemoveSnaps
	MgrMap       *presence.ManagerMap
	CommandReply *cephmon.MonCommandReply
	MapVersion   *cephmon.MapVersion
	// LogAck acknowledges a batch through its last sequence.
	LogAck *cephmon.LogAck
	// Config is the full replacement map for this entity, non-nil even
	// when all central options were removed. The caller owns the map.
	Config       map[string]string
	MgrConfigure *cephmgr.Configure
	MgrClose     bool
}

// decodeMDSControl builds the delivered form of m from peer; gid is this
// daemon's global ID and limit the session's frame limit.
func decodeMDSControl(m message.Message, peer uint8, generation, gid uint64, limit uint32) (ControlMessage, error) {
	out := ControlMessage{Peer: peer, Generation: generation, Transaction: m.Transaction, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: m.Front, Middle: m.Middle, Data: m.Data}
	var err error
	switch {
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.MDSMapMessage:
		var decoded mdsproto.MDSMapMessage
		if decoded, err = mdsproto.DecodePeerMDSMapMessage(m, limit); err == nil {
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
		var b cephmds.Beacon
		if b, err = mdsproto.DecodeBeacon(m, limit); err == nil {
			out.BeaconReply = &b
		}
	case peer == uint8(ceph.EntityTypeMon) && m.Type == ceph.RemoveSnapsMessage:
		var r cephmds.RemoveSnaps
		if r, _, err = mdsproto.DecodeRemoveSnaps(m, limit); err == nil {
			out.RemoveSnaps = &r
		}
	case peer == uint8(ceph.EntityTypeMon) && (m.Type == ceph.MonCommandReplyMessage || m.Type == ceph.MonGetVersionReplyMessage || m.Type == ceph.LogAckMessage || m.Type == ceph.ConfigMessage):
		var r daemoncore.MonitorReply
		if r, err = daemoncore.DecodeMonitorReply(m, limit); err == nil {
			out.CommandReply, out.MapVersion = r.Command, r.MapVersion
			out.LogAck, out.Config = r.LogAck, r.Config
		}
	case m.Type == ceph.MgrMapMessage && peer == uint8(ceph.EntityTypeMon):
		if err = connect.ValidateMapMessageHeader(m); err == nil {
			var mgr cephmaps.Mgr
			if mgr, err = maps.DecodeMgr(m.Front, limit); err == nil {
				mapped := presence.NewManagerMap(mgr)
				out.MgrMap = &mapped
			}
		}
	case peer == uint8(ceph.EntityTypeMgr) && m.Type == ceph.MgrConfigureMessage:
		var c mgr.MgrConfigure
		if c, err = mgr.DecodeMgrConfigure(m, limit); err == nil {
			cfg := c.Configure()
			out.MgrConfigure = &cfg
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
func (r *presenceRole) MonitorInbound(admission *daemoncore.Admission, transport *messenger.Transport) daemoncore.Delivery {
	globalID := transport.GlobalID
	return daemoncore.QueueDelivery(r.maxInboundBytes, func(m message.Message) (ControlMessage, error) {
		return decodeMDSControl(m, uint8(ceph.EntityTypeMon), admission.Generation, globalID, admission.MaxFrameSize)
	}, func() error { return &presence.TerminalError{Err: ErrInboundOverflow} }).Monitor()
}

// MonitorSession is a handle bound to one admitted MON session of a
// Daemon. Refusals before writing wrap messenger.ErrNotSent and the cause.
// Sends through it follow mgr.MonitorSession.SendReport: refused
// with ErrMonitorExpired once the session has ended, nil once the frame
// was written (never MON acceptance: a beacon reply, if any, arrives
// through Next), a messenger.OutcomeUnknownError when the write started and then
// failed. Nothing is resent on a replacement session.
type MonitorSession struct {
	daemon *Daemon
	// monitor is the role-neutral part every daemon role's handle shares.
	monitor *daemoncore.MonitorSession[ControlMessage]
}

func mdsMonitorExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMonitorExpired, daemon.NotSent(cause))
}

// Monitor waits under ctx for an admitted MON session and returns a handle
// bound to it.
func (m *Daemon) Monitor(ctx context.Context) (*MonitorSession, error) {
	monitor, err := daemoncore.OpenMonitor[ControlMessage](ctx, m.core, mdsMonitorExpired)
	if err != nil {
		return nil, err
	}
	return &MonitorSession{daemon: m, monitor: monitor}, nil
}

// Generation is the local MON session number, counting failed admissions.
func (s *MonitorSession) Generation() uint64 { return s.monitor.Generation() }

// Endpoint is the MON session's peer address.
func (s *MonitorSession) Endpoint() string { return s.monitor.Endpoint() }

// Features are the session's negotiated features.
func (s *MonitorSession) Features() uint64 { return s.monitor.Features() }

// Done is closed once the MON session has ended.
func (s *MonitorSession) Done() <-chan struct{} { return s.monitor.Done() }

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (s *MonitorSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.monitor.Next(ctx)
}

// Subscribe sends MMonSubscribe 3/1 for exactly items (a stock MDS
// subscribes to mdsmap, then mgrmap and, through its Objecter, osdmap); the
// MON keeps the session's other subscriptions. The MON answers an MDS's
// mdsmap subscription with the map of the filesystem whose entry carries
// this session's address vector, or a null map holding only the daemon's
// own standby entry (MDSMonitor::check_sub).
func (s *MonitorSession) Subscribe(ctx context.Context, items []cephmon.SubscribeItem) error {
	return s.monitor.Subscribe(ctx, items, nil)
}

// SendBeacon sends MMDSBeacon 8/6 with b as given. b.GlobalID must be this
// daemon's global ID (ErrBeaconIdentity); content the pinned encoder
// could not write is refused with cephmds.ErrDaemonControlContent. Both refusals
// happen before anything is sent. A stock MON ignores a beacon without mds
// caps X or with another FSID, answers a non-boot beacon of a GID it does
// not know with a null MMDSMap, ignores a seq older than the last, and
// otherwise answers with an MMDSBeacon of the same seq or by publishing a
// new map (MDSMonitor::preprocess_beacon); each answer arrives through
// Next.
func (s *MonitorSession) SendBeacon(ctx context.Context, b cephmds.Beacon) error {
	if gid := s.daemon.Identity().GlobalID; b.GlobalID != gid {
		return daemon.NotSent(fmt.Errorf("%w: beacon %d, daemon %d", ErrBeaconIdentity, b.GlobalID, gid))
	}
	return daemoncore.SendMonitor(ctx, s.monitor, b, mdsproto.EncodeBeacon)
}

// SendLoadTargets sends MMDSLoadTargets 1/1: a global ID and the ranks it
// exports load to, ascending without repeats. A stock MON applies it only
// for a GID that holds a rank and answers nothing
// (MDSMonitor::preprocess_offload_targets).
func (s *MonitorSession) SendLoadTargets(ctx context.Context, t cephmds.LoadTargets) error {
	return daemoncore.SendMonitor(ctx, s.monitor, t, mdsproto.EncodeLoadTargets)
}

// SendRemoveSnaps sends MRemoveSnaps 1/1: snapshot IDs by pool. A stock MON
// requires "osd pool rmsnap" caps and answers with the same MRemoveSnaps
// on this session, which negotiates the SERVER_OCTOPUS mask the answer
// needs (OSDMonitor::preprocess_remove_snaps).
func (s *MonitorSession) SendRemoveSnaps(ctx context.Context, r cephmds.RemoveSnaps) error {
	return daemoncore.SendMonitor(ctx, s.monitor, r, mdsproto.EncodeRemoveSnaps)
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
	return s.monitor.SendLog(ctx, entries, mdsContent)
}

// SendCommand writes a raw MON command of 1 to 1024 strings and optional
// input under the daemon's FSID. Choose a distinct nonzero transaction for
// each outstanding request. Next delivers the signed result in CommandReply,
// output in Data and the header TID in Transaction, even for unknown TIDs.
// Keep cmd and input unchanged until return. Content refusals match
// cephmds.ErrDaemonControlContent and ceph.ErrDaemonClientContent.
// A nil return confirms only the write. A send error matching messenger.ErrNotSent
// means nothing was written. A messenger.OutcomeUnknownError or session loss
// before the reply leaves execution uncertain. No request is replayed.
// An expiry error from Next says nothing about a previous send.
func (s *MonitorSession) SendCommand(ctx context.Context, transaction uint64, cmd []string, input []byte) error {
	return s.monitor.SendCommand(ctx, transaction, cmd, input, mdsContent)
}

// QueryMapVersion writes a query for osdmap, monmap, mdsmap or fsmap.
// The caller's transaction is both header TID and payload handle. Next
// delivers the range in MapVersion with that Transaction. A mismatched
// handle or inverted range ends the session. SendCommand's write outcomes
// and caller responsibility for correlation apply here too. Invalid names
// match cephmds.ErrDaemonControlContent and ceph.ErrDaemonClientContent.
func (s *MonitorSession) QueryMapVersion(ctx context.Context, transaction uint64, what string) error {
	return s.monitor.QueryMapVersion(ctx, transaction, what, mdsContent)
}

func mdsContent(err error) error { return fmt.Errorf("%w: %w", cephmds.ErrDaemonControlContent, err) }
