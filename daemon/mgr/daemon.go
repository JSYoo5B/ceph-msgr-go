package mgr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Options configures Dial. Fields mean what they mean on
// control.Options unless stated otherwise.
type Options struct {
	Monitors []string
	// Identity is the programmatic mgr.<id> principal; Key is its secret.
	// Text keyrings and configuration files stay with the consumer.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	ExpectedFSID   string
	// Hostname is sent with subscriptions, as on control.Options.
	Hostname string
	// ServiceTicketTTL is the cluster's auth_service_ticket_ttl, which the
	// native rotating-secret refresh rule reads from its own configuration.
	// Zero selects the native default of one hour. It must be the value the
	// MONs run with, which a ceph.conf setting can make differ from the
	// central configuration database. A larger value delays each refresh up
	// to 30 s after the held current key expired, so the MON can rotate past
	// the held set and issue service tickets under a secret ID it lacks.
	ServiceTicketTTL time.Duration
	// MaxInboundBytes bounds each MON or dialed MGR queue, admitting one frame
	// even if its decoded cost exceeds the bound. Zero selects the larger
	// of 64 MiB and MaxFrameSize.
	// The effective limit must be between MaxFrameSize and 1 GiB.
	MaxInboundBytes int
	// MaxInFlight bounds simultaneous commands across OSD sessions. Zero selects 64. Valid limits are 1 through 1024.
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

// Beacon is the consumer's beacon content. Native standby sends
// Available false with no Addresses; an active daemon sends the addresses
// stock OSDs then select from the published map. Commands are what native
// MGR includes in its first available beacon. Every field is carried
// unmodified except that Ceph's set and map encodings sort and deduplicate
// (see maps.EncodeMgrBeacon).
type Beacon struct {
	Available bool
	Addresses []ceph.Address // Advertised server addresses, in this order.
	Modules   []cephmaps.ModuleInfo
	Commands  []cephmaps.MgrCommand
	// Metadata on the registering beacon must include hostname for the
	// active MGR to load this standby. Later beacons do not replace it.
	Metadata map[string]string
	Services map[string]string
	Features uint64 // mgr_features
	Clients  []cephmaps.MgrClient
}

// Role is this daemon's place in one MgrMap, decided by stock MON.
type Role uint8

const (
	// RoleAbsent: the map names this global ID neither active nor standby.
	RoleAbsent Role = iota
	// RoleStandby: the global ID is a standby of the map.
	RoleStandby
	// RoleActive: the map's active_gid is this global ID. Available is
	// separate and follows a later available beacon.
	RoleActive
)

// MapEvent is one accepted MgrMap with this daemon's role in it.
//
// Stale marks an ordinary epoch older than State or no newer than the last
// on this session. State ignores it. A new session may repeat the current epoch.
// Null is the MON's direct null MgrMap
// (MgrMap::create_null_mgrmap, epoch 2^32-1) answering a beacon that claimed
// availability without this global ID being the pending active daemon. It
// is delivered with Role RoleAbsent so the consumer stops active work;
// it does not raise the delivered epoch, so later ordinary maps are still
// delivered. MonitorGeneration identifies the MON session that delivered it.
type MapEvent struct {
	Map               presence.ManagerMap
	Null              bool
	Role              Role
	Stale             bool
	MonitorGeneration uint64
}

// State is a local point-in-time view. It performs no I/O and holds
// no secrets. Its State is the MON control channel's; RotatingKeys
// are the held rotating MGR service secrets.
type State struct {
	presence.State
	// MgrMapEpoch is the last delivered ordinary epoch. StaleMgrMaps and
	// NullMgrMaps count maps not delivered as ordinary maps.
	MgrMapEpoch  uint32
	Role         Role
	StaleMgrMaps uint64
	NullMgrMaps  uint64
	// Advertised is the address vector of the last successful beacon write; a
	// listener's bound address is its own state (presence.Listener.State).
	Advertised []ceph.Address
}

// Daemon is one MGR daemon identity's MON control channel. Its methods are
// safe for concurrent use. Close releases its connection and worker.
//
// A Daemon is the MON side of a manager implementation above this
// library: it authenticates a named mgr.<id> principal to stock MON as the
// MGR entity type, keeps the MON-assigned global ID, subscribes to monmap and mgrmap,
// carries the consumer's beacons and reports, delivers
// MgrMaps with this daemon's role in them, and holds the principal's
// rotating MGR service secrets. The
// consumer decides availability, what the beacon advertises and what work
// an active or standby daemon does; stock MON stays the authority that
// selects the active daemon, publishes the map and issues keys. Listen
// (presence.Listener) accepts daemon and client sessions with those secrets; the
// addresses a beacon advertises are caller input either way, and the
// bound listener address is reported by the listener, not here.
//
// The protocol follows Ceph v20.2.4 src/mgr/MgrStandby.cc (want
// keys MON|OSD|MDS|MGR, mgrmap subscription, messenger name MGR(global ID),
// beacon content and activation by comparing MgrMap.active_gid with the
// MON-issued global ID), src/mon/MonClient.cc (in-session ticket renewal and
// rotating-secret refresh), src/mon/MgrMonitor.cc (beacon handling, the
// direct null map) and src/mon/MgrMap.h.
type Daemon struct {
	instance     *messenger.Instance
	generations  atomic.Uint64
	inboundLimit uint64
	core         *daemoncore.Daemon
	osds         *objectsession.Sessions[struct{}]

	// Guarded by the core's lock.
	mgrEpoch  uint32
	role      Role
	staleMaps uint64
	nullMaps  uint64

	advertised []ceph.Address
}

// presenceRole binds the MGR control channel to the daemon core.
type presenceRole struct{ daemon *Daemon }

func (r presenceRole) MonitorIdentity() (daemoncore.MonitorIdentity, bool) {
	return daemoncore.MonitorIdentity{}, false
}

func (r presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	return mon.SubscribeItems(mon.ControlItems(), hostname, limit)
}

// Dial authenticates options.Identity to a MON as the MGR entity
// type, requesting the native MgrStandby tickets (MON, OSD, MDS, MGR and
// AUTH), and returns once a MonMap with a Tentacle minimum release and the
// expected FSID has arrived on that session. It subscribes to monmap and
// mgrmap. Subscribe again on each new handle for other items. Dial requests the rotating MGR
// secrets without waiting for them (WaitRotatingKeys). ctx bounds setup only.
//
// Afterwards a worker renews tickets in session (MAuth with the handshake's
// server challenge) when any ticket passes its renewal time, refreshes the
// rotating secrets by the native rule, and on MON loss reconnects to a seed
// or MonMap MON presenting the same global ID and AUTH ticket. An MAuth the
// MON refuses or leaves unanswered for KeepaliveTimeout counts as MON loss.
// The failed endpoint comes last in the next hunt. These causes
// end the daemon instead, whether they arrive while a session is admitted or
// while it is established, and State reports them: authentication refusal
// by every MON target during recovery, a different global ID
// (presence.ErrIdentityChanged), a MonMap whose minimum release is earlier
// than Tentacle or whose FSID differs from the expected or first
// authenticated one, a MonMap or MgrMap that does not decode, and
// ErrInboundOverflow. A cause of a session that was already replaced is
// ignored. No beacon is sent on the caller's behalf, also not after
// reconnection.
func Dial(ctx context.Context, options Options) (*Daemon, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 64
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return nil, errors.New("ceph: MaxInFlight must be between 1 and 1024")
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
	auth, err := cephx.NewMgrDaemon(options.Identity, cephx.FromKey(options.Key))
	if err != nil {
		return nil, err
	}
	limit, err := daemon.Limit(options.MaxInboundBytes, core.MaxFrameSize)
	if err != nil {
		return nil, err
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		return nil, err
	}
	d := &Daemon{instance: instance, inboundLimit: limit}
	if d.core, err = daemoncore.New(ctx, core, auth, presenceRole{d}); err != nil {
		return nil, err
	}
	d.osds = objectsession.New(d.core, d.osdRole(), options.MaxInFlight)
	if err := d.core.Start(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

// ControlMessage is one inbound message of a MON session, in arrival order.
// The caller owns the raw segments and any decoded values. FSMap, ServiceMap
// and unknown types have only the raw representation. Match replies by
// Generation and Transaction. MonMaps and authentication update the core.
type ControlMessage struct {
	Generation             uint64
	Transaction            uint64 // Header TID.
	Type                   uint16
	Version, CompatVersion uint16
	Front, Middle, Data    []byte

	MgrMap       *MapEvent
	Digest       *control.ClusterDigest
	OSDMap       *osdclient.MapBatch
	KV           *cephmon.KVData
	Log          *cephmon.LogBatch
	CommandReply *cephmon.MonCommandReply
	MapVersion   *cephmon.MapVersion
	// LogAck acknowledges a batch through its last sequence.
	LogAck *cephmon.LogAck
	// Config is the full replacement map for this entity, non-nil even
	// when all central options were removed. The caller owns the map.
	Config map[string]string
}

func (r presenceRole) MonitorInbound(admission *daemoncore.Admission, transport *messenger.Transport) daemoncore.Delivery {
	h := &roleView{daemon: r.daemon, admission: admission, globalID: transport.GlobalID}
	delivery := daemoncore.QueueDelivery(r.daemon.inboundLimit, h.decode,
		func() error {
			return &presence.TerminalError{Err: ErrInboundOverflow}
		}).Monitor()
	// Only accepted maps may change State. Serialize the enqueue and
	// publication with State and admission. Next may consume the map as
	// soon as Push returns, so publish from a private copy of the fields.
	enqueue := delivery.Deliver
	delivery.Deliver = func(m message.Message) error {
		if m.Type != ceph.MgrMapMessage {
			return enqueue(m)
		}
		d := h.daemon
		d.core.Lock()
		defer d.core.Unlock()
		if err := enqueue(m); err != nil {
			return err
		}
		if d.core.OwnsLocked(admission.Session) {
			if h.released {
				h.applyLocked(h.pending)
			} else {
				h.early = append(h.early, h.pending)
			}
		}
		h.pending = MapEvent{}
		return nil
	}
	delivery.Release = h.release
	return delivery
}

// roleView follows the MgrMaps of one MON session for State. A map that
// arrives before admission is queued at once, but State takes it over only in
// release, so a session that is never admitted changes nothing.
type roleView struct {
	daemon    *Daemon
	admission *daemoncore.Admission
	globalID  uint64
	pending   MapEvent   // Current MgrMap on the reader, before queue acceptance.
	lastEpoch uint32     // Last ordinary epoch of this session; core lock.
	released  bool       // Core lock.
	early     []MapEvent // Accepted before admission; core lock.
}

func (h *roleView) release() {
	h.released = true
	for _, e := range h.early {
		h.applyLocked(e)
	}
	h.early = nil
}

func (h *roleView) applyLocked(e MapEvent) {
	d := h.daemon
	switch {
	case e.Stale:
		d.staleMaps++
		return
	case e.Null:
		d.nullMaps++
	default:
		d.mgrEpoch = e.Map.Epoch
	}
	d.role = e.Role
	d.core.SignalLocked()
}

func (h *roleView) observeLocked(m cephmaps.Mgr) *MapEvent {
	d := h.daemon
	e := MapEvent{Map: presence.NewManagerMap(m), Null: m.Epoch == maps.NullMgrEpoch, MonitorGeneration: h.admission.Generation}
	if !e.Null {
		switch {
		case m.GlobalID == h.globalID:
			e.Role = RoleActive
		case slices.ContainsFunc(m.Standbys, func(s cephmaps.Standby) bool { return s.GlobalID == h.globalID }):
			e.Role = RoleStandby
		}
		e.Stale = m.Epoch < d.mgrEpoch || m.Epoch <= h.lastEpoch
		h.lastEpoch = max(h.lastEpoch, m.Epoch)
	}
	h.pending = e
	return &e
}

func (h *roleView) decode(m message.Message) (ControlMessage, error) {
	limit := h.admission.MaxFrameSize
	out := ControlMessage{Generation: h.admission.Generation, Transaction: m.Transaction, Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: m.Front, Middle: m.Middle, Data: m.Data}
	var err error
	switch m.Type {
	case ceph.MgrMapMessage:
		if err = connect.ValidateMapMessageHeader(m); err == nil {
			var decoded cephmaps.Mgr
			if decoded, err = maps.DecodeMgr(m.Front, limit); err != nil {
				return out, &presence.TerminalError{Err: err}
			}
			out.MgrMap = h.observeLocked(decoded)
		}
	case ceph.MgrDigestMessage:
		var digest mgrproto.Digest
		if digest, err = mgrproto.DecodeDigest(m, limit); err == nil {
			out.Digest = &control.ClusterDigest{MonStatus: digest.MonStatus, Health: digest.Health}
		}
	case ceph.OSDMapMessage:
		var decoded cephmaps.OSDMessage
		if decoded, err = maps.DecodeOSDMessage(m, limit); err == nil {
			batch := osdConversions.MapBatch(m, decoded)
			out.OSDMap = &batch
		}
	case ceph.KVDataMessage:
		var kv cephmon.KVData
		if kv, err = mon.DecodeKVData(m, limit); err == nil {
			out.KV = &kv
		}
	case ceph.LogMessage:
		var log cephmon.LogBatch
		if log, err = mon.DecodeMonLog(m, limit); err == nil {
			out.Log = &log
		}
	case ceph.MonCommandReplyMessage, ceph.MonGetVersionReplyMessage, ceph.LogAckMessage, ceph.ConfigMessage:
		var r daemoncore.MonitorReply
		if r, err = daemoncore.DecodeMonitorReply(m, limit); err == nil {
			out.CommandReply, out.MapVersion = r.Command, r.MapVersion
			out.LogAck, out.Config = r.LogAck, r.Config
		}
	}
	if err != nil {
		return ControlMessage{}, fmt.Errorf("ceph: MGR role message type %d refused: %w", m.Type, err)
	}
	return out, nil
}

// Identity returns the admitted identity: the principal mgr.<id>, the
// bare <id> a beacon and the MgrMap carry, and the MON-assigned global ID,
// the daemon's messenger name MGR(GlobalID).
func (d *Daemon) Identity() presence.Identity { return d.core.Identity() }

// State returns a local snapshot without I/O. Its slices are copies.
func (d *Daemon) State() State {
	d.core.Lock()
	defer d.core.Unlock()
	state := State{State: d.core.StateLocked()}
	state.MgrMapEpoch, state.Role, state.StaleMgrMaps, state.NullMgrMaps = d.mgrEpoch, d.role, d.staleMaps, d.nullMaps
	state.Advertised = slices.Clone(d.advertised)
	return state
}

// WaitRotatingKeys waits for a published set of rotating MGR service
// secrets whose Generation exceeds after. ctx bounds only this wait.
func (d *Daemon) WaitRotatingKeys(ctx context.Context, after uint64) (presence.RotatingKeys, error) {
	return d.core.WaitRotatingKeys(ctx, after)
}

// Next returns the session's oldest undelivered inbound message. After the
// session ended and its queue drained it returns ErrMonitorExpired with
// the session's cause. ctx bounds only this wait.
func (m *MonitorSession) Next(ctx context.Context) (ControlMessage, error) {
	return m.monitor.Next(ctx)
}

// Features returns this session's negotiated mask.
func (m *MonitorSession) Features() uint64 { return m.monitor.Features() }

// Subscribe adds or updates up to 64 distinct named items on this session.
// Reissue subscriptions after reconnect. A MON can ignore unauthorized items.
// Invalid content matches ceph.ErrDaemonClientContent before sending.
func (m *MonitorSession) Subscribe(ctx context.Context, items []cephmon.SubscribeItem) error {
	return m.monitor.Subscribe(ctx, items, nil)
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
	return s.monitor.SendLog(ctx, entries, nil)
}

// SendCommand writes a raw MON command of 1 to 1024 strings and optional
// input under the daemon's FSID. Choose a distinct nonzero transaction for
// each outstanding request. Next delivers the signed result in CommandReply,
// output in Data and the header TID in Transaction, even for unknown TIDs.
// Keep cmd and input unchanged until return. Content refusals match
// ceph.ErrDaemonClientContent.
// A nil return confirms only the write. A send error matching messenger.ErrNotSent
// means nothing was written. A messenger.OutcomeUnknownError or session loss
// before the reply leaves execution uncertain. No request is replayed.
// An expiry error from Next says nothing about a previous send.
func (m *MonitorSession) SendCommand(ctx context.Context, transaction uint64, cmd []string, input []byte) error {
	return m.monitor.SendCommand(ctx, transaction, cmd, input, nil)
}

// QueryMapVersion writes a query for osdmap, monmap, mdsmap or fsmap.
// The caller's transaction is both header TID and payload handle. Next
// delivers the range in MapVersion with that Transaction. A mismatched
// handle or inverted range ends the session. SendCommand's write outcomes
// and caller responsibility for correlation apply here too. Invalid names
// match ceph.ErrDaemonClientContent.
func (m *MonitorSession) QueryMapVersion(ctx context.Context, transaction uint64, what string) error {
	return m.monitor.QueryMapVersion(ctx, transaction, what, nil)
}

// SendBeacon writes one MMgrBeacon with this daemon's global ID, name and
// FSID on this MON session only. An expired handle returns ErrMonitorExpired.
// A write that never started returns messenger.ErrNotSent. A failed or
// abandoned write after it started returns messenger.OutcomeUnknownError.
// Success means a complete local write. MON never acknowledges a beacon,
// and an unchanged beacon need not change the map. A frame-size violation
// is messenger.ErrLimitExceeded.
func (m *MonitorSession) SendBeacon(ctx context.Context, beacon Beacon) error {
	d := m.daemon

	limit := d.core.Options().MaxFrameSize
	identity := d.core.Identity()
	nameBytes := len(identity.Name)
	if beaconLowerBound(beacon, nameBytes)+message.HeaderSize > uint64(limit) {
		return daemon.NotSent(fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit))
	}
	content := cephmaps.MgrBeacon{
		Available: beacon.Available, ServerAddresses: slices.Clone(beacon.Addresses), Features: beacon.Features,
		Metadata: beacon.Metadata, Services: beacon.Services, Modules: beacon.Modules, Commands: beacon.Commands,
	}
	for _, client := range beacon.Clients {
		content.Clients = append(content.Clients, cephmaps.MgrClient{Name: client.Name, Addresses: slices.Clone(client.Addresses)})
	}
	content.GlobalID, content.Name, content.FSID = identity.GlobalID, identity.Name, identity.FSID
	message, err := maps.EncodeMgrBeacon(content, limit)
	if err != nil {
		return daemon.NotSent(err)
	}
	if message.FrameSize() > uint64(limit) {
		return daemon.NotSent(fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit))
	}
	if err := m.monitor.Send(ctx, message); err != nil {
		return err
	}
	d.core.Lock()
	d.advertised = slices.Clone(beacon.Addresses)
	d.core.Unlock()
	return nil
}

// managerAddressSize is the encoded size of one entity_addr_t
// (ceph.Address.Encode): marker, 1/1 envelope, type, nonce and the sockaddr
// bufferlist, empty for an address without an endpoint, 16 bytes for IPv4
// and 28 for IPv6. Its minimum is 19 bytes.
func managerAddressSize(a ceph.Address) uint64 {
	switch {
	case !a.Endpoint.IsValid():
		return 19
	case a.Endpoint.Addr().Is4():
		return 19 + 16
	}
	return 19 + 28
}

// managerAddressesSize is an encoded address vector: marker, count and
// each address.
func managerAddressesSize(addresses []ceph.Address) uint64 {
	n := uint64(1 + 4)
	for _, a := range addresses {
		n += managerAddressSize(a)
	}
	return n
}

// beaconLowerBound is at most the front size of the MMgrBeacon b encodes
// to (maps.EncodeMgrBeacon) for a daemon name of nameBytes. It walks the
// encoder's whole field list and reads only lengths and counts, so
// SendBeacon refuses an oversized beacon before it converts, copies or
// sorts anything. Every element of every collection is counted with at
// least its constant encoded minimum, and exactly unless noted:
//
//   - fixed: Paxos prefix 18, gid 8, available 1, fsid 16, features 8,
//     name 4 + nameBytes;
//   - Addresses: 5 + each address (managerAddressSize, at least 19);
//   - Commands: 4 + each 42 + its four strings (1/1 envelope, five strings,
//     flags);
//   - Metadata, Services: 4 + each entry 8 + key and value;
//   - Modules: 4 + each 19 + name and error string, and its Options map:
//     4 + each entry 52 + key, name, default, min, max, the two
//     descriptions, and its three sets;
//   - the module-name set and each option set (EnumAllowed, Tags,
//     SeeAlso): 4 + the longest entry's 4 + length when not empty. A set's
//     repeats encode to nothing, so a set cannot be counted exactly without
//     deduplicating it; the encoder charges the distinct entries of every
//     set against the frame limit as it indexes them (maps.EncodeMgrBeacon),
//     so a set's scratch never exceeds the bytes that can fit;
//   - Clients: two counts 4 + 4, and each client 4 + name and its address
//     vector (5 + each address).
//
// The encoded front is checked exactly afterwards.
func beaconLowerBound(b Beacon, nameBytes int) uint64 {
	str := func(v string) uint64 { return 4 + uint64(len(v)) }
	set := func(values []string) uint64 {
		if len(values) == 0 {
			return 4
		}
		longest := 0
		for _, v := range values {
			longest = max(longest, len(v))
		}
		return 4 + 4 + uint64(longest)
	}
	pairs := func(m map[string]string) uint64 {
		n := uint64(4)
		for k, v := range m {
			n += str(k) + str(v)
		}
		return n
	}
	n := uint64(18) + 8 + 1 + 4 + uint64(nameBytes) + 16 + 8
	n += managerAddressesSize(b.Addresses)
	n += 4
	for _, c := range b.Commands {
		n += 6 + str(c.Command) + str(c.Help) + str(c.Module) + str(c.Permissions) + str("cli,rest") + 8
	}
	n += pairs(b.Metadata) + pairs(b.Services)
	n += 4
	longest := 0
	for _, m := range b.Modules {
		longest = max(longest, len(m.Name))
		n += 6 + str(m.Name) + 1 + str(m.ErrorString) + 4
		for key, o := range m.Options {
			n += str(key) + 6 + str(o.Name) + 1 + 1 + 4 + str(o.DefaultValue) + str(o.Min) + str(o.Max) +
				set(o.EnumAllowed) + str(o.Description) + str(o.LongDescription) + set(o.Tags) + set(o.SeeAlso)
		}
	}
	n += 4 // module-name set count
	if len(b.Modules) > 0 {
		n += 4 + uint64(longest)
	}
	n += 4 + 4
	for _, c := range b.Clients {
		n += str(c.Name) + managerAddressesSize(c.Addresses)
	}
	return n
}

// Close is idempotent: it ends the MON session, every listener with its
// sessions (presence.Listener.Close) and the worker, and waits for them. It sends
// no unregistering message; stock MON drops the daemon after its beacon
// grace. A daemon that fails closes its listeners' sockets too.
func (d *Daemon) Close() error { return d.core.Close() }

// Listen starts accepting MON, MDS, MGR, OSD and CLIENT sessions on
// options.Listener. Drain every peer allowed by Authorize. A reconnect
// from the same MON address vector does not displace an earlier session
// as it does on a stock MGR. Use PeerIdentity.Generation to distinguish
// sessions and close superseded peers. MON ranks and MDS numeric names
// are peer claims.
// The daemon's rotating MGR secrets verify each authorizer, so a peer can
// be admitted only once WaitRotatingKeys has returned a set holding its
// ticket's secret ID. Closing the daemon closes the listener and waits for
// its workers: a Listen racing the daemon's Close or failure either returns
// messenger.ErrClosed or a listener that the daemon has closed, never one whose
// worker outlives the daemon's Close.
func (d *Daemon) Listen(options presence.ListenerOptions) (presence.Listener, error) {
	gid := d.core.Identity().GlobalID
	role := daemoncore.ListenerRole{
		Self: uint8(ceph.EntityTypeMgr), ServerID: func() uint64 { return gid },
		Peers: map[uint8]messenger.AcceptPeerFeatures{
			uint8(ceph.EntityTypeMon):    {Supported: policy.MgrMonPeerFeatures, Required: policy.MgrMonPeerRequiredFeatures},
			uint8(ceph.EntityTypeMDS):    {Supported: policy.MgrMDSPeerFeatures, Required: policy.MgrMDSPeerRequiredFeatures},
			uint8(ceph.EntityTypeMgr):    {Supported: policy.MgrMgrPeerFeatures, Required: policy.MgrMgrPeerRequiredFeatures},
			uint8(ceph.EntityTypeOSD):    {Supported: policy.MgrOSDPeerFeatures, Required: policy.MgrOSDPeerRequiredFeatures},
			uint8(ceph.EntityTypeClient): {Supported: policy.MgrClientPeerFeatures, Required: policy.MgrClientPeerRequiredFeatures},
		},
	}
	core := d.core.Options()
	host := daemoncore.ListenerHost{
		Verifier: policy.ServiceVerifier(ceph.EntityTypeMgr, d.core.RotatingKey), GlobalSeq: d.core.NextGlobalSeq,
		KeepaliveInterval: core.KeepaliveInterval, KeepaliveTimeout: core.KeepaliveTimeout, MaxFrameSize: core.MaxFrameSize,
		Acceptor: d.core.Register,
	}
	l, err := daemoncore.Listen(host, options, role)
	if err != nil {
		return nil, err
	}
	if hooks := d.core.Hooks(); hooks != nil && hooks.AfterListenerPublished != nil {
		hooks.AfterListenerPublished(l)
	}
	return l, nil
}
