package mgr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"time"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MGR daemon-role MON control channel.
//
// A Daemon is the MON side of a manager implementation above this
// library: it authenticates a named mgr.<id> principal to stock MON as the
// MGR entity type, keeps the MON-assigned global ID, subscribes to mgrmap,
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
// Native reference (ceph/ceph/blob/v20.2.4/): src/mgr/MgrStandby.cc (want
// keys MON|OSD|MDS|MGR, mgrmap subscription, messenger name MGR(global ID),
// beacon content and activation by comparing MgrMap.active_gid with the
// MON-issued global ID), src/mon/MonClient.cc (in-session ticket renewal and
// rotating-secret refresh), src/mon/MgrMonitor.cc (beacon handling, the
// direct null map) and src/mon/MgrMap.h.

// ErrMapOverflow ends the Daemon if any one MON session's inbox
// exceeds MaxBufferedMaps. Dropping an event could hide an active/standby
// transition, so the daemon fails instead. Accepted events still drain.
var ErrMapOverflow = errors.New("ceph: MGR daemon map buffer exceeded")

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
	// SubscribeDigest adds the mgrdigest subscription an active native MGR
	// holds; NextDigest then returns the latest MMgrDigest.
	SubscribeDigest bool
	// ServiceTicketTTL is the cluster's auth_service_ticket_ttl, which the
	// native rotating-secret refresh rule reads from its own configuration.
	// Zero selects the native default of one hour. It must be the value the
	// MONs run with, which a ceph.conf setting can make differ from the
	// central configuration database. A larger value delays each refresh up
	// to 30 s after the held current key expired, so the MON can rotate past
	// the held set and issue service tickets under a secret ID it lacks.
	ServiceTicketTTL time.Duration
	// MaxBufferedMaps bounds undelivered MgrMap events separately for
	// each MON session (default 64, at most 4096). See ErrMapOverflow.
	MaxBufferedMaps int
	// MaxInboundBytes bounds each dialed MGR queue, admitting one frame
	// even if its decoded cost exceeds the bound. Zero selects 64 MiB.
	// The effective limit must be between MaxFrameSize and 1 GiB.
	MaxInboundBytes   int
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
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
// Ordinary epochs increase strictly within a MON session. A replacement
// session can deliver the current epoch again, but never an older one.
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
type Daemon struct {
	instance        *messenger.Instance
	generations     atomic.Uint64
	inboundLimit    uint64
	core            *daemoncore.Daemon
	subscribeDigest bool
	maxBufferedMaps int

	// Guarded by the core's lock.
	mgrEpoch  uint32
	role      Role
	staleMaps uint64
	nullMaps  uint64

	advertised []ceph.Address
}

// presenceRole is the MGR role's part of its MON control channel: the plain MON
// handshake, the monmap and mgrmap subscription (and mgrdigest when
// selected), and the MgrMap and MMgrDigest deliveries.
type presenceRole struct{ daemon *Daemon }

func (r presenceRole) MonitorIdentity() (daemoncore.MonitorIdentity, bool) {
	return daemoncore.MonitorIdentity{}, false
}

func (r presenceRole) MonitorSubscribe(hostname string, limit uint32) (message.Message, error) {
	items := mon.ControlItems()
	if r.daemon.subscribeDigest {
		items = append(items, cephmon.SubscribeItem{What: "mgrdigest"})
	}
	return mon.SubscribeItems(items, hostname, limit)
}

func (r presenceRole) MonitorInbound(admission *daemoncore.Admission, _ *messenger.Transport) daemoncore.Delivery {
	h := &monSession{daemon: r.daemon, admission: admission}
	return daemoncore.Delivery{Queue: h, Deliver: h.handle, Release: h.release}
}

// Dial authenticates options.Identity to a MON as the MGR entity
// type, requesting the native MgrStandby tickets (MON, OSD, MDS, MGR and
// AUTH), and returns once a MonMap with a Tentacle minimum release and the
// expected FSID has arrived on that session. It subscribes to monmap and
// mgrmap (and mgrdigest when selected) and requests the rotating MGR
// secrets without waiting for them (WaitRotatingKeys). ctx bounds setup only.
//
// Afterwards a worker renews tickets in session (MAuth with the handshake's
// server challenge) when any ticket passes its renewal time, refreshes the
// rotating secrets by the native rule, and on MON loss reconnects to a seed
// or MonMap MON presenting the same global ID and AUTH ticket. An MAuth the
// MON leaves unanswered for KeepaliveTimeout counts as MON loss. These causes
// end the daemon instead, whether they arrive while a session is admitted or
// while it is established, and State reports them: an explicit MON
// rejection (ceph.AuthenticationError), a different global ID
// (presence.ErrIdentityChanged), a MonMap whose minimum release is earlier
// than Tentacle or whose FSID differs from the expected or first
// authenticated one, a MonMap or MgrMap that does not decode, and
// ErrMapOverflow. A cause of a session that was already replaced is
// ignored. No beacon is sent on the caller's behalf, also not after
// reconnection.
func Dial(ctx context.Context, options Options) (*Daemon, error) {
	if err := ctx.Err(); err != nil {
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
	if options.MaxBufferedMaps == 0 {
		options.MaxBufferedMaps = 64
	}
	if options.MaxBufferedMaps < 1 || options.MaxBufferedMaps > 4096 {
		return nil, errors.New("ceph: MaxBufferedMaps must be between 1 and 4096")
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
	d := &Daemon{instance: instance, inboundLimit: limit, subscribeDigest: options.SubscribeDigest, maxBufferedMaps: options.MaxBufferedMaps}
	if d.core, err = daemoncore.New(ctx, core, auth, presenceRole{d}); err != nil {
		return nil, err
	}
	if err := d.core.Start(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

// monSession is the MGR role's delivery of one MON session.
type monSession struct {
	events    []MapEvent
	lastEpoch uint32 // Last ordinary map enqueued for this session.
	digest    *control.ClusterDigest
	daemon    *Daemon
	admission *daemoncore.Admission
	released  bool // The session was published; guarded by the core's lock.
	buffered  *cephmaps.Mgr
}

// release delivers a MgrMap that arrived before admission. Core lock held.
func (h *monSession) release() {
	h.released = true
	if h.buffered != nil {
		m := *h.buffered
		h.buffered = nil
		// Overflow already records the terminal cause and fails the core.
		_ = h.acceptMgrMapLocked(m, h.admission.Generation)
	}
}

func (h *monSession) handle(m message.Message) error {
	d := h.daemon
	core := d.core
	switch m.Type {
	case ceph.MgrMapMessage:
		if err := connect.ValidateMapMessageHeader(m); err != nil {
			return err
		}
		mgr, err := maps.DecodeMgr(m.Front, h.admission.MaxFrameSize)
		if err != nil {
			return &presence.TerminalError{Err: fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, err)}
		}
		core.Lock()
		defer core.Unlock()
		if !core.OwnsLocked(h.admission.Session) {
			return nil
		}
		if !h.released {
			if h.buffered == nil || mgr.Epoch == maps.NullMgrEpoch || mgr.Epoch > h.buffered.Epoch {
				h.buffered = &mgr
			}
			return nil
		}
		return h.acceptMgrMapLocked(mgr, h.admission.Generation)
	case ceph.MgrDigestMessage:
		digest, err := mgrproto.DecodeDigest(m, h.admission.MaxFrameSize)
		if err != nil {
			return err
		}
		core.Lock()
		if core.OwnsLocked(h.admission.Session) {
			h.digest = &control.ClusterDigest{MonStatus: digest.MonStatus, Health: digest.Health}
			core.SignalLocked()
		}
		core.Unlock()
	}
	return nil
}

// acceptMgrMapLocked applies the delivery rules of MapEvent. The caller holds the core lock.
func (h *monSession) acceptMgrMapLocked(m cephmaps.Mgr, generation uint64) error {
	d := h.daemon
	null := m.Epoch == maps.NullMgrEpoch
	if !null && (m.Epoch < d.mgrEpoch || m.Epoch <= h.lastEpoch) {
		d.staleMaps++
		return nil
	}
	if len(h.events) >= d.maxBufferedMaps {
		d.core.RecordFailureLocked(ErrMapOverflow)
		go d.core.Fail(ErrMapOverflow)
		return ErrMapOverflow
	}
	event := MapEvent{Map: presence.NewManagerMap(m), Null: null, MonitorGeneration: generation}
	gid := d.core.IdentityLocked().GlobalID
	if !null {
		d.mgrEpoch, h.lastEpoch = m.Epoch, m.Epoch
		switch {
		case gid != 0 && m.GlobalID == gid:
			event.Role = RoleActive
		case slices.ContainsFunc(m.Standbys, func(s cephmaps.Standby) bool { return s.GlobalID == gid }):
			event.Role = RoleStandby
		}
	} else {
		d.nullMaps++
	}
	d.role = event.Role
	h.events = append(h.events, event)
	d.core.SignalLocked()
	return nil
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

// NextMgrMap returns the oldest undelivered MgrMap event on this session. Accepted events
// drain before ErrMonitorExpired. ctx bounds only this wait; a canceled
// wait consumes nothing. Cancellation is decided under the core lock
// immediately before the dequeue, so an event published after ctx ends,
// even one published while this call waits for the lock, stays queued.
func (m *MonitorSession) NextMgrMap(ctx context.Context) (MapEvent, error) {
	d := m.daemon
	h := m.inbox

	for {
		if err := ctx.Err(); err != nil {
			return MapEvent{}, err
		}
		d.core.Lock()
		if err := ctx.Err(); err != nil {
			d.core.Unlock()
			return MapEvent{}, err
		}
		if len(h.events) > 0 {
			event := h.events[0]
			h.events = h.events[1:]
			d.core.Unlock()
			return event, nil
		}
		err, changed := d.core.TerminalLocked(), d.core.ChangedLocked()
		if err != nil {
			err = expired(err)
		} else if !d.core.OwnsLocked(m.monitor.Session()) {
			cause := m.monitor.Session().Err()
			if cause == nil {
				cause = messenger.ErrClosed
			}
			err = expired(cause)
		}
		d.core.Unlock()
		if err != nil {
			return MapEvent{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MapEvent{}, ctx.Err()
		}
	}
}

// NextDigest returns the latest unread MMgrDigest on this session of a SubscribeDigest
// daemon. A newer digest replaces an unread one. Once drained, the ended session returns ErrMonitorExpired. ctx bounds only this wait;
// a canceled wait consumes nothing. As in NextMgrMap, cancellation is
// decided under the core lock immediately before the digest is taken.
func (m *MonitorSession) NextDigest(ctx context.Context) (control.ClusterDigest, error) {
	d := m.daemon
	h := m.inbox

	if !d.subscribeDigest {
		return control.ClusterDigest{}, errors.New("ceph: MGR daemon has no digest subscription")
	}
	for {
		if err := ctx.Err(); err != nil {
			return control.ClusterDigest{}, err
		}
		d.core.Lock()
		if err := ctx.Err(); err != nil {
			d.core.Unlock()
			return control.ClusterDigest{}, err
		}
		if h.digest != nil {
			digest := *h.digest
			h.digest = nil
			d.core.Unlock()
			return digest, nil
		}
		err, changed := d.core.TerminalLocked(), d.core.ChangedLocked()
		if err != nil {
			err = expired(err)
		} else if !d.core.OwnsLocked(m.monitor.Session()) {
			cause := m.monitor.Session().Err()
			if cause == nil {
				cause = messenger.ErrClosed
			}
			err = expired(cause)
		}
		d.core.Unlock()
		if err != nil {
			return control.ClusterDigest{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return control.ClusterDigest{}, ctx.Err()
		}
	}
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
	d.core.Lock()
	nameBytes := len(d.core.IdentityLocked().Name)
	d.core.Unlock()
	if beaconLowerBound(beacon, nameBytes)+41 > uint64(limit) {
		return fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit)
	}
	content := cephmaps.MgrBeacon{
		Available: beacon.Available, ServerAddresses: slices.Clone(beacon.Addresses), Features: beacon.Features,
		Metadata: beacon.Metadata, Services: beacon.Services, Modules: beacon.Modules, Commands: beacon.Commands,
	}
	for _, client := range beacon.Clients {
		content.Clients = append(content.Clients, cephmaps.MgrClient{Name: client.Name, Addresses: slices.Clone(client.Addresses)})
	}
	d.core.Lock()
	identity := d.core.IdentityLocked()
	content.GlobalID, content.Name, content.FSID = identity.GlobalID, identity.Name, d.core.FSIDLocked()
	d.core.Unlock()
	message, err := maps.EncodeMgrBeacon(content, limit)
	if err != nil || uint64(len(message.Front))+41 > uint64(limit) {
		return fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit)
	}
	if err := m.monitor.Send(ctx, message, nil); err != nil {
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

// mgrBeaconLowerBound is at most the front size of the MMgrBeacon b encodes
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
