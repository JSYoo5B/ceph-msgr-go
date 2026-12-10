package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MGR daemon-role MON control channel (protocol stage 3, SPEC.md "Protocol
// stages").
//
// A MgrDaemon is the MON side of a manager implementation above this
// library: it authenticates a named mgr.<id> principal to stock MON as the
// MGR entity type, keeps the MON-assigned global ID, subscribes to mgrmap,
// carries the consumer's beacons and reports (mgr_report.go), delivers
// MgrMaps with this daemon's role in them, and holds the principal's
// rotating MGR service secrets. The
// consumer decides availability, what the beacon advertises and what work
// an active or standby daemon does; stock MON stays the authority that
// selects the active daemon, publishes the map and issues keys. Listen
// (daemon_listener.go) accepts stock OSD sessions with those secrets; the
// addresses a beacon advertises are caller input either way, and the
// bound listener address is reported by the listener, not here.
//
// Native reference (ceph/ceph/blob/v20.2.4/): src/mgr/MgrStandby.cc (want
// keys MON|OSD|MDS|MGR, mgrmap subscription, messenger name MGR(global ID),
// beacon content and activation by comparing MgrMap.active_gid with the
// MON-issued global ID), src/mon/MonClient.cc (in-session ticket renewal and
// rotating-secret refresh), src/mon/MgrMonitor.cc (beacon handling, the
// direct null map) and src/mon/MgrMap.h.

// ErrMgrMapOverflow ends a MgrDaemon whose undelivered MgrMap events
// exceeded MaxBufferedMaps. Dropping an event could hide an active/standby
// transition, so the daemon fails instead. Accepted events still drain.
var ErrMgrMapOverflow = errors.New("ceph: MGR daemon map buffer exceeded")

// MgrDaemonOptions configures DialMgrDaemon. Fields mean what they mean on
// DaemonOptions unless stated otherwise.
type MgrDaemonOptions struct {
	Monitors []string
	// Identity is the programmatic mgr.<id> principal; Key is its secret.
	// Text keyrings and configuration files stay with the consumer.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	ExpectedFSID   string
	// Hostname is sent with subscriptions, as on Options.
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
	// MaxBufferedMaps bounds undelivered MgrMap events (default 64, at most
	// 4096); see ErrMgrMapOverflow.
	MaxBufferedMaps   int
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
}

// ManagerAddress is one entity_addr_t of a MgrMap or beacon address vector:
// type (1 msgr1, 2 msgr2), nonce, endpoint and IPv6 flow/scope, in wire form.
// An invalid Endpoint is an address without a socket address.
type ManagerAddress struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}

// MgrCommandDescriptor is one MonCommand a beacon advertises. The strings
// are raw descriptors; the library neither parses nor executes them.
type MgrCommandDescriptor struct {
	Command, Help, Module, Permissions string
	Flags                              uint64
}

// MgrBeaconClient is a RADOS client a beacon reports for blocklisting.
type MgrBeaconClient struct {
	Name      string
	Addresses []ManagerAddress
}

// MgrBeacon is the consumer's beacon content. Native standby sends
// Available false with no Addresses; an active daemon sends the addresses
// stock OSDs then select from the published map. Commands are what native
// MGR includes in its first available beacon. Every field is carried
// unmodified except that Ceph's set and map encodings sort and deduplicate
// (see maps.EncodeMgrBeacon).
type MgrBeacon struct {
	Available bool
	Addresses []ManagerAddress // Advertised server addresses, in this order.
	Modules   []control.ManagerModule
	Commands  []MgrCommandDescriptor
	Metadata  map[string]string
	Services  map[string]string
	Features  uint64 // mgr_features
	Clients   []MgrBeaconClient
}

// MgrRole is this daemon's place in one MgrMap, decided by stock MON.
type MgrRole uint8

const (
	// MgrRoleAbsent: the map names this global ID neither active nor standby.
	MgrRoleAbsent MgrRole = iota
	// MgrRoleStandby: the global ID is a standby of the map.
	MgrRoleStandby
	// MgrRoleActive: the map's active_gid is this global ID. Available is
	// separate and follows a later available beacon.
	MgrRoleActive
)

// MgrMapStandby is one StandbyInfo of a MgrMap.
type MgrMapStandby struct {
	Name     string
	GlobalID uint64
	Modules  []control.ManagerModule
	Features uint64
}

// ManagerMap is a complete decoded modern MgrMap. ActiveAddresses is the
// exact active_addrs vector, every type and order included.
type ManagerMap struct {
	Epoch                uint32
	ActiveGlobalID       uint64
	ActiveName           string
	Available            bool
	ActiveAddresses      []ManagerAddress
	Standbys             []MgrMapStandby
	EnabledModules       []string
	Services             map[string]string
	AvailableModules     []control.ManagerModule
	ActiveChange         [2]uint32 // utime_t seconds and nanoseconds
	AlwaysOnModules      map[uint32][]string
	ActiveFeatures       uint64
	LastFailureOSDEpoch  uint32
	Clients              []MgrBeaconClient
	Flags                uint64
	ForceDisabledModules []string
}

// MgrMapEvent is one accepted MgrMap with this daemon's role in it.
//
// Ordinary maps are delivered in strictly increasing epoch order: a map
// whose epoch does not exceed the last delivered ordinary epoch, such as
// the current map a new MON session sends again, is not delivered and never
// rolls the daemon back. Null is the MON's direct null MgrMap
// (MgrMap::create_null_mgrmap, epoch 2^32-1) answering a beacon that claimed
// availability without this global ID being the pending active daemon. It
// is delivered with Role MgrRoleAbsent so the consumer stops active work;
// it does not raise the delivered epoch, so later ordinary maps are still
// delivered. MonitorGeneration identifies the MON session that delivered it.
type MgrMapEvent struct {
	Map               ManagerMap
	Null              bool
	Role              MgrRole
	MonitorGeneration uint64
}

// MgrDaemonState is a local point-in-time view. It performs no I/O and holds
// no secrets. Its DaemonState is the MON control channel's; RotatingKeys
// are the held rotating MGR service secrets.
type MgrDaemonState struct {
	DaemonState
	// MgrMapEpoch is the last delivered ordinary epoch. StaleMgrMaps and
	// NullMgrMaps count maps not delivered as ordinary maps.
	MgrMapEpoch  uint32
	Role         MgrRole
	StaleMgrMaps uint64
	NullMgrMaps  uint64
	// Advertised is the address vector of the last beacon queued; a
	// listener's bound address is its own state (Listener.State).
	Advertised []ManagerAddress
}

// MgrDaemon is one MGR daemon identity's MON control channel. Its methods are
// safe for concurrent use. Close releases its connection and worker.
type MgrDaemon struct {
	core            *Daemon
	subscribeDigest bool
	maxBufferedMaps int

	// Guarded by the core's lock.
	mgrEpoch   uint32
	role       MgrRole
	staleMaps  uint64
	nullMaps   uint64
	events     []MgrMapEvent
	digest     *control.ClusterDigest
	advertised []ManagerAddress
}

// mgrRole is the MGR role's part of its MON control channel: the plain MON
// handshake, the monmap and mgrmap subscription (and mgrdigest when
// selected), and the MgrMap and MMgrDigest deliveries.
type mgrRole struct{ daemon *MgrDaemon }

func (r mgrRole) MonitorIdentity() (policy.DaemonIdentity, bool) {
	return policy.DaemonIdentity{}, false
}

func (r mgrRole) MonitorSubscribe(hostname string, _ uint32) (message.Message, error) {
	subscribe := mon.Subscribe(0, 0, hostname)
	if r.daemon.subscribeDigest {
		subscribe = mon.DigestSubscribe(hostname)
	}
	return subscribe, nil
}

func (r mgrRole) MonitorInbound(admission *MonitorAdmission, _ *messenger.Transport) MonitorDelivery {
	h := &mgrSession{daemon: r.daemon, admission: admission}
	return MonitorDelivery{Deliver: h.handle, Release: h.release}
}

// DialMgrDaemon authenticates options.Identity to a MON as the MGR entity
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
// (ErrDaemonIdentityChanged), a MonMap whose minimum release is earlier
// than Tentacle or whose FSID differs from the expected or first
// authenticated one, a MonMap or MgrMap that does not decode, and
// ErrMgrMapOverflow. A cause of a session that was already replaced is
// ignored. No beacon is sent on the caller's behalf, also not after
// reconnection.
func DialMgrDaemon(ctx context.Context, options MgrDaemonOptions) (*MgrDaemon, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	core := DaemonOptions{
		Monitors: options.Monitors, Identity: options.Identity, Key: options.Key, ConnectionMode: options.ConnectionMode,
		ExpectedFSID: options.ExpectedFSID, Hostname: options.Hostname, ServiceTicketTTL: options.ServiceTicketTTL,
		ConnectTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize, DialContext: options.DialContext,
	}
	if err := checkDaemonOptions(&core); err != nil {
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
	d := &MgrDaemon{subscribeDigest: options.SubscribeDigest, maxBufferedMaps: options.MaxBufferedMaps}
	if d.core, err = newDaemon(ctx, core, auth, mgrRole{d}); err != nil {
		return nil, err
	}
	if err := d.core.start(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

// mgrSession is the MGR role's delivery of one MON session.
type mgrSession struct {
	daemon    *MgrDaemon
	admission *MonitorAdmission
	released  bool // The session was published; guarded by the core's lock.
	buffered  *maps.Mgr
}

// release delivers a MgrMap that arrived before admission. Core lock held.
func (h *mgrSession) release() {
	h.released = true
	if h.buffered != nil {
		m := *h.buffered
		h.buffered = nil
		h.daemon.acceptMgrMapLocked(m, h.admission.Generation)
	}
}

func (h *mgrSession) handle(m message.Message) error {
	d := h.daemon
	core := d.core
	switch m.Type {
	case ceph.MgrMapMessage:
		if err := connect.ValidateMapMessageHeader(m); err != nil {
			return err
		}
		mgr, err := maps.DecodeMgr(m.Front)
		if err != nil {
			return &daemonTerminal{fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, err)}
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
		return d.acceptMgrMapLocked(mgr, h.admission.Generation)
	case ceph.MgrDigestMessage:
		digest, err := mgr.DecodeDigest(m, h.admission.MaxFrameSize)
		if err != nil {
			return err
		}
		core.Lock()
		if core.OwnsLocked(h.admission.Session) {
			d.digest = &control.ClusterDigest{MonStatus: digest.MonStatus, Health: digest.Health}
			core.SignalLocked()
		}
		core.Unlock()
	}
	return nil
}

// acceptMgrMapLocked applies the delivery rules of MgrMapEvent. daemon.mu held.
func (d *MgrDaemon) acceptMgrMapLocked(m maps.Mgr, generation uint64) error {
	null := m.Epoch == maps.NullMgrEpoch
	if !null && m.Epoch <= d.mgrEpoch {
		d.staleMaps++
		return nil
	}
	if len(d.events) >= d.maxBufferedMaps {
		d.core.RecordFailureLocked(ErrMgrMapOverflow)
		go d.core.Fail(ErrMgrMapOverflow)
		return ErrMgrMapOverflow
	}
	event := MgrMapEvent{Map: managerMap(m), Null: null, MonitorGeneration: generation}
	gid := d.core.IdentityLocked().GlobalID
	if !null {
		d.mgrEpoch = m.Epoch
		switch {
		case gid != 0 && m.GlobalID == gid:
			event.Role = MgrRoleActive
		case slices.ContainsFunc(m.Standbys, func(s maps.Standby) bool { return s.GlobalID == gid }):
			event.Role = MgrRoleStandby
		}
	} else {
		d.nullMaps++
	}
	d.role = event.Role
	d.events = append(d.events, event)
	d.core.SignalLocked()
	return nil
}

// Identity returns the admitted identity: the principal mgr.<id>, the
// bare <id> a beacon and the MgrMap carry, and the MON-assigned global ID,
// the daemon's messenger name MGR(GlobalID).
func (d *MgrDaemon) Identity() DaemonIdentity { return d.core.Identity() }

// State returns a local snapshot without I/O. Its slices are copies.
func (d *MgrDaemon) State() MgrDaemonState {
	d.core.Lock()
	defer d.core.Unlock()
	state := MgrDaemonState{DaemonState: d.core.StateLocked()}
	state.MgrMapEpoch, state.Role, state.StaleMgrMaps, state.NullMgrMaps = d.mgrEpoch, d.role, d.staleMaps, d.nullMaps
	state.Advertised = slices.Clone(d.advertised)
	return state
}

// WaitRotatingKeys waits for a published set of rotating MGR service
// secrets whose Generation exceeds after. ctx bounds only this wait.
func (d *MgrDaemon) WaitRotatingKeys(ctx context.Context, after uint64) (RotatingKeys, error) {
	return d.core.WaitRotatingKeys(ctx, after)
}

// NextMgrMap returns the oldest undelivered MgrMap event. Accepted events
// drain before the terminal cause. ctx bounds only this wait; a canceled
// wait consumes nothing. Cancellation is decided under daemon.mu
// immediately before the dequeue, so an event published after ctx ends,
// even one published while this call waits for the lock, stays queued.
func (d *MgrDaemon) NextMgrMap(ctx context.Context) (MgrMapEvent, error) {
	for {
		if err := ctx.Err(); err != nil {
			return MgrMapEvent{}, err
		}
		d.core.Lock()
		if err := ctx.Err(); err != nil {
			d.core.Unlock()
			return MgrMapEvent{}, err
		}
		if len(d.events) > 0 {
			event := d.events[0]
			d.events = d.events[1:]
			d.core.Unlock()
			return event, nil
		}
		err, changed := d.core.TerminalLocked(), d.core.ChangedLocked()
		d.core.Unlock()
		if err != nil {
			return MgrMapEvent{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MgrMapEvent{}, ctx.Err()
		}
	}
}

// NextDigest returns the latest unread MMgrDigest of a SubscribeDigest
// daemon; a newer digest replaces an unread one. ctx bounds only this wait;
// a canceled wait consumes nothing. As in NextMgrMap, cancellation is
// decided under daemon.mu immediately before the digest is taken.
func (d *MgrDaemon) NextDigest(ctx context.Context) (control.ClusterDigest, error) {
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
		if d.digest != nil {
			digest := *d.digest
			d.digest = nil
			d.core.Unlock()
			return digest, nil
		}
		err, changed := d.core.TerminalLocked(), d.core.ChangedLocked()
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

// SendBeacon queues one MMgrBeacon with this daemon's global ID, name and
// FSID on the current MON session, waiting under ctx for one to be ready.
// ctx bounds only that wait and queue admission: once SendBeacon returns
// nil, canceling ctx no longer discards the beacon, which the session writer
// sends in order unless the session fails first. Success is not MON
// acceptance: MON never acknowledges a beacon, and an unchanged beacon need
// not change the map. A frame-size violation is messenger.ErrLimitExceeded.
func (d *MgrDaemon) SendBeacon(ctx context.Context, beacon MgrBeacon) error {
	limit := d.core.Options().MaxFrameSize
	d.core.Lock()
	nameBytes := len(d.core.IdentityLocked().Name)
	d.core.Unlock()
	if mgrBeaconLowerBound(beacon, nameBytes)+41 > uint64(limit) {
		return fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit)
	}
	content := maps.MgrBeacon{
		Available: beacon.Available, ServerAddresses: wireAddresses(beacon.Addresses), Features: beacon.Features,
		Metadata: beacon.Metadata, Services: beacon.Services,
	}
	for _, module := range beacon.Modules {
		content.Modules = append(content.Modules, wireModule(module))
	}
	for _, command := range beacon.Commands {
		content.Commands = append(content.Commands, maps.MgrCommand{Command: command.Command, Help: command.Help, Module: command.Module, Permissions: command.Permissions, Flags: command.Flags})
	}
	for _, client := range beacon.Clients {
		content.Clients = append(content.Clients, maps.MgrClient{Name: client.Name, Addresses: wireAddresses(client.Addresses)})
	}
	for {
		d.core.Lock()
		err, changed := d.core.TerminalLocked(), d.core.ChangedLocked()
		s, ready := d.core.MonitorLocked()
		identity := d.core.IdentityLocked()
		content.GlobalID, content.Name, content.FSID = identity.GlobalID, identity.Name, d.core.FSIDLocked()
		d.core.Unlock()
		if err != nil {
			return err
		}
		if s != nil && ready && s.Err() == nil {
			message, err := maps.EncodeMgrBeacon(content, limit)
			if err != nil || uint64(len(message.Front))+41 > uint64(limit) {
				return fmt.Errorf("ceph: MGR beacon exceeds frame limit: %w", wire.ErrLimit)
			}
			// A beacon's caller commonly cancels its context on return; an
			// ordinary Send would let the writer discard it as abandoned.
			if err := s.SendControl(ctx, message); err != nil {
				return err
			}
			d.core.Lock()
			d.advertised = slices.Clone(beacon.Addresses)
			d.core.Unlock()
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// managerAddressSize is the encoded size of one entity_addr_t
// (ceph.Address.Encode): marker, 1/1 envelope, type, nonce and the sockaddr
// bufferlist, empty for an address without an endpoint, 16 bytes for IPv4
// and 28 for IPv6. Its minimum is 19 bytes.
func managerAddressSize(a ManagerAddress) uint64 {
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
func managerAddressesSize(addresses []ManagerAddress) uint64 {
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
func mgrBeaconLowerBound(b MgrBeacon, nameBytes int) uint64 {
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
// sessions (Listener.Close) and the worker, and waits for them. It sends
// no unregistering message; stock MON drops the daemon after its beacon
// grace. A daemon that fails closes its listeners' sockets too.

// Close is idempotent: it ends the MON session, every listener with its
// sessions (Listener.Close) and the worker, and waits for them. It sends
// no unregistering message; stock MON drops the daemon after its beacon
// grace. A daemon that fails closes its listeners' sockets too.
func (d *MgrDaemon) Close() error { return d.core.Close() }

func wireAddresses(addresses []ManagerAddress) []ceph.Address {
	if addresses == nil {
		return nil
	}
	out := make([]ceph.Address, len(addresses))
	for i, a := range addresses {
		out[i] = ceph.Address{Type: a.Type, Nonce: a.Nonce, Endpoint: a.Endpoint, FlowInfo: a.FlowInfo, ScopeID: a.ScopeID}
	}
	return out
}

func managerAddresses(addresses []ceph.Address) []ManagerAddress {
	if len(addresses) == 0 {
		return nil
	}
	out := make([]ManagerAddress, len(addresses))
	for i, a := range addresses {
		out[i] = ManagerAddress{Type: a.Type, Nonce: a.Nonce, Endpoint: a.Endpoint, FlowInfo: a.FlowInfo, ScopeID: a.ScopeID}
	}
	return out
}

// wireModule converts one beacon module. Its option sets are shared, not
// copied: the beacon encoder only reads them and deduplicates into its own
// bounded index, so repeats are never copied.
func wireModule(module control.ManagerModule) maps.ModuleInfo {
	info := maps.ModuleInfo{Name: module.Name, CanRun: module.CanRun, ErrorString: module.ErrorString}
	if len(module.Options) != 0 {
		info.Options = make(map[string]maps.ModuleOption, len(module.Options))
		for key, o := range module.Options {
			info.Options[key] = maps.ModuleOption{Name: o.Name, Type: o.Type, Level: o.Level, Flags: o.Flags, DefaultValue: o.DefaultValue, Min: o.Min, Max: o.Max, EnumAllowed: o.EnumAllowed, Description: o.Description, LongDescription: o.LongDescription, Tags: o.Tags, SeeAlso: o.SeeAlso}
		}
	}
	return info
}

func managerModules(modules []maps.ModuleInfo) []control.ManagerModule {
	var out []control.ManagerModule
	for _, module := range modules {
		reported := control.ManagerModule{Name: module.Name, CanRun: module.CanRun, ErrorString: module.ErrorString}
		if len(module.Options) != 0 {
			reported.Options = make(map[string]control.ManagerModuleOption, len(module.Options))
			for key, o := range module.Options {
				reported.Options[key] = control.ManagerModuleOption{Name: o.Name, Type: o.Type, Level: o.Level, Flags: o.Flags, DefaultValue: o.DefaultValue, Min: o.Min, Max: o.Max, EnumAllowed: slices.Clone(o.EnumAllowed), Description: o.Description, LongDescription: o.LongDescription, Tags: slices.Clone(o.Tags), SeeAlso: slices.Clone(o.SeeAlso)}
			}
		}
		out = append(out, reported)
	}
	return out
}

func managerMap(m maps.Mgr) ManagerMap {
	out := ManagerMap{
		Epoch: m.Epoch, ActiveGlobalID: m.GlobalID, ActiveName: m.Name, Available: m.Available,
		ActiveAddresses: managerAddresses(m.ActiveAddresses), EnabledModules: slices.Clone(m.EnabledModules),
		AvailableModules: managerModules(m.AvailableModules), ActiveChange: m.ActiveChange,
		ActiveFeatures: m.ActiveFeatures, LastFailureOSDEpoch: m.LastFailureOSDEpoch, Flags: m.Flags,
		ForceDisabledModules: slices.Clone(m.ForceDisabledModules),
	}
	if len(m.Services) != 0 {
		out.Services = make(map[string]string, len(m.Services))
		for k, v := range m.Services {
			out.Services[k] = v
		}
	}
	if len(m.AlwaysOnModules) != 0 {
		out.AlwaysOnModules = make(map[uint32][]string, len(m.AlwaysOnModules))
		for release, modules := range m.AlwaysOnModules {
			out.AlwaysOnModules[release] = slices.Clone(modules)
		}
	}
	for _, s := range m.Standbys {
		out.Standbys = append(out.Standbys, MgrMapStandby{Name: s.Name, GlobalID: s.GlobalID, Modules: managerModules(s.Modules), Features: s.Features})
	}
	for _, c := range m.Clients {
		out.Clients = append(out.Clients, MgrBeaconClient{Name: c.Name, Addresses: managerAddresses(c.Addresses)})
	}
	return out
}

// Listen starts accepting OSD and client sessions on options.Listener as
// this daemon.
// The daemon's rotating MGR secrets verify each authorizer, so a peer can
// be admitted only once WaitRotatingKeys has returned a set holding its
// ticket's secret ID. Closing the daemon closes the listener and waits for
// its workers: a Listen racing the daemon's Close or failure either returns
// messenger.ErrClosed or a listener that the daemon has closed, never one whose
// worker outlives the daemon's Close.
func (d *MgrDaemon) Listen(options ListenerOptions) (*Listener, error) {
	gid := d.core.Identity().GlobalID
	role := ListenerRole{
		Self: uint8(ceph.EntityTypeMgr), Service: ceph.EntityTypeMgr, ServerID: func() uint64 { return gid },
		Peers: map[uint8]messenger.AcceptPeerFeatures{
			uint8(ceph.EntityTypeOSD):    {Supported: policy.MgrOSDPeerFeatures, Required: policy.MgrOSDPeerRequiredFeatures},
			uint8(ceph.EntityTypeClient): {Supported: policy.MgrClientPeerFeatures, Required: policy.MgrClientPeerRequiredFeatures},
		},
	}
	return d.core.Listen(options, role)
}
