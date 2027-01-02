package control

import (
	"errors"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

// State is a local point-in-time view of the client. It contains no credentials
// or ticket contents. Map and identity fields retain their last known values
// across disconnection and Close; readiness does not promise command success.
type State struct {
	Closed     bool
	FSID       ceph.FSID
	GlobalID   uint64 // Authenticated client ID, distinct from Manager.GlobalID.
	Monitor    MonitorState
	Manager    ManagerState
	AuthTicket TicketState
	MgrTicket  TicketState
	MDSTicket  TicketState // Zero unless EnableMDS obtained a service ticket.
	OSDTicket  TicketState // Zero unless EnableOSD obtained a service ticket.
	// AuthRejection copies the first refusal from a recovery attempt in
	// which every MON target explicitly rejected authentication. A successful
	// admission clears it. A partial refusal alone never sets it.
	AuthRejection *ceph.AuthenticationError
	// AddressNonce is the nonce of the client's one address,
	// ip:0/AddressNonce, which every OSD and MDS connection presents until
	// Close, across OSD handle reopens and MDS Messenger resume. The nonce is
	// known from Dial, never zero for a dialed client and never sampled
	// again. The IP is learned later, from the first OSD or MDS connection
	// (see Client), and Address then holds both. A blocklist entry for that
	// exact address, as an MDS eviction or a librbd lock break from a lock
	// record adds, fences every OSD and MDS connection of the client,
	// including later ones and those from another source IP; only a new
	// Client has another address. MON and MGR connections keep an address
	// each; neither daemon fences clients by address.
	AddressNonce uint32
	// Address is the client's one address as every OSD and MDS connection
	// presents it: Type 2 (msgr2), the IP, port 0 and AddressNonce. It is the
	// zero Address, nonce included, until the first new OSD or MDS connection
	// fixes it, so an invalid Endpoint means that it is not known yet. It is
	// set once that connection opened, or presented it and then failed, and
	// never changes afterwards, Close included.
	//
	// The IP is the one that the first daemon saw. It can differ from the
	// local address of a socket, behind NAT or on a path from another source
	// IP, and neither may be used in its place. MON and MGR connections do
	// not set it. Each of them has a nonce of its own, so no address of
	// theirs identifies the client, and none is reported.
	//
	// The fields are the wire values. The caller formats them, for example
	// Endpoint, "/" and Nonce for a blocklist command.
	Address ceph.Address
}

// MonitorState describes the authenticated MonMap and the held MON session.
type MonitorState struct {
	Ready          bool
	Endpoint       string // Peer reported by the held connection's RemoteAddr.
	MapEpoch       uint32
	MinimumRelease uint8
	Endpoints      []string        // msgr2 dial endpoints from the last authenticated map; address family may differ from Endpoint.
	Members        []MonitorMember // Last known authenticated map members in rank order, not per-daemon readiness.
	// Compression is the negotiated msgr2.1 onwire method on the held MON
	// connection: "" (none), "snappy" or "zstd".
	Compression string
}

// MonitorMember identifies a MON in the last known authenticated map. A member
// may be unavailable, and its rank can change when the map changes.
type MonitorMember struct {
	Name string // Exact bare MON name accepted by MonTellTo and PingMonitor.
	Rank uint32
}

// ManagerState separates advertised MGR availability from a ready client
// session. Ready also requires MON admission, which MGR operations wait for.
// When Available is true but Endpoints is empty, commands, tells to the active
// daemon and WaitMgrReady return ceph/mgr.ErrNoMsgr2Address until a map update.
// MGR connections are opened lazily by MgrCommand, MgrTell or WaitMgrReady.
type ManagerState struct {
	// PeerSupported is the full SERVER_IDENT Messenger mask of the held
	// command connection, or zero without one. Check Ready before using it.
	// Dedicated service registrations report their own peer separately.
	PeerSupported    uint64
	Ready            bool
	Endpoint         string // Peer reported by the held connection's RemoteAddr.
	MapEpoch         uint32
	Available        bool // Last received MgrMap value, not a live daemon probe.
	Name             string
	GlobalID         uint64
	Endpoints        []string              // msgr2 dial endpoints from the last authenticated map; address family may differ from Endpoint.
	Standbys         []StandbyManager      // Last known authenticated map members, not daemon readiness or connection targets.
	EnabledModules   []string              // Explicit enable set, not a computed always-on or running list.
	AvailableModules []cephmaps.ModuleInfo // Last active-daemon report, not session readiness or authorization.
	// AlwaysOnModules preserves the policy's raw Ceph release codes and module
	// names. It does not select a release or compute the running module set.
	AlwaysOnModules map[uint32][]string
	// ForceDisabledModules is the policy's explicit disabled set, separate from
	// EnabledModules and the per-release always-on lists.
	ForceDisabledModules []string
	// Services maps module names to raw advertised URIs from this epoch's active
	// daemon. Advertisements do not establish readiness or authorization.
	Services map[string]string
}

// StandbyManager identifies a standby MGR in the last known authenticated map.
// Its membership does not establish availability or a ready client session.
type StandbyManager struct {
	Name     string
	GlobalID uint64 // MGR daemon global ID, distinct from the authenticated client ID.
}

// TicketState exposes local renewal scheduling without keys or opaque proofs.
// A zero value means no ticket is available for new authentication. An older
// opaque proof can remain internal to renew tickets after service-key disposal.
type TicketState struct {
	Expires    time.Time
	RenewAfter time.Time
}

// Snapshot reads client state without sending a command, dialing, or waiting
// for recovery. Returned slices, maps and rejection can be modified independently
// of the client. Ready is false after Close or an explicit auth rejection.
func (c *Client) Snapshot() State {
	return c.snapshot(true, true)
}

// A map waiter needs one independent projection. In particular, a MON
// waiter should never have to clone the MGR module option tables.
func (c *Client) snapshot(includeMonitor, includeManager bool) State {
	c.core.Mu.Lock()
	state := State{Closed: c.core.Closed, GlobalID: c.core.Auth.GlobalID, AddressNonce: c.core.Instance.Nonce(), Address: c.core.Instance.Address()}
	if c.core.FSID != (ceph.FSID{}) {
		state.FSID = c.core.FSID
	}
	if includeMonitor {
		c.copyMonitorLocked(&state.Monitor)
	}
	if includeManager {
		c.copyManagerLocked(&state.Manager)
	}
	authError := c.core.AuthErr
	admitted := !c.core.Closed && authError == nil
	monSession, mgrSession := c.core.Mon, c.core.Mgr
	if monSession != nil {
		state.Monitor.Ready = admitted && c.core.MonReady && monSession.Err() == nil
	}
	if mgrSession != nil {
		state.Manager.PeerSupported = mgrSession.PeerSupported()
		state.Manager.Ready = state.Monitor.Ready && mgrSession.Err() == nil
	}
	auth, mgr := c.core.Auth.Tickets[ceph.EntityTypeAuth], c.core.Auth.Tickets[ceph.EntityTypeMgr]
	state.AuthTicket = TicketState{Expires: auth.Expires, RenewAfter: auth.RenewAfter}
	state.MgrTicket = TicketState{Expires: mgr.Expires, RenewAfter: mgr.RenewAfter}
	osd := c.core.Auth.Tickets[ceph.EntityTypeOSD]
	state.OSDTicket = TicketState{Expires: osd.Expires, RenewAfter: osd.RenewAfter}
	if c.options.EnableMDS {
		mds := c.core.Auth.Tickets[ceph.EntityTypeMDS]
		state.MDSTicket = TicketState{Expires: mds.Expires, RenewAfter: mds.RenewAfter}
	}
	c.core.Mu.Unlock()
	// errors.As and RemoteAddr may invoke caller-supplied implementations.
	// Do not invoke custom code under the client lock.
	var rejection *ceph.AuthenticationError
	if errors.As(authError, &rejection) {
		copyRejection := *rejection
		copyRejection.AllowedMethods = slices.Clone(rejection.AllowedMethods)
		copyRejection.AllowedModes = slices.Clone(rejection.AllowedModes)
		state.AuthRejection = &copyRejection
	}
	if includeMonitor && monSession != nil {
		if address := monSession.RemoteAddr(); address != nil {
			state.Monitor.Endpoint = address.String()
		}
	}
	if includeManager && mgrSession != nil {
		if address := mgrSession.RemoteAddr(); address != nil {
			state.Manager.Endpoint = address.String()
		}
	}
	return state
}

func (c *Client) minimumRelease() uint8 {
	c.core.Mu.Lock()
	defer c.core.Mu.Unlock()
	return c.core.MonMap.MinimumRelease
}

func (c *Client) copyMonitorLocked(m *MonitorState) {
	m.MapEpoch = c.core.MonMap.Epoch
	m.MinimumRelease = c.core.MonMap.MinimumRelease
	m.Compression = connect.CompressionName(c.core.MonCompression)
	if n := len(c.core.MonMap.Members); n != 0 {
		m.Members = make([]MonitorMember, 0, n)
	}
	for _, member := range c.core.MonMap.Members {
		m.Members = append(m.Members, MonitorMember{Name: member.Name, Rank: member.Rank})
	}
	for _, address := range c.core.MonMap.Addresses {
		m.Endpoints = append(m.Endpoints, connect.DialAddress(address))
	}
}

func (c *Client) copyManagerLocked(m *ManagerState) {
	m.MapEpoch = c.core.MgrMap.Epoch
	m.Available = c.core.MgrMap.Available
	m.Name = c.core.MgrMap.Name
	m.GlobalID = c.core.MgrMap.GlobalID
	for _, address := range c.core.MgrMap.Addresses {
		m.Endpoints = append(m.Endpoints, connect.DialAddress(address))
	}
	for _, standby := range c.core.MgrMap.Standbys {
		m.Standbys = append(m.Standbys, StandbyManager{Name: standby.Name, GlobalID: standby.GlobalID})
	}
	m.EnabledModules = append([]string(nil), c.core.MgrMap.EnabledModules...)
	if len(c.core.MgrMap.AlwaysOnModules) != 0 {
		m.AlwaysOnModules = make(map[uint32][]string, len(c.core.MgrMap.AlwaysOnModules))
		for release, modules := range c.core.MgrMap.AlwaysOnModules {
			m.AlwaysOnModules[release] = append([]string(nil), modules...)
		}
	}
	m.ForceDisabledModules = append([]string(nil), c.core.MgrMap.ForceDisabledModules...)
	if n := len(c.core.MgrMap.AvailableModules); n != 0 {
		m.AvailableModules = make([]cephmaps.ModuleInfo, 0, n)
	}
	for _, module := range c.core.MgrMap.AvailableModules {
		// The snapshot owns its option maps and slices.
		reported := module
		reported.Options = nil
		if len(module.Options) != 0 {
			reported.Options = make(map[string]cephmaps.ModuleOption, len(module.Options))
			for name, option := range module.Options {
				option.EnumAllowed = append([]string(nil), option.EnumAllowed...)
				option.Tags = append([]string(nil), option.Tags...)
				option.SeeAlso = append([]string(nil), option.SeeAlso...)
				reported.Options[name] = option
			}
		}
		m.AvailableModules = append(m.AvailableModules, reported)
	}
	m.Services = make(map[string]string, len(c.core.MgrMap.Services))
	for module, uri := range c.core.MgrMap.Services {
		m.Services[module] = uri
	}
}
