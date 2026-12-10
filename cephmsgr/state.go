package cephmsgr

import (
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

// State is a local point-in-time view of the client. It contains no credentials
// or ticket contents. Map and identity fields retain their last known values
// across disconnection and Close; readiness does not promise command success.
type State struct {
	Closed        bool
	FSID          string
	GlobalID      uint64 // Authenticated client ID, distinct from Manager.GlobalID.
	Monitor       MonitorState
	Manager       ManagerState
	AuthTicket    TicketState
	MgrTicket     TicketState
	MDSTicket     TicketState          // Zero unless EnableMDS obtained a service ticket.
	OSDTicket     TicketState          // Zero unless EnableOSD obtained a service ticket.
	AuthRejection *AuthenticationError // A copy of an explicit MON rejection.
	// AddressNonce is the client's address nonce: every OSD and MDS
	// connection the client opens presents it, from Dial until Close, across
	// OSD handle reopens and MDS Messenger resume. It is never zero for a
	// dialed client and never sampled again. A blocklist entry for the
	// client's exact address (ip:0/AddressNonce, as an MDS eviction or a
	// librbd lock break from a lock record adds) therefore fences every OSD
	// and MDS connection of the client, including later ones; only a new
	// Client has another nonce. MON and MGR connections keep a nonce per
	// connection; neither daemon fences clients by address.
	AddressNonce uint32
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

// compressionName renders a negotiated onwire compression method for State.
func compressionName(method transport.CompressionAlgorithm) string {
	switch method {
	case transport.CompAlgSnappy:
		return "snappy"
	case transport.CompAlgZstd:
		return "zstd"
	case transport.CompAlgZlib:
		return "zlib"
	default:
		return ""
	}
}

// MonitorMember identifies a MON in the last known authenticated map. A member
// may be unavailable, and its rank can change when the map changes.
type MonitorMember struct {
	Name string // Exact bare MON name accepted by MonTellTo and PingMonitor.
	Rank uint32
}

// ManagerState separates advertised MGR availability from a ready client
// session. Ready also requires MON admission, which MGR operations wait for.
// MGR connections are opened lazily by MgrCommand, MgrTell or WaitMgrReady.
type ManagerState struct {
	Ready            bool
	Endpoint         string // Peer reported by the held connection's RemoteAddr.
	MapEpoch         uint32
	Available        bool // Last received MgrMap value, not a live daemon probe.
	Name             string
	GlobalID         uint64
	Endpoints        []string         // msgr2 dial endpoints from the last authenticated map; address family may differ from Endpoint.
	Standbys         []StandbyManager // Last known authenticated map members, not daemon readiness or connection targets.
	EnabledModules   []string         // Explicit enable set, not a computed always-on or running list.
	AvailableModules []ManagerModule  // Last active-daemon report, not session readiness or authorization.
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

// ManagerModule describes an active MGR's last reported module load capability
// in the authenticated map. CanRun does not establish a running module, client
// readiness or permission; ErrorString preserves the raw reported diagnostic.
type ManagerModule struct {
	Name        string
	CanRun      bool
	ErrorString string
	Options     map[string]ManagerModuleOption // Reported schema, not current configured values.
}

// ManagerModuleOption preserves a module's advertised option schema. Type,
// Level and Flags are raw metadata codes; the strings are not interpreted as
// configured values or evidence of client permission.
type ManagerModuleOption struct {
	Name            string
	Type            uint8
	Level           uint8
	Flags           uint32
	DefaultValue    string
	Min             string
	Max             string
	EnumAllowed     []string
	Description     string
	LongDescription string
	Tags            []string
	SeeAlso         []string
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
	c.core.Mu.Lock()
	state := State{Closed: c.core.Closed, GlobalID: c.core.Auth.GlobalID, AddressNonce: c.core.Instance.Nonce()}
	if c.core.FSID != [16]byte{} {
		state.FSID = fmt.Sprintf("%x-%x-%x-%x-%x", c.core.FSID[:4], c.core.FSID[4:6], c.core.FSID[6:8], c.core.FSID[8:10], c.core.FSID[10:])
	}
	state.Monitor.MapEpoch = c.core.MonMap.Epoch
	state.Monitor.MinimumRelease = c.core.MonMap.MinimumRelease
	state.Monitor.Compression = compressionName(c.core.MonCompression)
	for _, member := range c.core.MonMap.Members {
		state.Monitor.Members = append(state.Monitor.Members, MonitorMember{Name: member.Name, Rank: member.Rank})
	}
	for _, address := range c.core.MonMap.Addresses {
		state.Monitor.Endpoints = append(state.Monitor.Endpoints, connect.DialAddress(address))
	}
	state.Manager.MapEpoch = c.core.MgrMap.Epoch
	state.Manager.Available = c.core.MgrMap.Available
	state.Manager.Name = c.core.MgrMap.Name
	state.Manager.GlobalID = c.core.MgrMap.GlobalID
	for _, address := range c.core.MgrMap.Addresses {
		state.Manager.Endpoints = append(state.Manager.Endpoints, connect.DialAddress(address))
	}
	for _, standby := range c.core.MgrMap.Standbys {
		state.Manager.Standbys = append(state.Manager.Standbys, StandbyManager{Name: standby.Name, GlobalID: standby.GlobalID})
	}
	state.Manager.EnabledModules = append([]string(nil), c.core.MgrMap.EnabledModules...)
	if len(c.core.MgrMap.AlwaysOnModules) != 0 {
		state.Manager.AlwaysOnModules = make(map[uint32][]string, len(c.core.MgrMap.AlwaysOnModules))
		for release, modules := range c.core.MgrMap.AlwaysOnModules {
			state.Manager.AlwaysOnModules[release] = append([]string(nil), modules...)
		}
	}
	state.Manager.ForceDisabledModules = append([]string(nil), c.core.MgrMap.ForceDisabledModules...)
	for _, module := range c.core.MgrMap.AvailableModules {
		reported := ManagerModule{Name: module.Name, CanRun: module.CanRun, ErrorString: module.ErrorString}
		if len(module.Options) != 0 {
			reported.Options = make(map[string]ManagerModuleOption, len(module.Options))
			for name, option := range module.Options {
				reported.Options[name] = ManagerModuleOption{
					Name: option.Name, Type: option.Type, Level: option.Level, Flags: option.Flags,
					DefaultValue: option.DefaultValue, Min: option.Min, Max: option.Max,
					Description: option.Description, LongDescription: option.LongDescription,
					EnumAllowed: append([]string(nil), option.EnumAllowed...),
					Tags:        append([]string(nil), option.Tags...),
					SeeAlso:     append([]string(nil), option.SeeAlso...),
				}
			}
		}
		state.Manager.AvailableModules = append(state.Manager.AvailableModules, reported)
	}
	state.Manager.Services = make(map[string]string, len(c.core.MgrMap.Services))
	for module, uri := range c.core.MgrMap.Services {
		state.Manager.Services[module] = uri
	}
	authError := c.core.AuthErr
	admitted := !c.core.Closed && authError == nil
	monSession, mgrSession := c.core.Mon, c.core.Mgr
	if monSession != nil {
		state.Monitor.Ready = admitted && c.core.MonReady && monSession.Err() == nil
	}
	if mgrSession != nil {
		state.Manager.Ready = state.Monitor.Ready && mgrSession.Err() == nil
	}
	auth, mgr := c.core.Auth.Tickets[cephx.ServiceAuth], c.core.Auth.Tickets[cephx.ServiceMgr]
	state.AuthTicket = TicketState{Expires: auth.Expires, RenewAfter: auth.RenewAfter}
	state.MgrTicket = TicketState{Expires: mgr.Expires, RenewAfter: mgr.RenewAfter}
	osd := c.core.Auth.Tickets[cephx.ServiceOSD]
	state.OSDTicket = TicketState{Expires: osd.Expires, RenewAfter: osd.RenewAfter}
	if c.options.EnableMDS {
		mds := c.core.Auth.Tickets[cephx.ServiceMDS]
		state.MDSTicket = TicketState{Expires: mds.Expires, RenewAfter: mds.RenewAfter}
	}
	c.core.Mu.Unlock()
	// errors.As and RemoteAddr may invoke caller-supplied implementations.
	// Do not invoke custom code under the client lock.
	var rejection *AuthenticationError
	if errors.As(authError, &rejection) {
		copyRejection := *rejection
		state.AuthRejection = &copyRejection
	}
	if monSession != nil {
		if address := monSession.RemoteAddr(); address != nil {
			state.Monitor.Endpoint = address.String()
		}
	}
	if mgrSession != nil {
		if address := mgrSession.RemoteAddr(); address != nil {
			state.Manager.Endpoint = address.String()
		}
	}
	return state
}
