package maps

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// Standby identifies a daemon advertised in the authenticated MgrMap. It does
// not include an address or promise that the daemon is ready for connections.
// Modules and Features are the standby's StandbyInfo v3 and v4 fields.
type Standby struct {
	Name     string
	GlobalID uint64
	Modules  []ModuleInfo
	Features uint64
}

// ModuleInfo preserves the active daemon's advertised module capability.
// CanRun is not a running state and does not establish client readiness or
// permission; runtime failures are reported through health. ErrorString is
// the raw reported diagnostic.
type ModuleInfo struct {
	Name        string
	CanRun      bool
	ErrorString string
	Options     map[string]ModuleOption // Reported schema, not current configured values.
}

// ModuleOption is the raw schema advertised by a MGR module. Type, Level and
// Flags are raw metadata codes; string defaults are preserved without
// applying configuration values and are not evidence of client permission.
type ModuleOption struct {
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

// Mgr is a decoded modern MgrMap (envelope 14, compat 6 or later; pinned
// ceph/ceph/blob/v20.2.4/src/mon/MgrMap.h). Addresses keeps only the msgr2
// entries with an endpoint that a client may dial; ActiveAddresses is the
// complete active_addrs vector in wire order, with every type, nonce and
// family, as a MGR daemon role compares it with what it advertised.
// Available can be true with no msgr2 addresses, for example on a v1-only MGR.
type Mgr struct {
	Epoch                uint32
	GlobalID             uint64
	Available            bool
	Name                 string
	Addresses            []ceph.Address
	ActiveAddresses      []ceph.Address
	Standbys             []Standby
	EnabledModules       []string          // Explicit enabled set, separate from always-on modules.
	Services             map[string]string // Active daemon's raw module service URIs.
	AvailableModules     []ModuleInfo
	AlwaysOnModules      map[uint32][]string // Raw release-code policy, not a computed running list.
	ForceDisabledModules []string
	// ActiveChange is the utime_t of the last active change (seconds,
	// nanoseconds), ActiveFeatures the active daemon's mgr_features.
	ActiveChange        ceph.UTime
	ActiveFeatures      uint64
	LastFailureOSDEpoch uint32
	Clients             []MgrClient // The active daemon's reported RADOS clients, in wire order.
	Flags               uint64      // Raw MgrMap flags; FLAG_DOWN is bit 0.
}
