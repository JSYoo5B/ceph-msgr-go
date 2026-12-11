package presence

import (
	"net/netip"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// ManagerAddress is one entity_addr_t of a MgrMap or beacon address vector:
// type (1 msgr1, 2 msgr2), nonce, endpoint and IPv6 flow/scope, in wire form.
// An invalid Endpoint is an address without a socket address.
type ManagerAddress struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}

// MgrBeaconClient is a RADOS client a beacon reports for blocklisting.
type MgrBeaconClient struct {
	Name      string
	Addresses []ManagerAddress
}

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

func WireAddresses(addresses []ManagerAddress) []ceph.Address {
	if addresses == nil {
		return nil
	}
	out := make([]ceph.Address, len(addresses))
	for i, a := range addresses {
		out[i] = ceph.Address{Type: a.Type, Nonce: a.Nonce, Endpoint: a.Endpoint, FlowInfo: a.FlowInfo, ScopeID: a.ScopeID}
	}
	return out
}

func ManagerAddresses(addresses []ceph.Address) []ManagerAddress {
	if len(addresses) == 0 {
		return nil
	}
	out := make([]ManagerAddress, len(addresses))
	for i, a := range addresses {
		out[i] = ManagerAddress{Type: a.Type, Nonce: a.Nonce, Endpoint: a.Endpoint, FlowInfo: a.FlowInfo, ScopeID: a.ScopeID}
	}
	return out
}

func managerModules(modules []cephmaps.ModuleInfo) []control.ManagerModule {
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

func NewManagerMap(m cephmaps.Mgr) ManagerMap {
	out := ManagerMap{
		Epoch: m.Epoch, ActiveGlobalID: m.GlobalID, ActiveName: m.Name, Available: m.Available,
		ActiveAddresses: ManagerAddresses(m.ActiveAddresses), EnabledModules: slices.Clone(m.EnabledModules),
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
		out.Clients = append(out.Clients, MgrBeaconClient{Name: c.Name, Addresses: ManagerAddresses(c.Addresses)})
	}
	return out
}
