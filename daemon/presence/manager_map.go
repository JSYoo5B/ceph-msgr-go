package presence

import (
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
)

// ManagerMap is a detached projection of ceph/maps.Mgr. It renames GlobalID and Name
// to ActiveGlobalID and ActiveName and omits Addresses. ActiveAddresses is the
// exact active_addrs vector, every type and order included.
type ManagerMap struct {
	Epoch                uint32
	ActiveGlobalID       uint64
	ActiveName           string
	Available            bool
	ActiveAddresses      []ceph.Address
	Standbys             []cephmaps.Standby
	EnabledModules       []string
	Services             map[string]string
	AvailableModules     []cephmaps.ModuleInfo
	ActiveChange         ceph.UTime // utime_t seconds and nanoseconds
	AlwaysOnModules      map[uint32][]string
	ActiveFeatures       uint64
	LastFailureOSDEpoch  uint32
	Clients              []cephmaps.MgrClient
	Flags                uint64
	ForceDisabledModules []string
}

func managerModules(modules []cephmaps.ModuleInfo) []cephmaps.ModuleInfo {
	var out []cephmaps.ModuleInfo
	for _, module := range modules {
		reported := module
		reported.Options = nil
		if len(module.Options) != 0 {
			reported.Options = make(map[string]cephmaps.ModuleOption, len(module.Options))
			for key, o := range module.Options {
				o.EnumAllowed, o.Tags, o.SeeAlso = slices.Clone(o.EnumAllowed), slices.Clone(o.Tags), slices.Clone(o.SeeAlso)
				reported.Options[key] = o
			}
		}
		out = append(out, reported)
	}
	return out
}

// NewManagerMap returns a snapshot of m with independent maps and slices.
func NewManagerMap(m cephmaps.Mgr) ManagerMap {
	out := ManagerMap{
		Epoch: m.Epoch, ActiveGlobalID: m.GlobalID, ActiveName: m.Name, Available: m.Available,
		ActiveAddresses: daemon.DetachedAddresses(m.ActiveAddresses), EnabledModules: slices.Clone(m.EnabledModules),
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
		out.Standbys = append(out.Standbys, cephmaps.Standby{Name: s.Name, GlobalID: s.GlobalID, Modules: managerModules(s.Modules), Features: s.Features})
	}
	for _, c := range m.Clients {
		out.Clients = append(out.Clients, cephmaps.MgrClient{Name: c.Name, Addresses: daemon.DetachedAddresses(c.Addresses)})
	}
	return out
}
