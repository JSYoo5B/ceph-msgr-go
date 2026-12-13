package presence

import (
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
)

// TestNewManagerMapDetachesFromSource checks that a published ManagerMap
// shares no address, module or option storage with the decoded map it
// projects, so neither side can change the other.
func TestNewManagerMapDetachesFromSource(t *testing.T) {
	address := ceph.Address{Type: 2, Nonce: 1, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}
	module := cephmaps.ModuleInfo{Name: "status", Options: map[string]cephmaps.ModuleOption{"o": {Tags: []string{"t"}}}}
	source := cephmaps.Mgr{
		ActiveAddresses: []ceph.Address{address},
		Standbys:        []cephmaps.Standby{{Name: "y", GlobalID: 2, Modules: []cephmaps.ModuleInfo{module}}},
		Clients:         []cephmaps.MgrClient{{Name: "c", Addresses: []ceph.Address{address}}},
	}
	m := NewManagerMap(source)
	source.ActiveAddresses[0].Nonce = 9
	source.Clients[0].Addresses[0].Nonce = 9
	source.Standbys[0].Name = "changed"
	source.Standbys[0].Modules[0].Options["o"].Tags[0] = "changed"
	if m.ActiveAddresses[0].Nonce != 1 || m.Clients[0].Addresses[0].Nonce != 1 {
		t.Fatalf("addresses follow the source: %v %v", m.ActiveAddresses, m.Clients)
	}
	if m.Standbys[0].Name != "y" || m.Standbys[0].Modules[0].Options["o"].Tags[0] != "t" {
		t.Fatalf("standby follows the source: %+v", m.Standbys[0])
	}
	empty := NewManagerMap(cephmaps.Mgr{ActiveAddresses: []ceph.Address{}, Clients: []cephmaps.MgrClient{{Name: "c", Addresses: []ceph.Address{}}}})
	if empty.ActiveAddresses != nil || empty.Clients[0].Addresses != nil || empty.Standbys != nil {
		t.Fatalf("empty collections are not nil: %+v", empty)
	}
}
