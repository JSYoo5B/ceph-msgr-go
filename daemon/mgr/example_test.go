package mgr_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
)

// Selection as active can precede the MON publishing availability.
// Check both fields before reporting this daemon as available in the map.
func ExampleMapEvent() {
	events := []mgr.MapEvent{
		{Role: mgr.RoleActive, Map: presence.ManagerMap{Epoch: 8}},
		{Role: mgr.RoleActive, Map: presence.ManagerMap{Epoch: 9, Available: true}},
		{Role: mgr.RoleStandby, Map: presence.ManagerMap{Epoch: 10, Available: true}},
	}
	for _, event := range events {
		fmt.Println(event.Map.Epoch, event.Role == mgr.RoleActive && event.Map.Available)
	}
	// Output:
	// 8 false
	// 9 true
	// 10 false
}
