package integration_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// managerMapPolicyField checks that a native `mgr dump` has the field
// force_disabled_modules exactly when the encoded map carries it. The field came
// with version 14 of the map, in the middle of the patches of Reef and Squid, so
// the name of a release does not tell (src/mon/MgrMap.h).
func managerMapPolicyField(version uint8, field bool) error {
	switch {
	case version < 13:
		return fmt.Errorf("MgrMap version %d is older than any supported release", version)
	case version == 13 && field:
		return fmt.Errorf("native dump has force_disabled_modules, but the client received MgrMap version %d", version)
	case version > 13 && !field:
		return fmt.Errorf("native dump has no force_disabled_modules, but the client received MgrMap version %d", version)
	}
	return nil
}

type managerMapObservation struct{ fronts chan []byte }

var managerMapObservationKind = client.NewKind[managerMapObservation]("test observation of encoded MGR maps")

// receivedManagerMap returns the version and epoch of the encoded MgrMap that a
// Go client receives from a MON, of epoch atLeast or later. The public snapshot
// does not hold the version. The client is one of its own, because the
// observation takes the place of its map handling.
func receivedManagerMap(t *testing.T, ctx context.Context, atLeast uint32) (version uint8, epoch uint32) {
	t.Helper()
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal("dial for the encoded MGR map", err)
	}
	defer cleanuptest.Close(c)
	core := client.Of(c)
	observed := managerMapObservationKind.Of(core, func() (*managerMapObservation, client.Hooks) {
		o := &managerMapObservation{fronts: make(chan []byte, 16)}
		return o, client.Hooks{
			MonTypes: []uint16{ceph.MgrMapMessage},
			HandleMon: func(_ *messenger.Session, m message.Message) error {
				select {
				case o.fronts <- m.Front:
				case <-core.Ctx.Done():
				}
				return nil
			},
		}
	})
	core.Mu.Lock()
	session := core.Mon
	core.Mu.Unlock()
	// Ask for the current map again, now that it is observed.
	if err := core.Subscribe(ctx, session, mon.ControlItems()); err != nil {
		t.Fatal("subscribe to the encoded MGR map", err)
	}
	for {
		select {
		case front := <-observed.fronts:
			m, err := maps.DecodeMgr(front, 0)
			if err != nil {
				t.Fatal("encoded MGR map", err)
			}
			if m.Epoch >= atLeast {
				return front[0], m.Epoch // the envelope starts with the version
			}
		case <-session.Done():
			t.Fatal("MON session ended before the encoded MGR map", session.Err())
		case <-ctx.Done():
			t.Fatal("wait for the encoded MGR map", ctx.Err())
		}
	}
}

func TestManagerMapPolicyFieldFollowsTheMapVersion(t *testing.T) {
	for _, c := range []struct {
		version uint8
		field   bool
		ok      bool
	}{
		{13, false, true},
		{14, true, true},
		{13, true, false},
		{14, false, false},
		{12, false, false},
		{15, true, true},
	} {
		if err := managerMapPolicyField(c.version, c.field); (err == nil) != c.ok {
			t.Errorf("version %d, field %t: %v", c.version, c.field, err)
		}
	}
}
