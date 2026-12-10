package client

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// monSubscriptionKind stands for a kind that handles MON subscription
// payloads, which a candidate session must drop until it is admitted.
var monSubscriptionKind = NewKind[struct{}]("unit MON subscription")

func monAdmissionUnit(t *testing.T) (*Core, *monAdmission) {
	c := &Core{Changed: make(chan struct{}), Wake: make(chan struct{}, 1), Auth: &cephx.Client{Name: "client.unit", Tickets: make(map[uint32]cephx.Ticket)}}
	monSubscriptionKind.Of(c, func() (*struct{}, Hooks) {
		return &struct{}{}, Hooks{MonTypes: []uint16{mon.ConfigMessage}, HandleMon: func(*session.Session, message.Message) error {
			t.Error("unadmitted subscription payload was delivered")
			return nil
		}}
	})
	a := newMonAdmission(c)
	a.session = new(session.Session)
	c.Mon = a.session
	return c, a
}

func monAdmissionReady(a *monAdmission) bool {
	select {
	case <-a.ready:
		return true
	default:
		return false
	}
}

func TestMonAdmissionCarriesFirstValidatedMonMapAndHighestEarlyManagerMap(t *testing.T) {
	c, a := monAdmissionUnit(t)
	for _, epoch := range []uint32{3, 9, 4} {
		if err := a.handle(message.Message{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(epoch, 100+uint64(epoch), 6800)}); err != nil {
			t.Fatal(err)
		}
	}
	// A subscription payload before admission is dropped without decoding.
	if err := a.handle(message.Message{Type: mon.ConfigMessage, Front: []byte{0}}); err != nil {
		t.Fatal("unadmitted subscription payload was decoded", err)
	}
	if c.MgrMap.Epoch != 0 || monAdmissionReady(a) {
		t.Fatal("early manager map escaped admission", c.MgrMap.Epoch)
	}
	front := clienttest.EpochMonMap(5, 2)
	if err := a.handle(message.Message{Type: ceph.MonMapMessage, Front: front}); err != nil {
		t.Fatal(err)
	}
	want, err := maps.DecodeMon(front)
	if err != nil {
		t.Fatal(err)
	}
	if !monAdmissionReady(a) || !reflect.DeepEqual(a.result(), want) {
		t.Fatal("admission did not carry the validated MonMap", a.result(), want)
	}
	if c.MonMap.Epoch != 5 || c.MgrMap.Epoch != 9 || c.MgrMap.GlobalID != 109 {
		t.Fatal("admission did not apply the highest buffered manager map", c.MonMap.Epoch, c.MgrMap.Epoch, c.MgrMap.GlobalID)
	}
	// Later maps are ordinary updates; the admission result stays the first map.
	if err := a.handle(message.Message{Type: ceph.MonMapMessage, Front: clienttest.EpochMonMap(6, 3)}); err != nil {
		t.Fatal(err)
	}
	if err := a.handle(message.Message{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(10, 110, 6800)}); err != nil {
		t.Fatal(err)
	}
	if a.result().Epoch != 5 || a.result().AuthEpoch != 2 || c.MonMap.Epoch != 6 || c.MgrMap.Epoch != 10 {
		t.Fatal("post-admission maps changed the admission result or were not applied", a.result(), c.MonMap.Epoch, c.MgrMap.Epoch)
	}
}

func TestMonAdmissionRejectedOrStaleCandidatePublishesNothing(t *testing.T) {
	early := message.Message{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(9, 4000, 6810)}
	t.Run("FSID mismatch", func(t *testing.T) {
		c, a := monAdmissionUnit(t)
		c.FSID = [16]byte{2}
		if err := a.handle(early); err != nil {
			t.Fatal(err)
		}
		if err := a.handle(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(20, [16]byte{1})}); err == nil {
			t.Fatal("foreign cluster candidate was admitted")
		}
		if monAdmissionReady(a) || a.bufferedMgr != nil || c.MgrMap.Epoch != 0 || c.MonMap.Epoch != 0 {
			t.Fatal("rejected candidate published or retained its maps", c.MgrMap.Epoch, c.MonMap.Epoch)
		}
	})
	t.Run("release", func(t *testing.T) {
		c, a := monAdmissionUnit(t)
		if err := a.handle(early); err != nil {
			t.Fatal(err)
		}
		if err := a.handle(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(19, [16]byte{1})}); !errors.Is(err, maps.ErrRelease) {
			t.Fatal("pre-Tentacle candidate lost its release cause", err)
		}
		if monAdmissionReady(a) || a.bufferedMgr != nil || c.MgrMap.Epoch != 0 {
			t.Fatal("rejected candidate published its early manager map")
		}
	})
	t.Run("malformed early manager map", func(t *testing.T) {
		c, a := monAdmissionUnit(t)
		if err := a.handle(early); err != nil {
			t.Fatal(err)
		}
		if err := a.handle(message.Message{Type: ceph.MgrMapMessage, Front: []byte{0}}); !errors.Is(err, message.ErrFrame) {
			t.Fatal("malformed early manager map lost frame provenance", err)
		}
		if a.bufferedMgr != nil || c.MgrMap.Epoch != 0 {
			t.Fatal("malformed early map kept an earlier buffered map")
		}
	})
	t.Run("stale candidate", func(t *testing.T) {
		c, a := monAdmissionUnit(t)
		c.Mon = new(session.Session) // Rolled back or replaced before its maps arrive.
		if err := a.handle(early); err != nil {
			t.Fatal(err)
		}
		if err := a.handle(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(20, [16]byte{1})}); err != nil {
			t.Fatal(err)
		}
		if monAdmissionReady(a) || a.bufferedMgr != nil || c.MgrMap.Epoch != 0 || c.MonMap.Epoch != 0 {
			t.Fatal("stale candidate was admitted or published maps")
		}
	})
}
