package mon

import (
	"cmp"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// GetMonMap requests a one-time MonMap without creating map subscriptions.
// Tentacle's MMonGetMap has the default version-1 header and no payload.
func GetMonMap() message.Message {
	return message.Message{Type: ceph.MonGetMapMessage, Version: 1, Priority: 127}
}

// GetOSDMaps requests inclusive full/incremental ranges. Tentacle returns one
// possibly empty or truncated MOSDMap, without copying a transaction ID.
func GetOSDMaps(fullFirst, fullLast, incrementalFirst, incrementalLast uint32) message.Message {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, 0)
	e.U32(fullFirst)
	e.U32(fullLast)
	e.U32(incrementalFirst)
	e.U32(incrementalLast)
	return message.Message{Type: ceph.MonGetOSDMapMessage, Version: 1, Priority: 127, Front: e.Data}
}

// OSDMapSubscribe updates only osdmap. Other subscriptions on the connection
// are retained by MON. Zero requests the latest full map; positive next asks
// for history starting at that epoch. ONETIME removes this server subscription
// after its first publication cycle, which can contain multiple messages.
func OSDMapSubscribe(next uint64, onetime bool, hostname string) message.Message {
	e := wire.Encoder{}
	e.U32(1)
	e.String("osdmap")
	e.U64(next)
	var flags uint8
	if onetime {
		flags = 1
	}
	e.U8(flags)
	e.String(hostname)
	return message.Message{Type: ceph.SubscribeMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}
}

func Subscribe(monEpoch, mgrEpoch uint32, hostname string) message.Message {
	return subscribe(monEpoch, mgrEpoch, "", 0, hostname)
}

// LogSubscribe adds a continuous log subscription without dropping the MON/MGR
// map subscriptions. The caller validates the level: debug, info, sec, warn,
// or error. next is the 64-bit MON log-service cursor, not an entry sequence.
func LogSubscribe(level string, next uint64, hostname string) message.Message {
	return subscribe(0, 0, "log-"+level, next, hostname)
}

func subscribe(monEpoch, mgrEpoch uint32, extraKey string, next uint64, hostname string) message.Message {
	e := wire.Encoder{}
	if extraKey != "" {
		e.U32(3)
	} else {
		e.U32(2)
	}
	// Ceph maps encode in lexicographic key order.
	if extraKey != "" {
		e.String(extraKey)
		e.U64(next)
		e.U8(0)
	}
	e.String("mgrmap")
	e.U64(uint64(mgrEpoch))
	e.U8(0)
	e.String("monmap")
	e.U64(uint64(monEpoch))
	e.U8(0)
	e.String(hostname)
	return message.Message{Type: ceph.SubscribeMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}
}

// DigestSubscribe adds continuous health/MON-status delivery while retaining
// map subscriptions. Start zero requests a fresh digest; it is not a cursor.
func DigestSubscribe(hostname string) message.Message {
	return subscribe(0, 0, "mgrdigest", 0, hostname)
}

// ServiceMapSubscribe adds a continuous "servicemap" subscription while keeping
// the MON and MGR map subscriptions. next zero requests the current map; the
// MON then sends each later epoch. Keys stay in the sorted order of the
// encoded std::map.
func ServiceMapSubscribe(next uint64, hostname string) message.Message {
	e := wire.Encoder{}
	e.U32(3)
	e.String("mgrmap")
	e.U64(0)
	e.U8(0)
	e.String("monmap")
	e.U64(0)
	e.U8(0)
	e.String("servicemap")
	e.U64(next)
	e.U8(0)
	e.String(hostname)
	return message.Message{Type: ceph.SubscribeMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}
}

// SubscribeItem is one MMonSubscribe entry (ceph_mon_subscribe_item): the
// map name, the first epoch wanted (0: the latest) and the flags
// (CEPH_SUBSCRIBE_ONETIME 1).
type SubscribeItem struct {
	What  string
	Start uint64
	Flags uint8
}

// SubscribeItems builds MMonSubscribe 3/1 (messages/MMonSubscribe.h) for
// exactly items, written in std::map key order, and the hostname. The MON
// updates only the named subscriptions of the session (Monitor::
// handle_subscribe). Names must be nonempty and distinct.
func SubscribeItems(items []SubscribeItem, hostname string, limit uint32) (message.Message, error) {
	if len(items) > MaxSubscribeItems {
		return message.Message{}, fmt.Errorf("%w: %d subscription items", codec.ErrDaemonClientContent, len(items))
	}
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(a, b SubscribeItem) int { return cmp.Compare(a.What, b.What) })
	for i, item := range sorted {
		if item.What == "" || (i > 0 && sorted[i-1].What == item.What) {
			return message.Message{}, fmt.Errorf("%w: subscription names must be nonempty and distinct", codec.ErrDaemonClientContent)
		}
	}
	e := wire.Encoder{}
	e.U32(uint32(len(sorted)))
	for _, item := range sorted {
		e.String(item.What)
		e.U64(item.Start)
		e.U8(item.Flags)
	}
	e.String(hostname)
	if err := codec.FitsFrame(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.SubscribeMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

// MaxSubscribeItems bounds the items of one SubscribeItems message.
const MaxSubscribeItems = 64
