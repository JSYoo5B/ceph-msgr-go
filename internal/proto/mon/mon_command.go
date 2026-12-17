package mon

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// GetMonMap requests a one-time MonMap without creating map subscriptions.
// Tentacle's MMonGetMap has the default version-1 header and no payload.
func GetMonMap() message.Message {
	return message.Message{Type: ceph.MonGetMapMessage, Version: 1, CompatVersion: 1, Priority: 127}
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
	return message.Message{Type: ceph.MonGetOSDMapMessage, Version: 1, CompatVersion: 1, Priority: 127, Front: e.Data}
}

// ControlItems retains both map subscriptions alongside any extra topics.
func ControlItems(extra ...cephmon.SubscribeItem) []cephmon.SubscribeItem {
	return append([]cephmon.SubscribeItem{{What: "monmap"}, {What: "mgrmap"}}, extra...)
}

// MDSMapItem selects a validated nonnegative filesystem ID.
func MDSMapItem(id int32, next uint64) cephmon.SubscribeItem {
	return cephmon.SubscribeItem{What: "mdsmap." + strconv.FormatInt(int64(id), 10), Start: next}
}

// SubscribeItems builds MMonSubscribe 3/1 (messages/MMonSubscribe.h) for
// exactly items, written in std::map key order, and the hostname. The MON
// updates only the named subscriptions of the session (Monitor::
// handle_subscribe). Names must be nonempty and distinct.
func SubscribeItems(items []cephmon.SubscribeItem, hostname string, limit uint32) (message.Message, error) {
	if len(items) > MaxSubscribeItems {
		return message.Message{}, fmt.Errorf("%w: %d subscription items", ceph.ErrDaemonClientContent, len(items))
	}
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(a, b cephmon.SubscribeItem) int { return cmp.Compare(a.What, b.What) })
	for i, item := range sorted {
		if item.What == "" || (i > 0 && sorted[i-1].What == item.What) {
			return message.Message{}, fmt.Errorf("%w: subscription names must be nonempty and distinct", ceph.ErrDaemonClientContent)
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
