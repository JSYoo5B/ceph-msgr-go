package maps

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodeMgrBeacon reads a received MMgrBeacon 11/8 at an accepting MON
// (daemon/mon part 3): the fields EncodeMgrBeacon writes, in the same
// order (ceph/ceph/blob/v20.2.4/src/messages/MMgrBeacon.h). Only 11/8 is
// admitted. The legacy module-name set is checked for ascending order and
// otherwise not delivered (Modules carries the names); the clients'
// parallel address and name lists must have equal lengths and are paired.
// The whole message, the 41-byte header included, is bounded by limit
// before decoding.
func DecodeMgrBeacon(m message.Message, limit uint32) (b cephmaps.MgrBeacon, paxosVersion uint64, err error) {
	limit = codec.Limit(limit)
	defer func() {
		if err != nil {
			err = fmt.Errorf("MMgrBeacon: %w", err)
		}
	}()
	if m.Type != ceph.MgrBeaconMessage || len(m.Middle) != 0 || len(m.Data) != 0 {
		return b, 0, message.ErrFrame
	}
	if m.FrameSize() > uint64(limit) {
		return b, 0, wire.ErrLimit
	}
	if m.Version != 11 || m.CompatVersion != 8 {
		return b, 0, fmt.Errorf("%w: header %d/%d, admitted 11/8", ceph.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	d := wire.NewDecoderLimit(m.Front, limit)
	paxosVersion = d.U64()
	d.U16()
	d.U64()
	b.ServerAddresses = ceph.DecodeAddresses(d)
	b.GlobalID = d.U64()
	b.Available = d.Bool()
	b.Name = d.String()
	copy(b.FSID[:], d.Raw(16))
	names := decodeModuleOptionStrings(d)
	for i := 1; i < len(names); i++ {
		if names[i] <= names[i-1] {
			d.Fail(fmt.Errorf("%w: module names out of order", message.ErrFrame))
		}
	}
	n := d.Count(6, 65536)
	for i := 0; i < n && d.Err() == nil; i++ {
		_, p := d.Struct(1)
		c := cephmaps.MgrCommand{Command: p.String(), Help: p.String(), Module: p.String(), Permissions: p.String()}
		_ = p.String() // availability, removed
		c.Flags = p.U64()
		d.Fail(p.Err())
		b.Commands = append(b.Commands, c)
	}
	b.Metadata = decodeBeaconStringMap(d)
	b.Services = decodeBeaconStringMap(d)
	b.Modules = decodeModuleInfos(d)
	b.Features = d.U64()
	n = d.Count(5, 65536)
	addrs := make([][]ceph.Address, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		addrs = append(addrs, ceph.DecodeAddresses(d))
	}
	names = decodeModuleOptionStrings(d)
	if d.Err() == nil && len(names) != len(addrs) {
		d.Fail(fmt.Errorf("%w: client names and addresses differ in length", message.ErrFrame))
	}
	for i := 0; i < len(names) && i < len(addrs); i++ {
		b.Clients = append(b.Clients, cephmaps.MgrClient{Name: names[i], Addresses: addrs[i]})
	}
	if err := d.Done(); err != nil {
		return cephmaps.MgrBeacon{}, 0, err
	}
	return b, paxosVersion, nil
}

func decodeBeaconStringMap(d *wire.Decoder) map[string]string {
	n := d.Count(8, 65536)
	out := make(map[string]string, n)
	previous := ""
	for i := 0; i < n && d.Err() == nil; i++ {
		k, v := d.String(), d.String()
		if i > 0 && k <= previous {
			d.Fail(fmt.Errorf("%w: map keys out of order", message.ErrFrame))
		}
		previous = k
		out[k] = v
	}
	return out
}
