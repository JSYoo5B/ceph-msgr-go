package clienttest

import (
	"net/netip"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MonMap returns a MonMap message front for release and fsid with one MON.
func MonMap(release uint8, fsid [16]byte) []byte {
	return MonMapAddresses(release, fsid, []ceph.Address{{Type: ceph.AddressMsgr2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}})
}

// MonMapAddresses returns a MonMap message front whose MON has addresses.
func MonMapAddresses(release uint8, fsid [16]byte, addresses []ceph.Address) []byte {
	return MonMapAuthEpoch(release, fsid, addresses, 1, 0)
}

// MonMapAuthEpoch returns a MonMap message front with an explicit epoch and
// auth epoch.
func MonMapAuthEpoch(release uint8, fsid [16]byte, addresses []ceph.Address, epoch, authEpoch uint32) []byte {
	e := wire.Encoder{}
	e.Raw(fsid[:])
	e.U32(epoch)
	e.Raw(make([]byte, 16))
	features := wire.Encoder{}
	features.U64(0)
	e.Struct(1, 1, features.Data)
	e.Struct(1, 1, features.Data)
	info := wire.Encoder{}
	info.String("a")
	codec.EncodeAddresses(&info, addresses)
	e.U32(1)
	e.String("a")
	p := mapProfile(release)
	info.U16(0) // priority
	info.U16(0) // weight
	info.U32(0) // crush location
	if p.MonInfo >= 6 {
		info.U64(0) // time added
	}
	e.Struct(p.MonInfo, 1, info.Data)
	e.U32(1)
	e.String("a")
	e.U8(release)
	e.U32(0) // removed ranks
	e.U8(0)  // election strategy
	e.U32(0) // disallowed leaders
	e.U8(0)  // stretch mode
	e.String("")
	e.U32(0) // stretch marked-down monitors
	if p.MonMap >= 10 {
		e.U32(authEpoch)
		e.U32(2) // service cipher: aes256k
		e.U32(1)
		e.U32(2) // allowed cipher: aes256k
		e.U32(2) // preferred cipher: aes256k
	}
	out := wire.Encoder{}
	out.Struct(p.MonMap, 6, e.Data)
	front := wire.Encoder{}
	front.Bytes(out.Data)
	return front.Data
}

// EpochMonMap returns a Tentacle MonMap message front for fsid {1} with an
// explicit epoch and auth epoch.
func EpochMonMap(epoch, authEpoch uint32) []byte {
	return MonMapAuthEpoch(20, [16]byte{1}, []ceph.Address{{Type: ceph.AddressMsgr2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, epoch, authEpoch)
}

// MgrMap returns a MgrMap message front whose available active MGR "a" has
// GlobalID id and listens on port.
func MgrMap(epoch uint32, id uint64, port uint16) []byte {
	return Profile(20).Manager(epoch, id, port)
}

// Manager encodes the MgrMap published by this MON.
func (p Release) Manager(epoch uint32, id uint64, port uint16) []byte {
	return p.managerMap(epoch, id, true, []ceph.Address{{Type: ceph.AddressMsgr2, Endpoint: netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), port)}})
}

// MgrMapAddresses returns a MgrMap message front whose available active MGR
// "a" has GlobalID id and addresses.
func MgrMapAddresses(epoch uint32, id uint64, addresses []ceph.Address) []byte {
	return ManagerMap(epoch, id, true, addresses)
}

// ManagerMap encodes the active and standby entries of a scripted MgrMap.
func ManagerMap(epoch uint32, active uint64, available bool, addresses []ceph.Address, standbys ...uint64) []byte {
	return Profile(20).managerMap(epoch, active, available, addresses, standbys...)
}
func (p Release) managerMap(epoch uint32, active uint64, available bool, addresses []ceph.Address, standbys ...uint64) []byte {
	e := wire.Encoder{}
	e.U32(epoch)
	codec.EncodeAddresses(&e, addresses)
	e.U64(active)
	if available {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.String("a")
	e.U32(uint32(len(standbys)))
	for _, gid := range standbys {
		e.U64(gid)
		info := wire.Encoder{}
		info.U64(gid)
		info.String("x")
		info.U32(0)
		info.U32(0)
		info.U64(0)
		e.Struct(4, 1, info.Data)
	}
	e.U32(0)
	e.U32(0)
	e.U32(0)
	p.mgrMapTail(&e)
	out := wire.Encoder{}
	out.Struct(p.MgrMap, 6, e.Data)
	return out.Data
}

// MgrMapTailBytes is the v7–v14 tail after available_modules.
const MgrMapTailBytes = 44

// MgrMapTail encodes the v7–v14 MgrMap tail after available_modules.
func MgrMapTail(e *wire.Encoder) {
	Profile(20).mgrMapTail(e)
}
func (p Release) mgrMapTail(e *wire.Encoder) {
	e.U64(0) // v7 active_change timestamp
	e.U32(0) // v8 always_on_modules
	e.U64(0) // v9 active_mgr_features
	e.U32(0) // v10 last_failure_osd_epoch
	e.U32(0) // v11 client address vectors
	e.U32(0) // v12 client names
	e.U64(0) // v13 flags
	if p.MgrMap >= 14 {
		e.U32(0) // force_disabled_modules
	}
}
