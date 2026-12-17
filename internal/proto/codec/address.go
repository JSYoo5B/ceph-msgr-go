package codec

import (
	"encoding/binary"
	"errors"
	"net/netip"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodeAddress appends a versioned address. An invalid Endpoint encodes no socket address.
func EncodeAddress(e *wire.Encoder, a ceph.Address) {
	p := wire.Encoder{}
	p.U32(a.Type)
	p.U32(a.Nonce)
	if !a.Endpoint.IsValid() {
		p.U32(0)
	} else {
		ip := a.Endpoint.Addr()
		var sock []byte
		if ip.Is4() {
			sock = make([]byte, 16)
			binary.LittleEndian.PutUint16(sock, 2)
			b := ip.As4()
			copy(sock[4:], b[:])
		} else {
			sock = make([]byte, 28)
			binary.LittleEndian.PutUint16(sock, 10)
			binary.BigEndian.PutUint32(sock[4:], a.FlowInfo)
			b := ip.As16()
			copy(sock[8:], b[:])
			binary.LittleEndian.PutUint32(sock[24:], a.ScopeID)
		}
		binary.BigEndian.PutUint16(sock[2:], a.Endpoint.Port())
		p.Bytes(sock)
	}
	e.U8(1)
	e.Struct(1, 1, p.Data)
}

// DecodeAddress reads a single versioned address. Check d.Err before using it.
func DecodeAddress(d *wire.Decoder) ceph.Address {
	if d.U8() != 1 {
		d.Fail(wire.ErrVersion)
		return ceph.Address{}
	}
	return decodeAddressBody(d)
}
func decodeAddressBody(d *wire.Decoder) ceph.Address {
	_, p := d.Struct(1)
	a := ceph.Address{Type: p.U32(), Nonce: p.U32()}
	sock := p.Bytes()
	if p.Err() != nil {
		d.Fail(p.Err())
		return ceph.Address{}
	}
	if len(sock) == 0 {
		return a
	}
	if len(sock) < 4 {
		d.Fail(message.ErrFrame)
		return ceph.Address{}
	}
	family := binary.LittleEndian.Uint16(sock)
	port := binary.BigEndian.Uint16(sock[2:])
	var ip netip.Addr
	switch family {
	case 0:
		// An unset entity_addr_t (AF_UNSPEC) encodes a zero-filled sockaddr,
		// as service-map daemons registered without an address do. Keep it as
		// "no endpoint"; any nonzero byte is still malformed.
		for _, b := range sock {
			if b != 0 {
				d.Fail(message.ErrFrame)
				return ceph.Address{}
			}
		}
		return a
	case 2:
		if len(sock) != 16 {
			d.Fail(message.ErrFrame)
			return ceph.Address{}
		}
		ip = netip.AddrFrom4([4]byte(sock[4:8]))
	case 10:
		if len(sock) != 28 {
			d.Fail(message.ErrFrame)
			return ceph.Address{}
		}
		ip = netip.AddrFrom16([16]byte(sock[8:24]))
		a.FlowInfo = binary.BigEndian.Uint32(sock[4:])
		a.ScopeID = binary.LittleEndian.Uint32(sock[24:])
	default:
		d.Fail(errors.New("ceph messenger: unsupported address family"))
		return ceph.Address{}
	}
	a.Endpoint = netip.AddrPortFrom(ip, port)
	return a
}

// EncodeAddresses appends an address vector with a uint32 count.
func EncodeAddresses(e *wire.Encoder, addrs []ceph.Address) {
	e.U8(2)
	e.U32(uint32(len(addrs)))
	for _, a := range addrs {
		EncodeAddress(e, a)
	}
}

// DecodeAddresses accepts a single address or a vector of up to 64 addresses.
// Discard the result if d.Err reports a decoding failure.
func DecodeAddresses(d *wire.Decoder) []ceph.Address {
	marker := d.U8()
	if marker == 1 {
		a := decodeAddressBody(d)
		return []ceph.Address{a}
	}
	if marker != 2 {
		d.Fail(wire.ErrVersion)
		return nil
	}
	n := d.Count(7, 64)
	out := make([]ceph.Address, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, DecodeAddress(d))
	}
	return out
}
