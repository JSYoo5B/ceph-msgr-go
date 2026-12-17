package messenger

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type clientIdentification struct {
	addresses                                           []ceph.Address
	target                                              ceph.Address
	name, globalSeq, supported, required, flags, cookie uint64
}

func (i clientIdentification) payload() []byte {
	e := wire.Encoder{}
	ceph.EncodeAddresses(&e, i.addresses)
	i.target.Encode(&e)
	e.U64(i.name)
	e.U64(i.globalSeq)
	e.U64(i.supported)
	e.U64(i.required)
	e.U64(i.flags)
	e.U64(i.cookie)
	return e.Data
}

type serverIdentification struct {
	addresses                                           []ceph.Address
	name, globalSeq, supported, required, flags, cookie uint64
}

func decodeServerIdentification(d *wire.Decoder) (serverIdentification, error) {
	i := serverIdentification{ceph.DecodeAddresses(d), d.U64(), d.U64(), d.U64(), d.U64(), d.U64(), d.U64()}
	if err := d.Done(); err != nil {
		return i, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	return i, nil
}
func (rc reconnectRequest) payload() []byte {
	e := wire.Encoder{}
	ceph.EncodeAddresses(&e, rc.addresses)
	e.U64(rc.clientCookie)
	e.U64(rc.serverCookie)
	e.U64(rc.globalSeq)
	e.U64(rc.connectSeq)
	e.U64(rc.messageSeq)
	return e.Data
}
func sequenceGap(previous, next uint64) bool { return next > previous && next-previous > 1 }
func resetDecision(d *wire.Decoder, canIdentify bool) (bool, error) {
	full := d.Bool()
	if err := d.Done(); err != nil {
		return false, err
	}
	return full || !canIdentify, nil
}
