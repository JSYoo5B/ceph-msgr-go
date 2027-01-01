package messenger

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func newCookie() (uint64, error) {
	var p [8]byte
	for {
		if _, err := rand.Read(p[:]); err != nil {
			return 0, err
		}
		if c := binary.LittleEndian.Uint64(p[:]); c != 0 {
			return c, nil
		}
	}
}

// reconnectRequest is a decoded SESSION_RECONNECT.
type reconnectRequest struct {
	addresses                  []ceph.Address
	clientCookie, serverCookie uint64
	globalSeq, connectSeq      uint64
	messageSeq                 uint64
}

type clientIdentification struct {
	addresses                                           []ceph.Address
	target                                              ceph.Address
	name, globalSeq, supported, required, flags, cookie uint64
}

func (i clientIdentification) payload() []byte {
	e := wire.Encoder{}
	codec.EncodeAddresses(&e, i.addresses)
	codec.EncodeAddress(&e, i.target)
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
	i := serverIdentification{addresses: codec.DecodeAddresses(d), name: d.U64(), globalSeq: d.U64(), supported: d.U64(), required: d.U64(), flags: d.U64(), cookie: d.U64()}
	if err := d.Done(); err != nil {
		return i, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	return i, nil
}
func decodeReconnectRequest(d *wire.Decoder) (reconnectRequest, error) {
	var rc reconnectRequest
	rc.addresses = codec.DecodeAddresses(d)
	rc.clientCookie, rc.serverCookie = d.U64(), d.U64()
	rc.globalSeq, rc.connectSeq, rc.messageSeq = d.U64(), d.U64(), d.U64()
	if err := d.Done(); err != nil {
		return rc, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	return rc, nil
}

func (rc reconnectRequest) payload() []byte {
	e := wire.Encoder{}
	codec.EncodeAddresses(&e, rc.addresses)
	e.U64(rc.clientCookie)
	e.U64(rc.serverCookie)
	e.U64(rc.globalSeq)
	e.U64(rc.connectSeq)
	e.U64(rc.messageSeq)
	return e.Data
}
func sequenceGap(previous, next uint64) bool { return next > previous && next-previous > 1 }

type reconnectAnswer struct {
	sequence uint64
	full     bool
}

// A successful retry answer supplies the next sequence to send. A reset
// requires a new identification, which a request-owning Session cannot do.
func decodeReconnectAnswer(tag transport.Tag, d *wire.Decoder, instance *Instance, canIdentify bool) (reconnectAnswer, error) {
	var a reconnectAnswer
	if tag == transport.SessionReset {
		a.full = d.Bool()
	} else {
		a.sequence = d.U64()
	}
	if err := d.Done(); err != nil {
		return a, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	switch tag {
	case transport.SessionReset:
		if !canIdentify {
			return a, ErrSessionReset
		}
	case transport.SessionRetry, transport.SessionRetryGlobal:
		if a.sequence == ^uint64(0) {
			return a, fmt.Errorf("%w: invalid session retry", message.ErrFrame)
		}
		if tag == transport.SessionRetry {
			a.sequence++
		} else {
			next, err := instance.nextGlobalSeq(a.sequence)
			if err != nil {
				return a, err
			}
			a.sequence = next
		}
	case transport.SessionReconnectOK:
	default:
		return a, message.ErrFrame
	}
	return a, nil
}
