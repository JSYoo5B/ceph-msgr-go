package peertest

import (
	"bytes"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Proof constructs an independent scripted service proof with a fixed nonce.
type Proof struct {
	Key                cephx.Key
	GlobalID, SecretID uint64
	Service            uint32
	Ticket             []byte
}

const nonce = 0x1020304050607080

func (p Proof) Payload(challenge []byte) ([]byte, error) {
	a := wire.Encoder{}
	a.U8(2)
	a.U64(nonce)
	if challenge == nil {
		a.U8(0)
		a.U64(0)
	} else {
		plain, err := p.Key.Open(cephx.UsageAuthorizeChallenge, challenge)
		if err != nil {
			return nil, err
		}
		d := wire.NewDecoder(plain)
		if d.U8() != 1 {
			return nil, wire.ErrVersion
		}
		a.U8(1)
		a.U64(d.U64() + 1)
		if err := d.Done(); err != nil {
			return nil, err
		}
	}
	sealed, err := p.Key.Seal(cephx.UsageAuthorize, a.Data)
	if err != nil {
		return nil, err
	}
	e := wire.Encoder{}
	e.U8(1)
	e.U64(p.GlobalID)
	e.U32(p.Service)
	e.U8(1)
	e.U64(p.SecretID)
	e.Bytes(p.Ticket)
	e.Bytes(sealed)
	return e.Data, nil
}
func (p Proof) Finish(payload []byte, secure bool) ([]byte, error) {
	d := wire.NewDecoder(payload)
	cipher := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, err
	}
	plain, err := p.Key.Open(cephx.UsageAuthorizeReply, cipher)
	if err != nil {
		return nil, err
	}
	r := wire.NewDecoder(plain)
	v := r.U8()
	if v != 2 && (secure || v != 1) || r.U64() != nonce+1 {
		return nil, cephx.ErrIntegrity
	}
	var secret []byte
	if v == 2 {
		secret = r.Bytes()
	}
	if secure && len(secret) < 40 {
		return nil, cephx.ErrIntegrity
	}
	return secret, r.Done()
}

// ReadProof checks the scripted identity and optional ticket before opening the nonce.
func (p Proof) ReadProof(payload []byte) (uint64, bool, uint64, error) {
	d := wire.NewDecoder(payload)
	if d.U8() != 1 || d.U64() != p.GlobalID || d.U32() != p.Service || d.U8() != 1 {
		return 0, false, 0, cephx.ErrIntegrity
	}
	id, ticket := d.U64(), d.Bytes()
	if p.Ticket != nil && (id != p.SecretID || !bytes.Equal(ticket, p.Ticket)) {
		return 0, false, 0, cephx.ErrIntegrity
	}
	cipher := d.Bytes()
	if err := d.Done(); err != nil {
		return 0, false, 0, err
	}
	plain, err := p.Key.Open(cephx.UsageAuthorize, cipher)
	if err != nil {
		return 0, false, 0, err
	}
	body := wire.NewDecoder(plain)
	if body.U8() != 2 {
		return 0, false, 0, wire.ErrVersion
	}
	n, c, v := body.U64(), body.Bool(), body.U64()
	return n, c, v, body.Done()
}
