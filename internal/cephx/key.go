// Package cephx implements Tentacle credential and ticket cryptography.
//
// The exchanges ride Messenger AuthRequest/ReplyMore/RequestMore/Done frames
// (the session's MonAuth and ceph.EntityTypeAuth adapters). A client.* identity's
// tickets are renewed by a new handshake. A daemon identity, a
// NewMgrDaemon mgr.<id> or NewMDSDaemon mds.<name> principal, names its MGR
// or MDS entity type, requests the fixed native mask of that daemon (MON,
// OSD, MDS, MGR and AUTH), and renews in session through MAuth/MAuthReply
// (types 17/18) with RenewalRequest and FinishRenewal; it fetches the
// rotating secrets of its own service the same way (rotating.go). For a client.*, AUTH and MGR tickets are always
// requested and OSD and MDS only when enabled; unsupported or incomplete
// service masks and unrequested service authorizers are refused before any
// proof is produced, and all services travel with the AUTH request (no
// separate principal-session-key request). A MON ticket reply is parsed
// completely before GlobalID and tickets are replaced, so an invalid later
// entry publishes nothing, and an explicit server result is kept in
// ceph.AuthenticationError. Secure mode requires a connection secret of at least
// 40 bytes from the MON and a v2 AuthorizeReply with such a secret from a
// service; CRC accepts an absent secret or a v1 reply, but a nonempty short
// secret fails in both modes and CRC never skips verification of extra
// tickets or of the service's nonce. An authorizer keeps its ticket snapshot
// across renewal. A parsed ticket is a local receipt: it shows neither
// permission, service availability nor native key generation. The service
// side, ServiceVerifier (service.go), verifies an incoming MGR service
// authorizer against rotating secrets by exact ID and runs the challenge.
//
// Source: ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxClientHandler.cc,
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxServiceHandler.cc and
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.h. Proof paths and key
// primitives are checked against source-derived and synthetic vectors, not a
// native encoder.
package cephx

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const (
	AES     uint16 = 1
	AES256K uint16 = 2
	magic   uint64 = 0xff009cad8826aa55
)

// ErrKey keeps its own message and matches ceph.ErrKey, which has the same
// meaning.
var ErrKey error = &keyError{msg: "cephx: invalid or unsupported key"}

// ErrIntegrity is ceph.ErrIntegrity.
var ErrIntegrity = ceph.ErrIntegrity

type keyError struct{ msg string }

func (e *keyError) Error() string { return e.msg }
func (e *keyError) Unwrap() error { return ceph.ErrKey }

// Key is immutable. Credentials are never included in String or error output.
type Key struct {
	kind   uint16
	secret []byte
}

func (k Key) Type() uint16     { return k.kind }
func (k Key) String() string   { return fmt.Sprintf("CephX key(type=%d)", k.kind) }
func (k Key) GoString() string { return k.String() }

// ParseKey is ceph.ParseKey for callers that work with the credential
// itself; a refusal is ErrKey.
func ParseKey(encoded string) (Key, error) {
	k, err := ceph.ParseKey(encoded)
	if err != nil {
		return Key{}, ErrKey
	}
	return FromKey(k), nil
}

// FromKey is the credential of a key that ceph.ParseKey accepted; the zero
// ceph.Key gives the zero Key, which every handshake refuses.
func FromKey(k ceph.Key) Key {
	p, _ := k.MarshalBinary()
	d := wire.NewDecoder(p)
	key := DecodeKey(d)
	if d.Done() != nil {
		return Key{}
	}
	return key
}

func DecodeKey(d *wire.Decoder) Key {
	typ := d.U16()
	d.U32()
	ns := d.U32()
	n := d.U16()
	p := d.Raw(uint32(n))
	if ns >= 1_000_000_000 || (typ != AES && typ != AES256K) || (typ == AES && n != 16) || (typ == AES256K && n != 32) {
		d.Fail(ErrKey)
	}
	if d.Err() != nil {
		return Key{}
	}
	return Key{kind: typ, secret: append([]byte(nil), p...)}
}

func (k Key) Signature(p []byte) []byte {
	h := hmac.New(sha256.New, k.secret)
	h.Write(p)
	return h.Sum(nil)
}

func (k Key) derive(usage uint32, kind byte, n int) []byte {
	p := make([]byte, 14)
	binary.BigEndian.PutUint32(p, 1)
	binary.BigEndian.PutUint32(p[4:], usage)
	p[8] = kind
	binary.BigEndian.PutUint32(p[10:], uint32(n*8))
	h := hmac.New(sha512.New384, k.secret)
	h.Write(p)
	return h.Sum(nil)[:n]
}

func (k Key) Encrypt(usage uint32, p []byte) ([]byte, error) {
	return k.encryptFrom(rand.Reader, usage, p)
}

// encryptFrom is Encrypt drawing the aes256k confounder from random.
func (k Key) encryptFrom(random io.Reader, usage uint32, p []byte) ([]byte, error) {
	if len(p) > wire.DefaultLimit {
		return nil, wire.ErrLimit
	}
	conf := make([]byte, 16)
	if k.kind == AES256K {
		if _, err := io.ReadFull(random, conf); err != nil {
			return nil, err
		}
	}
	return k.encrypt(usage, p, conf)
}

func (k Key) encrypt(usage uint32, p, conf []byte) ([]byte, error) {
	switch k.kind {
	case AES:
		block, err := aes.NewCipher(k.secret)
		if err != nil {
			return nil, ErrKey
		}
		n := 16 - len(p)%16
		out := make([]byte, len(p)+n)
		copy(out, p)
		for i := len(p); i < len(out); i++ {
			out[i] = byte(n)
		}
		cipher.NewCBCEncrypter(block, []byte("cephsageyudagreg")).CryptBlocks(out, out)
		return out, nil
	case AES256K:
		if len(conf) != 16 {
			return nil, ErrKey
		}
		plain := append(append([]byte(nil), conf...), p...)
		block, err := aes.NewCipher(k.derive(usage, 0xaa, 32))
		if err != nil {
			return nil, ErrKey
		}
		out := encryptCTS(block, plain)
		h := hmac.New(sha512.New384, k.derive(usage, 0x55, 24))
		h.Write(make([]byte, 16))
		h.Write(out)
		return append(out, h.Sum(nil)[:24]...), nil
	default:
		return nil, ErrKey
	}
}

func (k Key) Decrypt(usage uint32, p []byte) ([]byte, error) {
	if len(p) > wire.DefaultLimit {
		return nil, wire.ErrLimit
	}
	switch k.kind {
	case AES:
		if len(p) == 0 || len(p)%16 != 0 {
			return nil, ErrIntegrity
		}
		block, err := aes.NewCipher(k.secret)
		if err != nil {
			return nil, ErrKey
		}
		out := append([]byte(nil), p...)
		cipher.NewCBCDecrypter(block, []byte("cephsageyudagreg")).CryptBlocks(out, out)
		n := int(out[len(out)-1])
		valid := subtle.ConstantTimeLessOrEq(1, n) & subtle.ConstantTimeLessOrEq(n, 16)
		for i := 1; i <= 16; i++ {
			check := subtle.ConstantTimeLessOrEq(i, n)
			valid &= 1 ^ (check & (1 ^ subtle.ConstantTimeByteEq(out[len(out)-i], byte(n))))
		}
		if valid != 1 {
			return nil, ErrIntegrity
		}
		return out[:len(out)-n], nil
	case AES256K:
		if len(p) < 40 {
			return nil, ErrIntegrity
		}
		body, tag := p[:len(p)-24], p[len(p)-24:]
		h := hmac.New(sha512.New384, k.derive(usage, 0x55, 24))
		h.Write(make([]byte, 16))
		h.Write(body)
		if !hmac.Equal(tag, h.Sum(nil)[:24]) {
			return nil, ErrIntegrity
		}
		block, err := aes.NewCipher(k.derive(usage, 0xaa, 32))
		if err != nil {
			return nil, ErrKey
		}
		out := decryptCTS(block, body)
		return out[16:], nil
	default:
		return nil, ErrKey
	}
}

// Seal/Open apply Ceph's version + magic envelope. The caller handles the
// outer uint32-length encoding used for encrypted bufferlists.
func (k Key) Seal(usage uint32, payload []byte) ([]byte, error) {
	return k.sealFrom(rand.Reader, usage, payload)
}

// sealFrom is Seal drawing the aes256k confounder from random.
func (k Key) sealFrom(random io.Reader, usage uint32, payload []byte) ([]byte, error) {
	e := wire.Encoder{}
	e.U8(1)
	e.U64(magic)
	e.Raw(payload)
	return k.encryptFrom(random, usage, e.Data)
}
func (k Key) Open(usage uint32, ciphertext []byte) ([]byte, error) {
	p, err := k.Decrypt(usage, ciphertext)
	if err != nil {
		return nil, err
	}
	d := wire.NewDecoder(p)
	v, m := d.U8(), d.U64()
	if v != 1 || m != magic || d.Err() != nil {
		return nil, ErrIntegrity
	}
	return d.Raw(uint32(d.Remaining())), nil
}

// CBC-CS3: swap the final two CBC blocks, truncating the last output block to
// the original tail size. A single block is ordinary CBC with the zero IV.
func encryptCTS(block cipher.Block, p []byte) []byte {
	out := make([]byte, (len(p)+15)&^15)
	copy(out, p)
	cipher.NewCBCEncrypter(block, make([]byte, 16)).CryptBlocks(out, out)
	if len(out) == 16 {
		return out
	}
	n := len(out)
	prefix := n - 32
	tail := len(p) - prefix - 16
	last := append([]byte(nil), out[n-16:]...)
	penultimate := append([]byte(nil), out[n-32:n-16]...)
	copy(out[prefix:], last)
	copy(out[prefix+16:], penultimate[:tail])
	return out[:len(p)]
}
func decryptCTS(block cipher.Block, p []byte) []byte {
	if len(p) == 16 {
		out := make([]byte, 16)
		block.Decrypt(out, p)
		return out
	}
	prefix := ((len(p)+15)/16 - 2) * 16
	tail := len(p) - prefix - 16
	x := make([]byte, 16)
	block.Decrypt(x, p[prefix:prefix+16])
	penultimate := append([]byte(nil), x...)
	copy(penultimate, p[prefix+16:])
	cbc := make([]byte, prefix+16)
	copy(cbc, p[:prefix])
	copy(cbc[prefix:], penultimate)
	cipher.NewCBCDecrypter(block, make([]byte, 16)).CryptBlocks(cbc, cbc)
	for i := 0; i < tail; i++ {
		x[i] ^= penultimate[i]
	}
	return append(cbc, x[:tail]...)
}

// KeyringValue returns k in the base64 form of a keyring's "key =" value
// (ParseKey's input), with a zero creation time. It is secret material, for
// a consumer that hands a received key to an API taking that form.
func (k Key) KeyringValue() (string, error) {
	e := wire.Encoder{}
	if err := encodeKey(&e, k, time.Unix(0, 0)); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(e.Data), nil
}
