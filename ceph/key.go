package ceph

import (
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Key types of CryptoKey (ceph/ceph/blob/v20.2.4/src/auth/Crypto.h) that a
// Key admits: CEPH_CRYPTO_AES and the Tentacle CEPH_CRYPTO_AES256KRB5.
const (
	// KeyTypeAES identifies the AES CephX key format.
	KeyTypeAES uint16 = 1
	// KeyTypeAES256K identifies the AES256K CephX key format.
	KeyTypeAES256K uint16 = 2
)

// ErrKey refuses a CephX secret that is not one well-formed AES or aes256k
// CryptoKey.
var ErrKey = errors.New("ceph: invalid or unsupported key")

// Key is an opaque CephX credential. Formatting redacts its key material.
type Key struct{ encoded []byte }

// ParseKey decodes one base64 CephX secret, the value after "key =" in a
// keyring, and accepts only AES and Tentacle aes256k keys. The caller selects
// the identity and loads any keyring or configuration text.
func ParseKey(base64Key string) (Key, error) {
	if len(base64Key) > 128 {
		return Key{}, ErrKey
	}
	p, err := base64.StdEncoding.Strict().DecodeString(base64Key)
	if err != nil {
		return Key{}, ErrKey
	}
	d := wire.NewDecoder(p)
	typ := d.U16()
	d.U32()
	ns := d.U32()
	n := d.U16()
	d.Raw(uint32(n))
	if d.Done() != nil || ns >= 1_000_000_000 || (typ != KeyTypeAES || n != 16) && (typ != KeyTypeAES256K || n != 32) {
		return Key{}, ErrKey
	}
	return Key{encoded: p}, nil
}

// Type is the key's CryptoKey type, 0 for the zero Key.
func (k Key) Type() uint16 {
	if len(k.encoded) < 2 {
		return 0
	}
	return uint16(k.encoded[0]) | uint16(k.encoded[1])<<8
}

func (k Key) String() string   { return fmt.Sprintf("CephX key(type=%d)", k.Type()) }
func (k Key) GoString() string { return k.String() }

// MarshalBinary returns a copy of the key's CryptoKey encoding, which carries
// the secret; it is empty for the zero Key.
func (k Key) MarshalBinary() ([]byte, error) {
	return append([]byte(nil), k.encoded...), nil
}
