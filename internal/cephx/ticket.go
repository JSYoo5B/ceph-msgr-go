package cephx

import (
	"crypto/rand"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"io"
	"math"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Ticket issuance, the sealing half of decodeTicketInfo and parseReplies,
// used by the MON role (mon_peer.go, mon_server.go). Encodings, at the
// pinned tag:
//
//   - CryptoKey (ceph/ceph/blob/v20.2.4/src/auth/Crypto.cc CryptoKey::encode):
//     u16 type, utime_t created, u16 length and the secret.
//   - AuthTicket (ceph/ceph/blob/v20.2.4/src/auth/Auth.cc AuthTicket::encode):
//     version 2, ceph.EntityName (u32 type, string ID), u64 global ID, the
//     retired u64 auid written as CEPH_AUTH_UID_DEFAULT (all ones), utime_t
//     created and expires, AuthCapsInfo (version 1, u8 allow_all, caps
//     bufferlist) and u32 flags. renew_after is not encoded.
//   - CephXServiceTicketInfo (auth/cephx/CephxProtocol.h): version 1, the
//     AuthTicket and the session key, sealed under TICKET_INFO (0x30) with
//     the service secret (cephx_build_service_ticket_blob in
//     auth/cephx/CephxProtocol.cc) into CephXTicketBlob: version 1, u64
//     secret ID and the sealed bytes.
//   - The service ticket reply (cephx_build_service_ticket_reply): version
//     1, u32 count, then per ticket u32 service ID, version 1, the
//     CephXServiceTicket (version 1, session key, utime_t validity) sealed
//     under TICKET_SESSION_KEY (0x04) with the principal's secret, u8 whether
//     the ticket blob is encrypted, and the encoded CephXTicketBlob either as
//     a bufferlist or sealed under TICKET_BLOB (0x05) with the previous
//     session key.
//
// A caps bufferlist holds exactly one encoded string, or nothing when the
// caps text is empty, as KeyServerData::get_caps produces and as
// decodeTicketInfo requires.

const (
	usageTicketSessionKey   uint32 = 0x04
	usageTicketBlob         uint32 = 0x05
	usageConnectionSecret   uint32 = 0x03
	allOnesSecretID                = ^uint64(0)
	authUIDDefault                 = ^uint64(0)
	issuedTicketVersion            = 2
	ticketInfoVersion              = 1
	serviceTicketReplyV1           = 1
	serviceTicketEntryV1           = 1
	maxIssuedTicketsInReply        = 6
)

// ErrTicketIssue is ceph.ErrTicketIssue: ticket material that cannot be
// issued.
var ErrTicketIssue = ceph.ErrTicketIssue

// GenerateKey returns a fresh random key of kind (AES or AES256K), as
// KeyServer::generate_secret does for session keys.
func GenerateKey(kind uint16) (Key, error) { return generateKey(rand.Reader, kind) }

func generateKey(random io.Reader, kind uint16) (Key, error) {
	n := 0
	switch kind {
	case AES:
		n = 16
	case AES256K:
		n = 32
	default:
		return Key{}, ErrKey
	}
	secret := make([]byte, n)
	if _, err := io.ReadFull(random, secret); err != nil {
		return Key{}, err
	}
	return Key{kind: kind, secret: secret}, nil
}

// encodeKey appends k as a CryptoKey created at created.
func encodeKey(e *wire.Encoder, k Key, created time.Time) error {
	if (k.kind != AES || len(k.secret) != 16) && (k.kind != AES256K || len(k.secret) != 32) {
		return ErrKey
	}
	e.U16(k.kind)
	if err := encodeUtime(e, created); err != nil {
		return err
	}
	e.U16(uint16(len(k.secret)))
	e.Raw(k.secret)
	return nil
}

// encodeUtime appends a utime_t: u32 seconds and u32 nanoseconds since the
// epoch.
func encodeUtime(e *wire.Encoder, t time.Time) error {
	sec := t.Unix()
	if sec < 0 || sec > math.MaxUint32 {
		return ErrTicketIssue
	}
	e.U32(uint32(sec))
	e.U32(uint32(t.Nanosecond()))
	return nil
}

// encodeDuration appends a relative utime_t (CephXServiceTicket validity).
func encodeDuration(e *wire.Encoder, d time.Duration) error {
	if d <= 0 || d/time.Second > math.MaxUint32 {
		return ErrTicketIssue
	}
	e.U32(uint32(d / time.Second))
	e.U32(uint32(d % time.Second))
	return nil
}

func encodeEntityName(e *wire.Encoder, n ceph.EntityName) { e.U32(n.Type); e.String(n.ID) }

func decodeEntityName(d *wire.Decoder) ceph.EntityName {
	n := ceph.EntityName{Type: d.U32()}
	id := d.Bytes()
	if len(id) > maxEntityID {
		d.Fail(wire.ErrLimit)
		return ceph.EntityName{}
	}
	n.ID = string(id)
	return n
}

// issuedTicket is an AuthTicket to seal.
type issuedTicket struct {
	Name             ceph.EntityName
	GlobalID         uint64
	Created, Expires time.Time
	AllowAll         bool
	Caps             string
	Flags            uint32
}

func (t issuedTicket) encode(e *wire.Encoder) error {
	if len(t.Caps) > maxCapsBytes-4 || len(t.Name.ID) > maxEntityID {
		return ErrTicketIssue
	}
	e.U8(issuedTicketVersion)
	encodeEntityName(e, t.Name)
	e.U64(t.GlobalID)
	e.U64(authUIDDefault)
	if err := encodeUtime(e, t.Created); err != nil {
		return err
	}
	if err := encodeUtime(e, t.Expires); err != nil {
		return err
	}
	e.U8(1)
	if t.AllowAll {
		e.U8(1)
	} else {
		e.U8(0)
	}
	caps := wire.Encoder{}
	if t.Caps != "" {
		caps.String(t.Caps)
	}
	e.Bytes(caps.Data)
	e.U32(t.Flags)
	return nil
}

// sealTicketBlob builds the encoded CephXTicketBlob of t and sessionKey
// sealed with serviceSecret under secretID.
func sealTicketBlob(random io.Reader, serviceSecret Key, secretID uint64, t issuedTicket, sessionKey Key) ([]byte, error) {
	sealed, err := sealTicketInfo(random, serviceSecret, t, sessionKey)
	if err != nil {
		return nil, err
	}
	blob := wire.Encoder{}
	blob.U8(1)
	blob.U64(secretID)
	blob.Bytes(sealed)
	return blob.Data, nil
}

// issuedServiceTicket is one entry of a service ticket reply.
type issuedServiceTicket struct {
	Service    uint32
	SessionKey Key
	Validity   time.Duration
	Created    time.Time
	// Blob is the encoded CephXTicketBlob (sealTicketBlob).
	Blob []byte
}

// encodeServiceTicketReply appends a service ticket reply sealed for
// principal; a non-zero blobKey seals every ticket blob with it.
func encodeServiceTicketReply(random io.Reader, e *wire.Encoder, principal Key, tickets []issuedServiceTicket, blobKey *Key) error {
	e.U8(serviceTicketReplyV1)
	e.U32(uint32(len(tickets)))
	for _, t := range tickets {
		e.U32(t.Service)
		e.U8(serviceTicketEntryV1)
		msg := wire.Encoder{}
		msg.U8(1)
		if err := encodeKey(&msg, t.SessionKey, t.Created); err != nil {
			return err
		}
		if err := encodeDuration(&msg, t.Validity); err != nil {
			return err
		}
		sealed, err := principal.sealFrom(random, usageTicketSessionKey, msg.Data)
		if err != nil {
			return err
		}
		e.Bytes(sealed)
		if blobKey == nil {
			e.U8(0)
			e.Bytes(t.Blob)
			continue
		}
		e.U8(1)
		wrapped := wire.Encoder{}
		wrapped.Bytes(t.Blob)
		sealedBlob, err := blobKey.sealFrom(random, usageTicketBlob, wrapped.Data)
		if err != nil {
			return err
		}
		e.Bytes(sealedBlob)
	}
	return nil
}

func sealTicketInfo(random io.Reader, serviceSecret Key, t issuedTicket, sessionKey Key) ([]byte, error) {
	info := wire.Encoder{}
	info.U8(ticketInfoVersion)
	if err := t.encode(&info); err != nil {
		return nil, err
	}
	if err := encodeKey(&info, sessionKey, t.Created); err != nil {
		return nil, err
	}
	return serviceSecret.sealFrom(random, usageTicketInfo, info.Data)
}
