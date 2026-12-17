package cephx

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const (
	defaultServices   = ceph.EntityTypeAuth | ceph.EntityTypeMgr
	supportedServices = defaultServices | ceph.EntityTypeOSD | ceph.EntityTypeMDS
	// MgrDaemonServices is native MgrStandby's fixed want_keys,
	// MON|OSD|MDS|MGR, together with the AUTH ticket every exchange returns
	// (ceph/ceph/blob/v20.2.4/src/mgr/MgrStandby.cc init). A MGR daemon
	// identity requests exactly this mask.
	MgrDaemonServices = ceph.EntityTypeMon | ceph.EntityTypeOSD | ceph.EntityTypeMDS | ceph.EntityTypeMgr | ceph.EntityTypeAuth
	// MDSDaemonServices is a native MDS's fixed want_keys, MON|OSD|MDS|MGR,
	// together with the AUTH ticket (ceph/ceph/blob/v20.2.4/src/mds/MDSDaemon.cc
	// MDSDaemon::init). An MDS daemon identity requests exactly this mask.
	MDSDaemonServices = ceph.EntityTypeMon | ceph.EntityTypeOSD | ceph.EntityTypeMDS | ceph.EntityTypeMgr | ceph.EntityTypeAuth
	// OSDDaemonServices is a native OSD's fixed want_keys, MON|OSD|MGR,
	// together with the AUTH ticket (ceph/ceph/blob/v20.2.4/src/osd/OSD.cc
	// OSD::init). An OSD daemon identity requests exactly this mask.
	OSDDaemonServices = ceph.EntityTypeMon | ceph.EntityTypeOSD | ceph.EntityTypeMgr | ceph.EntityTypeAuth
)

// ErrTicket is ceph.ErrTicket.
var ErrTicket = ceph.ErrTicket

// Ticket holds the service session key and opaque ticket issued by the MON.
type Ticket struct {
	Key                 Key
	SecretID            uint64
	Blob                []byte
	Expires, RenewAfter time.Time
	receipt             *ticketReceipt
}

// ticketReceipt identifies a successful local service-ticket parse, not server
// issuance or a rotating-key generation. It survives immutable snapshot copies
// and invalidation. A non-zero-size allocation gives each parse its own identity.
type ticketReceipt struct{ _ byte }

// ReceiptIdentity is an opaque, non-secret identity for internal test observers.
// A nil result means no parsed-ticket provenance is available.
func (t Ticket) ReceiptIdentity() any {
	if t.receipt == nil {
		return nil
	}
	return t.receipt
}

func (t Ticket) encode(e *wire.Encoder) { e.U8(1); e.U64(t.SecretID); e.Bytes(t.Blob) }

// Client is owned by one connection coordinator. Ticket updates are atomic on
// successful parsing, including renewals encrypted with the previous auth key.
type Client struct {
	Name     string
	Key      Key
	GlobalID uint64
	Tickets  map[uint32]Ticket
	services uint32
	// entity is the CEPH_ENTITY_TYPE of Name: CLIENT (zero selects it), MGR
	// for NewMgrDaemon, MDS for NewMDSDaemon or OSD for NewOSDDaemon. It is
	// the entity type of the initial request.
	entity uint32
	// challenge is the MON's server challenge of the handshake that
	// authenticated this identity. The in-session renewal proof is keyed
	// with it, as the MON's session handler keeps the same challenge.
	challenge uint64
}

// NewClient selects the service tickets requested in each MON exchange.
// Zero selects AUTH/MGR. OSD and MDS are independent optional additions.
// A requested service ticket does not establish that service transport support.
// The selection travels in the Authenticate v3 other_keys mask on initial
// authentication and renewal (ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxClientHandler.cc).
// AUTH and MGR cannot be removed, and MON, CLIENT, unknown or combined service
// identities are rejected.
func NewClient(name string, key Key, services uint32) (*Client, error) {
	if !strings.HasPrefix(name, "client.") || len(name) <= 7 || len(name) > 1024 || strings.ContainsAny(name, "\x00\r\n") {
		return nil, errors.New("cephx: identity must be client.<id>")
	}
	if key.Type() != AES && key.Type() != AES256K {
		return nil, ErrKey
	}
	if services == 0 {
		services = defaultServices
	}
	if !validServices(services) {
		return nil, errors.New("cephx: invalid requested service mask")
	}
	return &Client{Name: name, Key: key, Tickets: make(map[uint32]Ticket), services: services}, nil
}

// NewMgrDaemon selects a mgr.<id> daemon identity. It requests the fixed
// MgrDaemonServices mask on initial authentication and on renewal, and its
// initial request names the MGR entity type (0x10), not CLIENT. The mask
// selects ticket requests only: a MON ticket is requested because native
// MgrStandby requests one, and no MON or service authorizer support follows
// from it (Authorizer still builds only MGR, OSD and MDS authorizers).
func NewMgrDaemon(name string, key Key) (*Client, error) {
	if !strings.HasPrefix(name, "mgr.") || len(name) <= 4 || len(name) > 1024 || strings.ContainsAny(name, "\x00\r\n") {
		return nil, errors.New("cephx: identity must be mgr.<id>")
	}
	if key.Type() != AES && key.Type() != AES256K {
		return nil, ErrKey
	}
	return &Client{Name: name, Key: key, Tickets: make(map[uint32]Ticket), services: MgrDaemonServices, entity: ceph.EntityTypeMgr}, nil
}

// NewMDSDaemon selects an mds.<name> daemon identity. A native MDS refuses a
// name that is empty or starts with a decimal digit (main in
// ceph/ceph/blob/v20.2.4/src/ceph_mds.cc); so does this constructor. It
// requests the fixed MDSDaemonServices mask on initial authentication and on
// renewal, and its initial request names the MDS entity type (0x02). A MON
// answers its rotating-secret requests with the MDS service's rotating
// secrets, which verify the authorizers of peers dialing this MDS.
func NewMDSDaemon(name string, key Key) (*Client, error) {
	id, ok := strings.CutPrefix(name, "mds.")
	if !ok || id == "" || (id[0] >= '0' && id[0] <= '9') || len(name) > 1024 || strings.ContainsAny(name, "\x00\r\n") {
		return nil, errors.New("cephx: identity must be mds.<name>, the name not starting with a digit")
	}
	if key.Type() != AES && key.Type() != AES256K {
		return nil, ErrKey
	}
	return &Client{Name: name, Key: key, Tickets: make(map[uint32]Ticket), services: MDSDaemonServices, entity: ceph.EntityTypeMDS}, nil
}

// NewOSDDaemon selects an osd.<id> daemon identity, <id> a decimal OSD ID
// without leading zeros. It requests the fixed OSDDaemonServices mask on
// initial authentication and on renewal, and its initial request names the
// OSD entity type (4). A MON answers its rotating-secret requests with the
// OSD service's rotating secrets.
func NewOSDDaemon(name string, key Key) (*Client, error) {
	id, ok := strings.CutPrefix(name, "osd.")
	parsed, err := strconv.ParseUint(id, 10, 31)
	if !ok || err != nil || strconv.FormatUint(parsed, 10) != id {
		return nil, errors.New("cephx: identity must be osd.<id>")
	}
	if key.Type() != AES && key.Type() != AES256K {
		return nil, ErrKey
	}
	return &Client{Name: name, Key: key, Tickets: make(map[uint32]Ticket), services: OSDDaemonServices, entity: ceph.EntityTypeOSD}, nil
}

// Services returns the immutable request mask, preserved by Client value copies.
func (c *Client) Services() uint32 { return c.services }

// EntityType is the CEPH_ENTITY_TYPE of the identity: 0x08 for client.*,
// 0x10 for a NewMgrDaemon identity, 0x02 for a NewMDSDaemon identity and 0x04
// for a NewOSDDaemon identity.
func (c *Client) EntityType() uint32 {
	if c.entity == 0 {
		return ceph.EntityTypeClient
	}
	return c.entity
}

// ID is the identity without its entity-type prefix, as the initial request
// and a MGR beacon carry it.
func (c *Client) ID() string {
	_, id, _ := strings.Cut(c.Name, ".")
	return id
}

func validServices(services uint32) bool {
	return services&defaultServices == defaultServices && services&^supportedServices == 0
}

func (c *Client) validMask() bool {
	switch c.entity {
	case ceph.EntityTypeMgr:
		return c.services == MgrDaemonServices
	case ceph.EntityTypeMDS:
		return c.services == MDSDaemonServices
	case ceph.EntityTypeOSD:
		return c.services == OSDDaemonServices
	}
	return validServices(c.services)
}

// Initial returns the opening MON authentication payload for this identity.
func (c *Client) Initial() []byte {
	e := wire.Encoder{}
	e.U8(authModeMon)
	e.U32(c.EntityType())
	e.String(c.ID())
	e.U64(c.GlobalID)
	return e.Data
}
func randomUint64() (uint64, error) {
	var p [8]byte
	_, err := rand.Read(p[:])
	return binary.LittleEndian.Uint64(p[:]), err
}

// Challenge answers the MON challenge or fails if the challenge or local proof is invalid.
func (c *Client) Challenge(p []byte) ([]byte, error) {
	d := wire.NewDecoder(p)
	v := d.U8()
	challenge := d.U64()
	if err := d.Done(); err != nil {
		return nil, err
	}
	if v != 1 {
		return nil, wire.ErrVersion
	}
	nonce, err := randomUint64()
	if err != nil {
		return nil, err
	}
	p, err = c.authRequest(challenge, nonce)
	if err == nil {
		c.challenge = challenge
	}
	return p, err
}

// RenewalRequest builds the in-session CEPHX_GET_AUTH_SESSION_KEY request
// that native MonClient sends in an MAuth message when its tickets need
// renewal (ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxClientHandler.cc
// build_request). It presents the current AUTH ticket and requests the same
// service mask. It requires the server challenge of this identity's
// handshake; FinishRenewal verifies the reply.
func (c *Client) RenewalRequest() ([]byte, error) {
	if c.challenge == 0 {
		return nil, ErrTicket
	}
	nonce, err := randomUint64()
	if err != nil {
		return nil, err
	}
	return c.authRequest(c.challenge, nonce)
}

// FinishRenewal verifies an in-session renewal reply, the MAuthReply
// result_bl. The MON encodes an empty connection-secret field in session
// (CephxServiceHandler.cc passes no connection secret there), so none is
// required; any nonempty field is still decrypted and checked. The GlobalID
// is unchanged and tickets are replaced only after every entry verifies.
func (c *Client) FinishRenewal(p []byte) error {
	_, _, err := c.Finish(c.GlobalID, p, false)
	return err
}
func (c *Client) authRequest(challenge, nonce uint64) ([]byte, error) {
	if !c.validMask() {
		return nil, errors.New("cephx: invalid requested service mask")
	}
	sum, err := challengeProof(c.Key, challenge, nonce)
	if err != nil {
		return nil, err
	}
	e := wire.Encoder{}
	e.U16(requestAuthSessionKey)
	e.U8(3)
	e.U64(nonce)
	e.U64(sum)
	c.Tickets[ceph.EntityTypeAuth].encode(&e)
	e.U32(c.services)
	return e.Data, nil
}

// challengeProof is cephx_calc_client_server_challenge
// (ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc): the
// CephXChallengeBlob (server then client challenge) encrypted with an AES
// key, length-prefixed, or hashed with an aes256k key, folded by XOR over
// its whole 8-byte words. Both the client proof and the MON's check use it.
func challengeProof(key Key, server, client uint64) (uint64, error) {
	b := wire.Encoder{}
	b.U64(server)
	b.U64(client)
	var proof []byte
	if key.Type() == AES {
		ciphertext, err := key.Seal(0, b.Data)
		if err != nil {
			return 0, err
		}
		e := wire.Encoder{}
		e.Bytes(ciphertext)
		proof = e.Data
	} else {
		proof = key.Signature(b.Data)
	}
	var sum uint64
	for pos := 0; pos+8 <= len(proof); pos += 8 {
		sum ^= binary.LittleEndian.Uint64(proof[pos:])
	}
	return sum, nil
}

func parseReplies(d *wire.Decoder, secret Key, old map[uint32]Ticket, now time.Time) (map[uint32]Ticket, error) {
	if d.U8() != 1 {
		d.Fail(wire.ErrVersion)
	}
	n := d.Count(6, 32)
	out := make(map[uint32]Ticket, len(old)+n)
	for typ, t := range old {
		out[typ] = t
	}
	seen := make(map[uint32]bool)
	for i := 0; i < n && d.Err() == nil; i++ {
		typ := d.U32()
		if typ == 0 || typ&(typ-1) != 0 || typ > ceph.EntityTypeAuth || seen[typ] {
			return nil, ErrTicket
		}
		seen[typ] = true
		if d.U8() != 1 {
			return nil, wire.ErrVersion
		}
		ciphertext := d.Bytes()
		if err := d.Err(); err != nil {
			return nil, err
		}
		plain, err := secret.Open(usageTicketSessionKey, ciphertext)
		if err != nil {
			return nil, err
		}
		td := wire.NewDecoder(plain)
		version := td.U8()
		if err := td.Err(); err != nil {
			return nil, err
		}
		if version != 1 {
			return nil, wire.ErrVersion
		}
		key := DecodeKey(td)
		sec, ns := td.U32(), td.U32()
		if err := td.Err(); err != nil {
			return nil, err
		}
		if ns >= 1_000_000_000 || (sec == 0 && ns == 0) {
			return nil, ErrTicket
		}
		if err := td.Done(); err != nil {
			return nil, err
		}
		encrypted := d.Bool()
		blob := d.Bytes()
		if err := d.Err(); err != nil {
			return nil, err
		}
		if encrypted {
			previous, ok := old[typ]
			if !ok {
				return nil, ErrTicket
			}
			plain, err := previous.Key.Open(usageTicketBlob, blob)
			if err != nil {
				return nil, err
			}
			bd := wire.NewDecoder(plain)
			blob = bd.Bytes()
			if err := bd.Done(); err != nil {
				return nil, err
			}
		}
		bd := wire.NewDecoder(blob)
		version = bd.U8()
		if err := bd.Err(); err != nil {
			return nil, err
		}
		if version != 1 {
			return nil, wire.ErrVersion
		}
		sid := bd.U64()
		opaque := bd.Bytes()
		if err := bd.Done(); err != nil {
			return nil, err
		}
		validity := time.Duration(sec)*time.Second + time.Duration(ns)
		out[typ] = Ticket{Key: key, SecretID: sid, Blob: append([]byte(nil), opaque...), Expires: now.Add(validity), RenewAfter: now.Add(validity - validity/4), receipt: &ticketReceipt{}}
	}
	return out, d.Err()
}

// Finish verifies the MON auth reply and extracts the per-connection secret.
// requireConnectionSecret is true for secure mode and false only for CRC mode.
// globalID is published only after every ticket and encrypted field verifies.
func (c *Client) Finish(globalID uint64, p []byte, requireConnectionSecret bool) (Key, []byte, error) {
	d := wire.NewDecoder(p)
	typ, status := d.U16(), int32(d.U32())
	if err := d.Err(); err != nil {
		return Key{}, nil, err
	}
	if typ != requestAuthSessionKey {
		return Key{}, nil, wire.ErrVersion
	}
	if status != 0 {
		return Key{}, nil, &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: status}
	}
	now := time.Now()
	tickets, err := parseReplies(d, c.Key, c.Tickets, now)
	if err != nil {
		return Key{}, nil, err
	}
	auth, ok := tickets[ceph.EntityTypeAuth]
	if !ok {
		return Key{}, nil, ErrTicket
	}
	connection, extra := d.Bytes(), d.Bytes()
	if err := d.Done(); err != nil {
		return Key{}, nil, err
	}
	var secret []byte
	if len(connection) > 0 || requireConnectionSecret {
		cd := wire.NewDecoder(connection)
		ciphertext := cd.Bytes()
		if err := cd.Err(); err != nil {
			return Key{}, nil, err
		}
		plain, err := auth.Key.Open(usageConnectionSecret, ciphertext)
		if err != nil {
			return Key{}, nil, err
		}
		if err := cd.Done(); err != nil {
			return Key{}, nil, err
		}
		sd := wire.NewDecoder(plain)
		secret = sd.Bytes()
		if err := sd.Done(); err != nil {
			return Key{}, nil, err
		}
	}
	if len(secret) < 40 && (requireConnectionSecret || len(secret) != 0) {
		return Key{}, nil, ErrIntegrity
	}
	if len(extra) > 0 {
		ed := wire.NewDecoder(extra)
		tickets, err = parseReplies(ed, auth.Key, tickets, now)
		if err != nil {
			return Key{}, nil, err
		}
		if err := ed.Done(); err != nil {
			return Key{}, nil, err
		}
	}
	c.GlobalID, c.Tickets = globalID, tickets
	return auth.Key, append([]byte(nil), secret...), nil
}

// Authorizer owns a ticket snapshot for one service handshake across ticket renewals.
type Authorizer struct {
	ticket Ticket
	base   []byte
	nonce  uint64
	// random supplies aes256k confounders; nil is crypto/rand.
	random io.Reader
}

// Authorizer builds a service authorizer (CephXAuthorize v2 with nonce and
// challenge, src/auth/cephx/CephxProtocol.h at v20.2.4) for one requested MGR,
// OSD or MDS service from its current ticket. A ticket parsed for a service that
// was not requested enables no authorizer. An authorizer keeps the service key
// it was built with when a renewal publishes a new ticket snapshot.
func (c *Client) Authorizer(service uint32) (*Authorizer, error) {
	if (service != ceph.EntityTypeMgr && service != ceph.EntityTypeOSD && service != ceph.EntityTypeMDS) || c.services&service == 0 {
		return nil, ErrTicket
	}
	t, ok := c.Tickets[service]
	if !ok || !time.Now().Before(t.Expires) {
		return nil, ErrTicket
	}
	nonce, err := randomUint64()
	if err != nil {
		return nil, err
	}
	return buildAuthorizer(c.GlobalID, service, t, nonce, nil), nil
}

func buildAuthorizer(id uint64, service uint32, t Ticket, nonce uint64, random io.Reader) *Authorizer {
	e := wire.Encoder{}
	e.U8(1)
	e.U64(id)
	e.U32(service)
	t.encode(&e)
	return &Authorizer{ticket: t, base: e.Data, nonce: nonce, random: random}
}

// Key returns the session key from the captured ticket.
func (a *Authorizer) Key() Key { return a.ticket.Key }

// Payload builds the initial proof for a nil challenge or answers a verified service challenge. Invalid challenges fail.
func (a *Authorizer) Payload(challenge []byte) ([]byte, error) {
	e := wire.Encoder{}
	e.U8(2)
	e.U64(a.nonce)
	if len(challenge) == 0 {
		e.U8(0)
		e.U64(0)
	} else {
		plain, err := a.ticket.Key.Open(usageAuthorizeChallenge, challenge)
		if err != nil {
			return nil, err
		}
		d := wire.NewDecoder(plain)
		version := d.U8()
		if err := d.Err(); err != nil {
			return nil, err
		}
		if version != 1 {
			return nil, wire.ErrVersion
		}
		nonce := d.U64()
		if err := d.Done(); err != nil {
			return nil, err
		}
		e.U8(1)
		e.U64(nonce + 1)
	}
	random := a.random
	if random == nil {
		random = rand.Reader
	}
	p, err := a.ticket.Key.sealFrom(random, usageAuthorize, e.Data)
	if err != nil {
		return nil, err
	}
	out := wire.Encoder{}
	out.Raw(a.base)
	out.Bytes(p)
	return out.Data, nil
}

// Finish verifies the service authorizer reply, including its nonce proof.
// CRC mode permits version 1, whose reply has no connection-secret field.
func (a *Authorizer) Finish(p []byte, requireConnectionSecret bool) ([]byte, error) {
	d := wire.NewDecoder(p)
	ciphertext := d.Bytes()
	if err := d.Err(); err != nil {
		return nil, err
	}
	plain, err := a.ticket.Key.Open(usageAuthorizeReply, ciphertext)
	if err != nil {
		return nil, err
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	r := wire.NewDecoder(plain)
	version := r.U8()
	if err := r.Err(); err != nil {
		return nil, err
	}
	if version != 2 && (version != 1 || requireConnectionSecret) {
		return nil, ErrIntegrity
	}
	nonce := r.U64()
	if err := r.Err(); err != nil {
		return nil, err
	}
	if nonce != a.nonce+1 {
		return nil, ErrIntegrity
	}
	var secret []byte
	if version == 2 {
		secret = r.Bytes()
	}
	if err := r.Done(); err != nil {
		return nil, err
	}
	if len(secret) < 40 && (requireConnectionSecret || len(secret) != 0) {
		return nil, ErrIntegrity
	}
	return secret, nil
}
