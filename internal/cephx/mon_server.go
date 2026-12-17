package cephx

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"io"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The Go implementation of CephX for an accepting MON (AUTH_MODE_MON)
// is independent.
// Protocol behaviour was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// Monitor::handle_auth_request in ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc
// and CephxServiceHandler::start_session, handle_request and
// verify_old_ticket in
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxServiceHandler.cc. The
// cryptography and codecs are the library's; every piece of KeyServer state
// (entity secrets, caps, rotating service secrets, global ID allocation and
// reclaim policy) is the consumer's, read through MonKeyServer for each
// request.
//
// Handshake (AUTH_REQUEST and AUTH_REQUEST_MORE payloads, Verify):
//
//  1. The first payload is u8 mode, which must be AUTH_MODE_MON (10 to 19,
//     auth/Auth.h; anything else is -EACCES), the ceph.EntityName and the u64
//     global ID the peer claims (0 for a new one). The consumer's
//     StartSession keeps or assigns the global ID; ErrMonAuthBusy refuses
//     with -EBUSY, as native does before the first quorum commit of the auth
//     service or when no global ID can be assigned. The answer is the
//     CephXServerChallenge (version 1, a random nonzero u64), sent in
//     AUTH_REPLY_MORE; a new global ID starts NEW_PENDING, a presented one
//     RECLAIM_PENDING.
//  2. The second payload is a CEPHX_GET_AUTH_SESSION_KEY request (below);
//     its success completes the exchange (AUTH_DONE) with the AUTH session
//     key, which signs the transcripts, and the connection secret.
//
// Request types (CephXRequestHeader u16; the reply starts with
// CephXResponseHeader, u16 type and s32 status):
//
//   - CEPHX_GET_AUTH_SESSION_KEY 0x0100: CephXAuthenticate (version 1 to 3:
//     client challenge, proof key, the old AUTH ticket blob, and from version
//     2 the other_keys mask; versions below 3 may omit the old ticket). The
//     proof must equal cephx_calc_client_server_challenge of the entity's
//     secret, or else of its pending secret (the consumer is told through
//     UsedPendingKey when the pending secret is tried, before that
//     comparison); otherwise -EACCES, as is an unknown entity. The old
//     ticket then decides the global-ID status: a new ID requires no ticket
//     (-EINVAL for a superfluous one) and becomes NEW_OK, or NEW_NOT_EXPOSED
//     for a request that may omit it; a reclaimed ID requires a ticket sealed
//     with an AUTH secret the consumer still holds and naming the same
//     global ID (RECLAIM_OK, and the new ticket blob is sealed with the old
//     session key), or, with InsecureReclaim and a request that may omit it,
//     becomes RECLAIM_INSECURE; otherwise -EACCES. The reply is the AUTH
//     ticket (the entity, the global ID, no caps, the consumer's current AUTH
//     secret and its TTL; -EIO without one) sealed for the secret that
//     proved the request; then, unless the entity's MON caps are missing or
//     empty (-EACCES), for a request with other_keys, the connection secret
//     sealed with the session key under AUTH_CONNECTION_SECRET (0x03) and the
//     service tickets for every other_keys bit but AUTH, sealed with the
//     session key. A service whose current secret the consumer lacks is left
//     out of that set (native builds a ticket with an empty key there). The
//     session key has the entity secret's type.
//   - CEPHX_GET_PRINCIPAL_SESSION_KEY 0x0200 (in session only): an AUTH
//     service authorizer, verified in one round without a challenge against
//     the consumer's AUTH secret of its ID, then CephXServiceTicketRequest
//     (version 1, u32 keys). Each requested service but AUTH gets a ticket
//     for the authorizer ticket's entity and global ID, with the entity's caps
//     for that service and a session key of the AUTH session key's type,
//     sealed with that AUTH session key. A service without a current secret
//     is skipped; when none was found and one was missing the status is
//     -EACCES, still followed by the (empty) ticket reply.
//   - CEPHX_GET_ROTATING_KEY 0x0400 (in session only): the rotating
//     secrets of the entity's own service type sealed with the entity's
//     secret under ROTATING_SECRET (0x20); -EACCES without them.
//
// Any other request type is -EINVAL; an undecodable header -EPERM. Stricter
// than native: every request must end where its structure ends, and the
// handshake accepts only CEPHX_GET_AUTH_SESSION_KEY in its second round.

// Native return codes (Linux errno values) carried by MonAuthError.
const (
	CodeEPERM      int32 = -1
	CodeEIO        int32 = -5
	CodeEACCES     int32 = -13
	CodeEBUSY      int32 = -16
	CodeEINVAL     int32 = -22
	CodeEOPNOTSUPP int32 = -95
)

const (
	authModeMon         = 10
	authModeMonMax      = 19
	requestPrincipalKey = 0x0200
	maxAuthenticateV    = 3
)

// GlobalIDStatus is the CephxServiceHandler global_id_status_t of a session.
type GlobalIDStatus uint8

const (
	GlobalIDNone GlobalIDStatus = iota
	GlobalIDNewPending
	GlobalIDNewOK
	GlobalIDNewNotExposed
	GlobalIDReclaimPending
	GlobalIDReclaimOK
	GlobalIDReclaimInsecure
)

func (s GlobalIDStatus) String() string {
	return [...]string{"none", "new_pending", "new_ok", "new_not_exposed", "reclaim_pending", "reclaim_ok", "reclaim_insecure"}[min(int(s), 6)]
}

// MonAuthError is a refused AUTH_MODE_MON request with its native return
// code. Reason names the failed check without key or ticket material.
type MonAuthError struct {
	Code   int32
	Reason string
}

func (e *MonAuthError) Error() string {
	return "cephx: MON authentication refused: " + e.Reason
}

func monRefuse(code int32, reason string) *MonAuthError {
	return &MonAuthError{Code: code, Reason: reason}
}

// MonEntitySecrets is one entity's secret and, during a key rotation, its
// pending secret (zero when none).
type MonEntitySecrets struct {
	Secret, Pending Key
}

// MonServiceSecret is the current rotating secret of a service, which seals
// the tickets issued for it, and the lifetime those tickets get.
type MonServiceSecret struct {
	ID     uint64
	Secret Key
	TTL    time.Duration
}

// MonKeyServer is the consumer's KeyServer state. Its methods are called on
// handshake and session goroutines, possibly concurrently, and must not
// block on them.
type MonKeyServer interface {
	// StartSession keeps a nonzero global ID or assigns one for zero. An
	// error refuses the session: ErrMonAuthBusy with -EBUSY, any other with
	// -EACCES.
	StartSession(entity ceph.EntityName, globalID uint64) (uint64, error)
	// Entity returns the entity's secrets, or false for an unknown entity.
	Entity(entity ceph.EntityName) (MonEntitySecrets, bool)
	// UsedPendingKey reports that the server fell back to entity's pending
	// secret because the current one did not match (native
	// note_used_pending_key in CephxServiceHandler::handle_request). It is
	// called before the proof made with the pending secret is compared, so
	// the attempt may still be refused: it is not verified proof, and not a
	// completed rotation.
	UsedPendingKey(entity ceph.EntityName)
	// ServiceSecret is the current secret of service (CEPH_ENTITY_TYPE).
	ServiceSecret(service uint32) (MonServiceSecret, bool)
	// ServiceSecretByID is the secret of service with exactly id.
	ServiceSecretByID(service uint32, id uint64) (Key, bool)
	// Caps returns the entity's caps for service, or false when it has no
	// entry. Missing entries grant nothing. Explicit MON caps also apply to MON service tickets.
	Caps(entity ceph.EntityName, service uint32) (allowAll bool, caps string, ok bool)
	// Rotating returns the rotating secrets of the entity's service type.
	Rotating(entity ceph.EntityName) (RotatingSecrets, bool)
}

// MonAuthServer runs the AUTH_MODE_MON exchange of one connection and then
// that session's in-session requests. It is not safe for concurrent use.
type MonAuthServer struct {
	keys            MonKeyServer
	secretLength    int
	insecureReclaim bool
	random          io.Reader
	now             func() time.Time

	rounds    int
	started   bool
	entity    ceph.EntityName
	globalID  uint64
	status    GlobalIDStatus
	challenge uint64

	lastReason string

	done       bool
	ticket     PeerTicket
	sessionKey Key
	secret     []byte
}

// NewMonAuthServer serves one accepted connection. secure selects the
// secure-mode connection secret (64 bytes); insecureReclaim is native
// auth_allow_insecure_global_id_reclaim.
func NewMonAuthServer(keys MonKeyServer, secure, insecureReclaim bool) *MonAuthServer {
	s := &MonAuthServer{keys: keys, insecureReclaim: insecureReclaim, random: rand.Reader, now: time.Now}
	if secure {
		s.secretLength = secureConnectionSecret
	}
	return s
}

// Verify runs one handshake round: the AUTH_REPLY_MORE payload with done
// false, or the AUTH_DONE payload with done true. A refusal is a
// *MonAuthError.
func (s *MonAuthServer) Verify(payload []byte) ([]byte, bool, error) {
	if s.done || s.rounds >= 2 {
		return nil, false, monRefuse(CodeEACCES, "too many authentication rounds")
	}
	s.rounds++
	if s.rounds == 1 {
		reply, err := s.start(payload)
		return reply, false, err
	}
	d := wire.NewDecoder(payload)
	typ := d.U16()
	if d.Err() != nil {
		return nil, false, monRefuse(CodeEPERM, "undecodable request header")
	}
	if typ != requestAuthSessionKey {
		return nil, false, monRefuse(CodeEACCES, "handshake request is not an auth session key request")
	}
	result, status := s.authSessionKey(d, s.secretLength, true)
	if status != 0 {
		return nil, false, monRefuse(status, s.reason(status))
	}
	s.done = true
	return result, true, nil
}

// reason is the check behind a refusal of status.
func (s *MonAuthServer) reason(status int32) string {
	if s.lastReason != "" {
		return s.lastReason
	}
	return "status " + strconv.Itoa(int(status))
}

func (s *MonAuthServer) start(payload []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, monRefuse(CodeEACCES, "empty auth payload")
	}
	d := wire.NewDecoder(payload)
	mode := d.U8()
	if mode < authModeMon || mode > authModeMonMax {
		return nil, monRefuse(CodeEACCES, "not an AUTH_MODE_MON request")
	}
	entity := decodeEntityName(d)
	claimed := d.U64()
	if d.Done() != nil {
		return nil, monRefuse(CodeEACCES, "undecodable AUTH_MODE_MON request")
	}
	id, err := s.keys.StartSession(entity, claimed)
	if err != nil || id == 0 {
		if errors.Is(err, ceph.ErrMonAuthBusy) {
			return nil, monRefuse(CodeEBUSY, "auth service busy")
		}
		return nil, monRefuse(CodeEACCES, "session refused by the key server")
	}
	if claimed != 0 && id != claimed {
		return nil, monRefuse(CodeEACCES, "key server changed a presented global ID")
	}
	s.entity, s.globalID, s.started = entity, id, true
	s.status = GlobalIDReclaimPending
	if claimed == 0 {
		s.status = GlobalIDNewPending
	}
	var p [8]byte
	for s.challenge == 0 {
		if _, err := io.ReadFull(s.random, p[:]); err != nil {
			return nil, err
		}
		s.challenge = binary.LittleEndian.Uint64(p[:])
	}
	e := wire.Encoder{}
	e.U8(1)
	e.U64(s.challenge)
	return e.Data, nil
}

// Handle answers one in-session CephX request (an MAuth auth_payload after
// the handshake) with the result bytes and status native puts in
// MAuthReply. An in-session GET_AUTH_SESSION_KEY carries no connection
// secret.
func (s *MonAuthServer) Handle(request []byte) ([]byte, int32) {
	s.lastReason = ""
	if !s.done {
		s.lastReason = "no authenticated session"
		return nil, CodeEACCES
	}
	d := wire.NewDecoder(request)
	typ := d.U16()
	if d.Err() != nil {
		s.lastReason = "undecodable request header"
		return nil, CodeEPERM
	}
	switch typ {
	case requestAuthSessionKey:
		return s.authSessionKey(d, 0, false)
	case requestPrincipalKey:
		return s.principalSessionKey(d)
	case requestRotatingKey:
		return s.rotatingKey(d)
	}
	s.lastReason = "unknown request type"
	return nil, CodeEINVAL
}

// LastRefusal names the check behind the latest nonzero Handle status.
func (s *MonAuthServer) LastRefusal() string { return s.lastReason }

func responseHeader(e *wire.Encoder, typ uint16, status int32) {
	e.U16(typ)
	e.U32(uint32(status))
}

func (s *MonAuthServer) fail(status int32, reason string) ([]byte, int32) {
	s.lastReason = reason
	return nil, status
}

func (s *MonAuthServer) authSessionKey(d *wire.Decoder, secretLength int, handshake bool) ([]byte, int32) {
	s.lastReason = ""
	version := d.U8()
	clientChallenge := d.U64()
	proof := d.U64()
	oldVersion := d.U8()
	oldSecretID := d.U64()
	oldBlob := d.Bytes()
	var otherKeys uint32
	if version >= 2 {
		otherKeys = d.U32()
	}
	if d.Done() != nil || version < 1 || version > maxAuthenticateV || oldVersion != 1 {
		return s.fail(CodeEPERM, "undecodable authenticate request")
	}
	mayOmit := version < 3
	secrets, ok := s.keys.Entity(s.entity)
	if !ok {
		return s.fail(CodeEACCES, "unknown entity")
	}
	if s.challenge == 0 {
		return s.fail(CodeEACCES, "no server challenge")
	}
	used := secrets.Secret
	expected, err := challengeProof(used, s.challenge, clientChallenge)
	if (err != nil || expected != proof) && secrets.Pending.kind != 0 {
		if pending, perr := challengeProof(secrets.Pending, s.challenge, clientChallenge); perr == nil {
			used, expected, err = secrets.Pending, pending, nil
			s.keys.UsedPendingKey(s.entity)
		}
	}
	if err != nil {
		return s.fail(CodeEACCES, "proof cannot be computed")
	}
	if expected != proof {
		return s.fail(CodeEACCES, "proof does not match")
	}
	var reclaimKey *Key
	if status, reason := s.verifyOldTicket(mayOmit, oldSecretID, oldBlob, &reclaimKey); status != 0 {
		return s.fail(status, reason)
	}
	auth, ok := s.keys.ServiceSecret(ceph.EntityTypeAuth)
	if !ok {
		return s.fail(CodeEIO, "no AUTH service secret")
	}
	now := s.now()
	sessionKey, err := generateKey(s.random, secrets.Secret.kind)
	if err != nil {
		return s.fail(CodeEIO, "session key")
	}
	parent := issuedTicket{Name: s.entity, GlobalID: s.globalID, Created: now, Expires: now.Add(auth.TTL)}
	blob, err := sealTicketBlob(s.random, auth.Secret, auth.ID, parent, sessionKey)
	if err != nil {
		return s.fail(CodeEIO, "AUTH ticket")
	}
	e := wire.Encoder{}
	responseHeader(&e, requestAuthSessionKey, 0)
	entry := issuedServiceTicket{Service: ceph.EntityTypeAuth, SessionKey: sessionKey, Validity: auth.TTL, Created: now, Blob: blob}
	if err := encodeServiceTicketReply(s.random, &e, used, []issuedServiceTicket{entry}, reclaimKey); err != nil {
		return s.fail(CodeEIO, "AUTH ticket reply")
	}
	allowAll, caps, ok := s.keys.Caps(s.entity, ceph.EntityTypeMon)
	if !ok {
		return s.fail(CodeEACCES, "no MON caps")
	}
	if caps == "" {
		return s.fail(CodeEACCES, "empty MON caps")
	}
	var secret []byte
	if otherKeys != 0 {
		if !handshake {
			// In session native passes no connection secret: an empty field.
			e.Bytes(nil)
		} else {
			secret = make([]byte, secretLength)
			if _, err := io.ReadFull(s.random, secret); err != nil {
				return s.fail(CodeEACCES, "connection secret")
			}
			inner := wire.Encoder{}
			inner.Bytes(secret)
			sealed, err := sessionKey.sealFrom(s.random, usageConnectionSecret, inner.Data)
			if err != nil {
				return s.fail(CodeEACCES, "connection secret")
			}
			wrapped := wire.Encoder{}
			wrapped.Bytes(sealed)
			e.Bytes(wrapped.Data)
		}
		extra, err := s.serviceTickets(otherKeys, parent, secrets.Secret.kind, sessionKey, now)
		if err != nil {
			return s.fail(CodeEIO, "service tickets")
		}
		e.Bytes(extra)
	}
	if !s.done {
		s.sessionKey, s.secret = sessionKey, secret
		s.ticket = PeerTicket{EntityType: s.entity.Type, EntityID: s.entity.ID, GlobalID: s.globalID, SecretID: auth.ID,
			Created: parent.Created.UTC(), Expires: parent.Expires.UTC(), AllowAll: allowAll, Caps: caps}
	}
	return e.Data, 0
}

// serviceTickets issues the tickets of mask (AUTH excluded) for parent's
// entity, sealed with sessionKey, as an encoded service ticket reply; an
// empty result when there are none.
func (s *MonAuthServer) serviceTickets(mask uint32, parent issuedTicket, keyType uint16, sessionKey Key, now time.Time) ([]byte, error) {
	tickets, _, err := s.issue(mask, parent, keyType, now)
	if err != nil || len(tickets) == 0 {
		return nil, err
	}
	e := wire.Encoder{}
	if err := encodeServiceTicketReply(s.random, &e, sessionKey, tickets, nil); err != nil {
		return nil, err
	}
	return e.Data, nil
}

// issue builds one ticket per requested service but AUTH, in ascending
// service order; missing counts services without a current secret.
func (s *MonAuthServer) issue(mask uint32, parent issuedTicket, keyType uint16, now time.Time) (tickets []issuedServiceTicket, missing int, err error) {
	for service := uint32(1); service != 0 && service <= mask; service <<= 1 {
		if mask&service == 0 || service == ceph.EntityTypeAuth {
			continue
		}
		secret, ok := s.keys.ServiceSecret(service)
		if !ok {
			missing++
			continue
		}
		if len(tickets) == maxIssuedTicketsInReply {
			return nil, 0, ErrTicketIssue
		}
		kind := min(keyType, secret.Secret.kind)
		sessionKey, err := generateKey(s.random, kind)
		if err != nil {
			return nil, 0, err
		}
		ticket := parent
		ticket.Created, ticket.Expires = now, now.Add(secret.TTL)
		ticket.AllowAll, ticket.Caps = false, ""
		if all, caps, found := s.keys.Caps(parent.Name, service); found {
			ticket.AllowAll, ticket.Caps = all, caps
		}
		blob, err := sealTicketBlob(s.random, secret.Secret, secret.ID, ticket, sessionKey)
		if err != nil {
			return nil, 0, err
		}
		tickets = append(tickets, issuedServiceTicket{Service: service, SessionKey: sessionKey, Validity: secret.TTL, Created: now, Blob: blob})
	}
	return tickets, missing, nil
}

// verifyOldTicket is CephxServiceHandler::verify_old_ticket.
func (s *MonAuthServer) verifyOldTicket(mayOmit bool, secretID uint64, blob []byte, reclaimKey **Key) (int32, string) {
	if s.status == GlobalIDNewPending {
		if len(blob) > 0 {
			return CodeEINVAL, "superfluous ticket for a new global ID"
		}
		s.status = GlobalIDNewOK
		if mayOmit {
			s.status = GlobalIDNewNotExposed
		}
		return 0, ""
	}
	// Every later request, also an in-session renewal of a new global ID,
	// reclaims: it must present the ticket it was issued.
	insecure := func(reason string) (int32, string) {
		if s.insecureReclaim && mayOmit {
			s.status = GlobalIDReclaimInsecure
			return 0, ""
		}
		return CodeEACCES, reason
	}
	if len(blob) == 0 {
		return insecure("reclaim without a ticket")
	}
	key, ok := s.keys.ServiceSecretByID(ceph.EntityTypeAuth, secretID)
	if !ok || secretID == allOnesSecretID {
		return insecure("reclaim with an undecodable ticket")
	}
	ticket, sessionKey, err := decodeTicketInfo(key, blob)
	if err != nil {
		return insecure("reclaim with an undecodable ticket")
	}
	if ticket.GlobalID != s.globalID {
		return insecure("reclaim with a mismatching ticket")
	}
	s.status = GlobalIDReclaimOK
	*reclaimKey = &sessionKey
	return 0, ""
}

func (s *MonAuthServer) principalSessionKey(d *wire.Decoder) ([]byte, int32) {
	ticket, sessionKey, err := verifyAuthorizerOnce(d, ceph.EntityTypeAuth, func(id uint64) (Key, bool) {
		return s.keys.ServiceSecretByID(ceph.EntityTypeAuth, id)
	})
	if err != nil {
		return s.fail(CodeEACCES, "AUTH authorizer refused")
	}
	version := d.U8()
	keys := d.U32()
	if d.Done() != nil || version != 1 {
		return s.fail(CodeEPERM, "undecodable service ticket request")
	}
	now := s.now()
	parent := issuedTicket{Name: ceph.EntityName{Type: ticket.EntityType, ID: ticket.EntityID}, GlobalID: ticket.GlobalID,
		Created: ticket.Created, Expires: ticket.Expires, AllowAll: ticket.AllowAll, Caps: ticket.Caps, Flags: ticket.Flags}
	tickets, missing, err := s.issue(keys, parent, sessionKey.kind, now)
	if err != nil {
		return s.fail(CodeEIO, "service tickets")
	}
	status := int32(0)
	if len(tickets) == 0 && missing > 0 {
		status = CodeEACCES
		s.lastReason = "no service secret for any requested service"
	}
	e := wire.Encoder{}
	responseHeader(&e, requestPrincipalKey, status)
	if err := encodeServiceTicketReply(s.random, &e, sessionKey, tickets, nil); err != nil {
		return s.fail(CodeEIO, "service ticket reply")
	}
	return e.Data, status
}

func (s *MonAuthServer) rotatingKey(d *wire.Decoder) ([]byte, int32) {
	if d.Done() != nil {
		return s.fail(CodeEPERM, "undecodable rotating request")
	}
	e := wire.Encoder{}
	responseHeader(&e, requestRotatingKey, 0)
	secrets, ok := s.keys.Entity(s.entity)
	set, found := s.keys.Rotating(s.entity)
	if !ok || !found || len(set.Keys) > maxRotatingKeys {
		s.lastReason = "no rotating secrets for the entity"
		return e.Data, CodeEACCES
	}
	r := wire.Encoder{}
	r.U8(1)
	r.U32(uint32(len(set.Keys)))
	for _, k := range set.Keys {
		r.U64(k.ID)
		r.U8(1)
		if err := encodeKey(&r, k.Key, time.Unix(0, 0)); err != nil {
			s.lastReason = "rotating secret"
			return e.Data, CodeEACCES
		}
		if err := encodeUtime(&r, k.Expires); err != nil {
			s.lastReason = "rotating secret"
			return e.Data, CodeEACCES
		}
	}
	r.U64(set.MaxVersion)
	sealed, err := secrets.Secret.sealFrom(s.random, usageRotatingSecret, r.Data)
	if err != nil {
		s.lastReason = "rotating secret"
		return e.Data, CodeEACCES
	}
	e.Bytes(sealed)
	return e.Data, 0
}

// verifyAuthorizerOnce is cephx_verify_authorizer without a challenge
// (CEPHX_GET_PRINCIPAL_SESSION_KEY): it decodes the authorizer from d,
// leaving d after it, and checks the service, the ticket and the authorize
// request.
func verifyAuthorizerOnce(d *wire.Decoder, service uint32, lookup ServiceKeyLookup) (PeerTicket, Key, error) {
	version := d.U8()
	globalID := d.U64()
	presented := d.U32()
	ticketVersion := d.U8()
	secretID := d.U64()
	blob := d.Bytes()
	ciphertext := d.Bytes()
	if d.Err() != nil {
		return PeerTicket{}, Key{}, refuse(RefusedMalformed)
	}
	if version != 1 || ticketVersion != 1 {
		return PeerTicket{}, Key{}, refuse(RefusedVersion)
	}
	if presented != service {
		return PeerTicket{}, Key{}, refuse(RefusedService)
	}
	if secretID == allOnesSecretID {
		return PeerTicket{}, Key{}, refuse(RefusedGeneralSecret)
	}
	key, ok := lookup(secretID)
	if !ok {
		return PeerTicket{}, Key{}, refuse(RefusedUnknownSecret)
	}
	ticket, sessionKey, err := decodeTicketInfo(key, blob)
	if err != nil {
		return PeerTicket{}, Key{}, err
	}
	ticket.SecretID = secretID
	if ticket.GlobalID != globalID {
		return PeerTicket{}, Key{}, refuse(RefusedGlobalID)
	}
	plain, err := sessionKey.Open(usageAuthorize, ciphertext)
	if err != nil {
		return PeerTicket{}, Key{}, refuse(RefusedAuthorize)
	}
	a := wire.NewDecoder(plain)
	authorizeVersion := a.U8()
	a.U64()
	a.Bool()
	a.U64()
	if a.Done() != nil || authorizeVersion != 2 {
		return PeerTicket{}, Key{}, refuse(RefusedAuthorize)
	}
	return ticket, sessionKey, nil
}

// Ticket returns the authenticated identity after the handshake: the
// entity, its global ID, the AUTH secret ID and ticket times, and its MON
// caps.
func (s *MonAuthServer) Ticket() (PeerTicket, bool) { return s.ticket, s.done }

// GlobalIDStatus is the session's global-ID status.
func (s *MonAuthServer) GlobalIDStatus() GlobalIDStatus { return s.status }

// SessionKey is the AUTH session key, which signs the transcripts.
func (s *MonAuthServer) SessionKey() Key { return s.sessionKey }

// ConnectionSecret is the handshake's connection secret.
func (s *MonAuthServer) ConnectionSecret() []byte { return bytes.Clone(s.secret) }
