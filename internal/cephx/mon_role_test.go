package cephx

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the MON-role CephX pieces (the MON peer helpers,
// the MON server helpers) against this package's own client and verifier. They show
// the halves agree with each other and refuse altered input; agreement with
// native code is the MON role native tests.

func testKey(t *testing.T, kind uint16, fill byte) Key {
	t.Helper()
	n := 16
	if kind == AES256K {
		n = 32
	}
	return Key{kind: kind, secret: bytes.Repeat([]byte{fill}, n)}
}

func runVerifier(t *testing.T, a *Authorizer, v *ServiceVerifier) (PeerTicket, error) {
	t.Helper()
	first, err := a.Payload(nil)
	if err != nil {
		t.Fatal(err)
	}
	challenge, done, err := v.Verify(first)
	if err != nil {
		return PeerTicket{}, err
	}
	if done {
		t.Fatal("first round completed without a challenge")
	}
	second, err := a.Payload(challenge)
	if err != nil {
		t.Fatal(err)
	}
	reply, done, err := v.Verify(second)
	if err != nil {
		return PeerTicket{}, err
	}
	if !done {
		t.Fatal("second round did not complete")
	}
	if _, err := a.Finish(reply, len(v.ConnectionSecret()) > 0); err != nil {
		t.Fatalf("authorizer reply: %v", err)
	}
	ticket, _ := v.Ticket()
	return ticket, nil
}

func TestMonPeerAuthorizerVerifiesOnlyAgainstMonSecret(t *testing.T) {
	for _, kind := range []uint16{AES, AES256K} {
		mon := testKey(t, kind, 7)
		a, err := NewMonPeerAuthorizer(mon, AuthorizerTicket{Caps: "allow *", TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		if a.Key().Type() != kind {
			t.Fatalf("session key type %d, want %d", a.Key().Type(), kind)
		}
		ticket, err := runVerifier(t, a, NewMonPeerVerifier(func() (Key, bool) { return mon, true }, true))
		if err != nil {
			t.Fatal(err)
		}
		if ticket.EntityType != ceph.EntityTypeMon || ticket.EntityID != "" || ticket.GlobalID != 0 || ticket.SecretID != ^uint64(0) || ticket.Caps != "allow *" || ticket.AllowAll {
			t.Fatalf("ticket %+v", ticket)
		}
		if !ticket.Expires.After(ticket.Created) {
			t.Fatalf("ticket lifetime %v .. %v", ticket.Created, ticket.Expires)
		}
		wrong := testKey(t, kind, 8)
		_, err = runVerifier(t, a, NewMonPeerVerifier(func() (Key, bool) { return wrong, true }, true))
		var refusal *AuthorizerError
		if !errors.As(err, &refusal) || refusal.Reason != RefusedTicket {
			t.Fatalf("wrong mon. secret: %v", err)
		}
		_, err = runVerifier(t, a, NewMonPeerVerifier(func() (Key, bool) { return Key{}, false }, true))
		if !errors.As(err, &refusal) || refusal.Reason != RefusedUnknownSecret {
			t.Fatalf("no mon. secret: %v", err)
		}
		// Every other service keeps refusing the all-ones ID, also with a
		// lookup that would answer any ID.
		any := func(uint64) (Key, bool) { return mon, true }
		for _, service := range []uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMDS} {
			v := NewServiceVerifier(service, any, ServiceOptions{Secure: true})
			first, _ := a.Payload(nil)
			if _, _, err := v.Verify(first); !errors.As(err, &refusal) || (refusal.Reason != RefusedService && refusal.Reason != RefusedGeneralSecret) {
				t.Fatalf("service %d: %v", service, err)
			}
		}
		// A MON verifier refuses a ticket sealed under a rotating secret ID.
		rotating, err := NewMonMgrAuthorizer(3, mon, AuthorizerTicket{TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		first, _ := rotating.Payload(nil)
		if _, _, err := NewMonPeerVerifier(func() (Key, bool) { return mon, true }, true).Verify(first); !errors.As(err, &refusal) || refusal.Reason != RefusedService {
			t.Fatalf("MGR authorizer at a MON verifier: %v", err)
		}
	}
}

func TestMonMgrAuthorizerVerifiesAgainstRotatingSecret(t *testing.T) {
	secret := testKey(t, AES256K, 3)
	a, err := NewMonMgrAuthorizer(41, secret, AuthorizerTicket{Caps: "allow profile mon", TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(id uint64) (Key, bool) { return secret, id == 41 }
	for _, secure := range []bool{true, false} {
		ticket, err := runVerifier(t, a, NewServiceVerifier(ceph.EntityTypeMgr, lookup, ServiceOptions{Secure: secure}))
		if err != nil {
			t.Fatal(err)
		}
		if ticket.EntityType != ceph.EntityTypeMon || ticket.EntityID != "" || ticket.GlobalID != 0 || ticket.SecretID != 41 || ticket.Caps != "allow profile mon" {
			t.Fatalf("ticket %+v", ticket)
		}
	}
	if _, err := NewMonMgrAuthorizer(^uint64(0), secret, AuthorizerTicket{TTL: time.Hour}); err == nil {
		t.Fatal("all-ones MGR secret ID accepted")
	}
	if _, err := NewMonPeerAuthorizer(secret, AuthorizerTicket{}); err == nil {
		t.Fatal("zero ticket lifetime accepted")
	}
}

// testKeyServer is a consumer KeyServer with fixed state.
type testKeyServer struct {
	entities  map[ceph.EntityName]MonEntitySecrets
	caps      map[ceph.EntityName]map[uint32]string
	services  map[uint32]MonServiceSecret
	old       map[uint32]map[uint64]Key
	rotating  map[uint32]RotatingSecrets
	nextID    uint64
	busy      bool
	pending   []ceph.EntityName
	sessionID []uint64
}

func (k *testKeyServer) StartSession(entity ceph.EntityName, id uint64) (uint64, error) {
	if k.busy {
		return 0, ceph.ErrMonAuthBusy
	}
	if id == 0 {
		k.nextID++
		id = k.nextID
	}
	k.sessionID = append(k.sessionID, id)
	return id, nil
}
func (k *testKeyServer) Entity(e ceph.EntityName) (MonEntitySecrets, bool) {
	s, ok := k.entities[e]
	return s, ok
}
func (k *testKeyServer) UsedPendingKey(e ceph.EntityName) { k.pending = append(k.pending, e) }
func (k *testKeyServer) ServiceSecret(service uint32) (MonServiceSecret, bool) {
	s, ok := k.services[service]
	return s, ok
}
func (k *testKeyServer) ServiceSecretByID(service uint32, id uint64) (Key, bool) {
	if s, ok := k.services[service]; ok && s.ID == id {
		return s.Secret, true
	}
	key, ok := k.old[service][id]
	return key, ok
}
func (k *testKeyServer) Caps(e ceph.EntityName, service uint32) (bool, string, bool) {
	c, ok := k.caps[e]
	if !ok {
		return false, "", false
	}
	return false, c[service], true
}
func (k *testKeyServer) Rotating(e ceph.EntityName) (RotatingSecrets, bool) {
	s, ok := k.rotating[e.Type]
	return s, ok
}

func newTestKeyServer(t *testing.T, kind uint16) (*testKeyServer, Key) {
	entity := testKey(t, kind, 0x11)
	name := ceph.EntityName{Type: ceph.EntityTypeClient, ID: "admin"}
	return &testKeyServer{
		entities: map[ceph.EntityName]MonEntitySecrets{name: {Secret: entity}},
		caps:     map[ceph.EntityName]map[uint32]string{name: {ceph.EntityTypeMon: "allow *", ceph.EntityTypeMgr: "allow *", ceph.EntityTypeOSD: "allow rw"}},
		services: map[uint32]MonServiceSecret{
			ceph.EntityTypeAuth: {ID: 5, Secret: testKey(t, kind, 0x21), TTL: time.Hour},
			ceph.EntityTypeMgr:  {ID: 9, Secret: testKey(t, AES, 0x22), TTL: time.Hour},
			ceph.EntityTypeOSD:  {ID: 2, Secret: testKey(t, kind, 0x23), TTL: time.Hour},
		},
		rotating: map[uint32]RotatingSecrets{ceph.EntityTypeClient: {Keys: []RotatingKey{{ID: 1, Key: testKey(t, kind, 0x31), Expires: time.Unix(1800000000, 0)}}, MaxVersion: 1}},
	}, entity
}

// handshake runs the AUTH_MODE_MON exchange of c against s.
func monHandshake(t *testing.T, c *Client, s *MonAuthServer, secure bool) (Key, []byte, error) {
	t.Helper()
	challenge, done, err := s.Verify(c.Initial())
	if err != nil {
		return Key{}, nil, err
	}
	if done {
		t.Fatal("first round completed")
	}
	request, err := c.Challenge(challenge)
	if err != nil {
		t.Fatal(err)
	}
	reply, done, err := s.Verify(request)
	if err != nil {
		return Key{}, nil, err
	}
	if !done {
		t.Fatal("second round did not complete")
	}
	ticket, _ := s.Ticket()
	return c.Finish(ticket.GlobalID, reply, secure)
}

func TestMonAuthServerAnswersNativeShapedClient(t *testing.T) {
	for _, kind := range []uint16{AES, AES256K} {
		for _, secure := range []bool{true, false} {
			keys, entity := newTestKeyServer(t, kind)
			c, err := NewClient("client.admin", entity, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeOSD)
			if err != nil {
				t.Fatal(err)
			}
			s := NewMonAuthServer(keys, MonAuthOptions{Secure: secure, InsecureReclaim: false})
			sessionKey, secret, err := monHandshake(t, c, s, secure)
			if err != nil {
				t.Fatalf("kind %d secure %v: %v", kind, secure, err)
			}
			ticket, _ := s.Ticket()
			if ticket.EntityType != ceph.EntityTypeClient || ticket.EntityID != "admin" || ticket.GlobalID != 1 || ticket.Caps != "allow *" || ticket.SecretID != 5 {
				t.Fatalf("ticket %+v", ticket)
			}
			if s.GlobalIDStatus() != GlobalIDNewOK {
				t.Fatalf("status %v", s.GlobalIDStatus())
			}
			if !bytes.Equal(secret, s.ConnectionSecret()) || (secure && len(secret) != 64) || (!secure && len(secret) != 0) {
				t.Fatalf("connection secret %d bytes", len(secret))
			}
			if !bytes.Equal(sessionKey.secret, s.SessionKey().secret) {
				t.Fatal("session keys differ")
			}
			for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMgr, ceph.EntityTypeOSD} {
				if _, ok := c.Tickets[service]; !ok {
					t.Fatalf("no ticket for service %d", service)
				}
			}
			// The issued MGR ticket opens at a MGR verifier with the
			// entity's MGR caps and the issued global ID.
			mgr := keys.services[ceph.EntityTypeMgr]
			a, err := c.Authorizer(ceph.EntityTypeMgr)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := runVerifier(t, a, NewServiceVerifier(ceph.EntityTypeMgr, func(id uint64) (Key, bool) { return mgr.Secret, id == mgr.ID }, ServiceOptions{Secure: true}))
			if err != nil {
				t.Fatal(err)
			}
			if peer.GlobalID != 1 || peer.EntityID != "admin" || peer.Caps != "allow *" {
				t.Fatalf("MGR ticket %+v", peer)
			}
			// In-session renewal presents the AUTH ticket: a reclaim.
			renewal, err := c.RenewalRequest()
			if err != nil {
				t.Fatal(err)
			}
			result, status := s.Handle(renewal)
			if status != 0 {
				t.Fatalf("renewal status %d: %s", status, s.LastRefusal())
			}
			if err := c.FinishRenewal(result); err != nil {
				t.Fatal(err)
			}
			if s.GlobalIDStatus() != GlobalIDReclaimOK {
				t.Fatalf("status after renewal %v", s.GlobalIDStatus())
			}
			// Rotating secrets of the entity's own service type.
			result, status = s.Handle(RotatingRequest())
			if status != 0 {
				t.Fatalf("rotating status %d", status)
			}
			set, err := DecodeRotatingReply(result, entity)
			if err != nil || len(set.Keys) != 1 || set.Keys[0].ID != 1 || set.MaxVersion != 1 {
				t.Fatalf("rotating %+v %v", set, err)
			}
			// A principal session key request with the AUTH ticket.
			result, status = s.Handle(principalRequest(t, c, ceph.EntityTypeOSD))
			if status != 0 {
				t.Fatalf("principal status %d: %s", status, s.LastRefusal())
			}
			d := wire.NewDecoder(result)
			if d.U16() != requestPrincipalKey || d.U32() != 0 {
				t.Fatal("principal header")
			}
			tickets, err := parseReplies(d, c.Tickets[ceph.EntityTypeAuth].Key, nil, time.Now())
			if err != nil || d.Done() != nil || len(tickets) != 1 || tickets[ceph.EntityTypeOSD].SecretID != 2 {
				t.Fatalf("principal reply %v %v", tickets, err)
			}
		}
	}
}

// principalRequest is a CEPHX_GET_PRINCIPAL_SESSION_KEY request as
// CephxClientHandler::build_request writes it: the AUTH authorizer without
// a challenge, then CephXServiceTicketRequest.
func principalRequest(t *testing.T, c *Client, keys uint32) []byte {
	t.Helper()
	auth := c.Tickets[ceph.EntityTypeAuth]
	a := &Authorizer{ticket: auth, nonce: 77}
	base := wire.Encoder{}
	base.U8(1)
	base.U64(c.GlobalID)
	base.U32(ceph.EntityTypeAuth)
	auth.encode(&base)
	a.base = base.Data
	payload, err := a.Payload(nil)
	if err != nil {
		t.Fatal(err)
	}
	e := wire.Encoder{}
	e.U16(requestPrincipalKey)
	e.Raw(payload)
	e.U8(1)
	e.U32(keys)
	return e.Data
}

func TestMonAuthServerRefusals(t *testing.T) {
	keys, entity := newTestKeyServer(t, AES256K)
	code := func(err error) int32 {
		var refusal *MonAuthError
		if !errors.As(err, &refusal) {
			t.Fatalf("not a MON auth refusal: %v", err)
		}
		return refusal.Code
	}
	// Mode, truncation and busy refusals in the first round.
	if _, _, err := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}).Verify([]byte{1, 2}); code(err) != CodeEACCES {
		t.Fatal("authorizer mode accepted")
	}
	c, _ := NewClient("client.admin", entity, 0)
	initial := c.Initial()
	if _, _, err := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}).Verify(initial[:len(initial)-1]); code(err) != CodeEACCES {
		t.Fatal("truncated request accepted")
	}
	if _, _, err := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}).Verify(nil); code(err) != CodeEACCES {
		t.Fatal("empty payload accepted")
	}
	keys.busy = true
	if _, _, err := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}).Verify(initial); code(err) != CodeEBUSY {
		t.Fatal("busy key server not reported")
	}
	keys.busy = false
	// Wrong key and unknown entity in the second round.
	wrong, _ := NewClient("client.admin", testKey(t, AES256K, 0x99), 0)
	if _, _, err := monHandshake(t, wrong, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); code(err) != CodeEACCES {
		t.Fatal("wrong key accepted")
	}
	unknown, _ := NewClient("client.nobody", entity, 0)
	if _, _, err := monHandshake(t, unknown, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); code(err) != CodeEACCES {
		t.Fatal("unknown entity accepted")
	}
	// Missing MON caps.
	saved := keys.caps
	keys.caps = map[ceph.EntityName]map[uint32]string{{Type: ceph.EntityTypeClient, ID: "admin"}: {ceph.EntityTypeMgr: "allow *"}}
	if _, _, err := monHandshake(t, c, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); code(err) != CodeEACCES {
		t.Fatal("empty MON caps accepted")
	}
	keys.caps = saved
	// The pending key is accepted and reported.
	pendingName := ceph.EntityName{Type: ceph.EntityTypeClient, ID: "admin"}
	keys.entities[pendingName] = MonEntitySecrets{Secret: testKey(t, AES256K, 0x41), Pending: entity}
	fresh, _ := NewClient("client.admin", entity, 0)
	if _, _, err := monHandshake(t, fresh, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); err != nil || len(keys.pending) != 1 {
		t.Fatalf("pending key: %v %v", err, keys.pending)
	}
	keys.entities[pendingName] = MonEntitySecrets{Secret: entity}
	// A reclaim of a presented global ID without its ticket is refused
	// unless insecure reclaim is allowed for a legacy request.
	reclaim, _ := NewClient("client.admin", entity, 0)
	reclaim.GlobalID = 7
	if _, _, err := monHandshake(t, reclaim, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); code(err) != CodeEACCES {
		t.Fatal("reclaim without a ticket accepted")
	}
	// A reclaim with the issued ticket succeeds and the new ticket blob is
	// sealed with the old session key.
	first, _ := NewClient("client.admin", entity, 0)
	if _, _, err := monHandshake(t, first, NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}), true); err != nil {
		t.Fatal(err)
	}
	again := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false})
	if _, _, err := monHandshake(t, first, again, true); err != nil {
		t.Fatal(err)
	}
	if again.GlobalIDStatus() != GlobalIDReclaimOK {
		t.Fatalf("reclaim status %v", again.GlobalIDStatus())
	}
	// Handshake requests other than the auth session key are refused.
	s := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false})
	if _, _, err := s.Verify(initial); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Verify(RotatingRequest()); code(err) != CodeEACCES {
		t.Fatal("rotating request completed a handshake")
	}
	// In-session requests need a completed session.
	if _, status := NewMonAuthServer(keys, MonAuthOptions{Secure: true, InsecureReclaim: false}).Handle(RotatingRequest()); status != CodeEACCES {
		t.Fatal("rotating request before authentication")
	}
}

func TestKeyringValueRoundTrips(t *testing.T) {
	for _, kind := range []uint16{AES, AES256K} {
		k, err := GenerateKey(kind)
		if err != nil {
			t.Fatal(err)
		}
		v, err := k.KeyringValue()
		if err != nil {
			t.Fatal(err)
		}
		back, err := ParseKey(v)
		if err != nil || back.kind != k.kind || !bytes.Equal(back.secret, k.secret) {
			t.Fatalf("type %d: %v", kind, err)
		}
	}
	if _, err := (Key{}).KeyringValue(); !errors.Is(err, ErrKey) {
		t.Fatal(err)
	}
}

type fallbackKeys struct{ *testKeyServer }

func (k fallbackKeys) Caps(_ ceph.EntityName, service uint32) (bool, string, bool) {
	return true, "allow *", service == ceph.EntityTypeMon
}
func TestServiceTicketCapsLookup(t *testing.T) {
	k, _ := newTestKeyServer(t, AES256K)
	k.services[ceph.EntityTypeMon] = k.services[ceph.EntityTypeOSD]
	s := NewMonAuthServer(fallbackKeys{k}, MonAuthOptions{Secure: true, InsecureReclaim: false})
	parent := issuedTicket{Name: ceph.EntityName{Type: ceph.EntityTypeClient, ID: "admin"}, AllowAll: true, Caps: "allow *"}
	tickets, missing, err := s.issue(ceph.EntityTypeMon|ceph.EntityTypeOSD, parent, AES256K, time.Now())
	if err != nil || missing != 0 || len(tickets) != 2 {
		t.Fatalf("issued %d, missing %d, err %v", len(tickets), missing, err)
	}
	for _, v := range tickets {
		d := wire.NewDecoder(v.Blob)
		d.U8()
		d.U64()
		ticket, _, err := decodeTicketInfo(k.services[v.Service].Secret, d.Bytes())
		if d.Done() != nil || err != nil || ticket.AllowAll != (v.Service == ceph.EntityTypeMon) || (ticket.Caps == "") != (v.Service != ceph.EntityTypeMon) {
			t.Fatalf("service %d ticket %+v, err %v", v.Service, ticket, err)
		}
	}
}
