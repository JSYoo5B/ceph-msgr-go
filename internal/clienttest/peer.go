package clienttest

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Credential returns the encoded aes256k secret every synthetic peer accepts.
func Credential() []byte {
	return peertest.EncodedKey(cephx.AES256K, 0x27)
}

func Ticket(key cephx.Key, encoded []byte, service uint32, validity time.Duration) ([]byte, error) {
	return TicketWithBlob(key, encoded, service, validity, 7, []byte("opaque"))
}

// TicketWithBlob wraps a service ticket sealed by the specified rotating secret.
func TicketWithBlob(key cephx.Key, encoded []byte, service uint32, validity time.Duration, secret uint64, ticket []byte) ([]byte, error) {
	if validity == 0 {
		validity = time.Hour
	}
	e := wire.Encoder{}
	e.U8(1)
	e.Raw(encoded)
	e.U32(uint32(validity / time.Second))
	e.U32(uint32(validity % time.Second))
	encrypted, err := key.Seal(4, e.Data)
	if err != nil {
		return nil, err
	}
	blob := wire.Encoder{}
	blob.U8(1)
	blob.U64(secret)
	blob.Bytes(ticket)
	out := wire.Encoder{}
	out.U8(1)
	out.U32(1)
	out.U32(service)
	out.U8(1)
	out.Bytes(encrypted)
	out.U8(0)
	out.Bytes(blob.Data)
	return out.Data, nil
}

// ServiceTickets encodes the extra tickets of every requested non-AUTH
// service: MGR first, then OSD, MON and MDS.
func ServiceTickets(key cephx.Key, encoded []byte, services uint32, validity time.Duration) ([]byte, error) {
	extra := []byte{1, 0, 0, 0, 0}
	var count uint32
	for _, service := range []uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMon, ceph.EntityTypeMDS} {
		if services&service == 0 {
			continue
		}
		ticket, err := Ticket(key, encoded, service, validity)
		if err != nil {
			return nil, err
		}
		count++
		binary.LittleEndian.PutUint32(extra[1:5], count)
		extra = append(extra, ticket[5:]...)
	}
	return extra, nil
}

type Peer struct {
	// Action selects a response for a decoded application message.
	Action func(message.Message) Action
	// Credential overrides the default encoded test key.
	Credential []byte
	// FSID supplies the MON identity for map and command replies.
	FSID ceph.FSID
	// Release selects the generated MonMap. Set at most one of Release,
	// MonMap and InitialMaps.
	Release byte
	Role    uint8
	ID      uint64
	// AuthDoneID overrides the assigned identity for refusal tests. ClientID
	// remains the identity used in the service authorizer.
	AuthDoneID  uint64
	ClientID    uint64
	AuthTTL     time.Duration
	MgrTTL      time.Duration
	Services    uint32
	Command     func(message.Message)
	Reply       func(*message.Message)
	MonMap      []byte
	Addresses   []ceph.Address
	Ident       func(ceph.Address)
	Payload     func(transport.Tag, []byte) []byte
	InitialMaps func(func(message.Message) error) error
	// CephFS expects and advertises the CephFS MDS Messenger profile.
	CephFS bool
	// ServerFeatures, when nonzero, replaces the advertised feature set.
	ServerFeatures uint64
	// Reconnect answers a SESSION_RECONNECT instead of ClientIdent; only a
	// SESSION_RECONNECT_OK answer admits the resumed connection.
	Reconnect func(transport.Frame) (transport.Tag, []byte)
	// ClientAddresses observes the ClientIdent address vector.
	ClientAddresses func([]ceph.Address)
	// ClientIdent observes the complete decoded connection identity.
	ClientIdent func(peertest.Identity)
	// ClientGlobalSeq observes the ClientIdent global sequence.
	ClientGlobalSeq func(uint64)
	// ClientName observes the ClientIdent numeric name and feature masks.
	ClientName func(name, supported, required uint64)
	// Service, when set, sees every message first; handled messages are not
	// treated as commands. It is how a synthetic MGR answers Service
	// registration.
	Service func(m message.Message, send func(message.Message) error) (handled bool, err error)
	// AuthProof observes a MON request's previous GlobalID and the AUTH
	// ticket (secret ID and blob) it presents as the reclaim proof.
	AuthProof func(previousGlobalID, oldSecretID uint64, oldTicket []byte)
	// Entity and Name specify the expected initial identity (default CLIENT,
	// "test"). HelloEntity observes the HELLO entity type.
	Entity      uint32
	Name        string
	HelloEntity func(uint8)
	// ExtraTickets replaces ServiceTickets for the initial reply.
	ExtraTickets func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error)
	// Mode is the only connection Mode the peer accepts and selects: 2
	// (secure, the default when zero) or 1 (CRC, keeping CRC framing).
	Mode uint32
}

// HelloReporting is a Payload hook that makes the peer's HELLO report address
// as the client's, as a daemon reports the source address of the connection.
func HelloReporting(address ceph.Address) func(transport.Tag, []byte) []byte {
	return func(tag transport.Tag, p []byte) []byte {
		if tag != transport.Hello {
			return p
		}
		e := wire.Encoder{}
		e.U8(p[0])
		codec.EncodeAddress(&e, address)
		return e.Data
	}
}

// Authenticate runs only the synthetic CephX handshake. It rejects map
// and message options, which require Daemon. It shares the Go frame codec
// and is not a real-Ceph wire oracle.
func Authenticate(conn net.Conn, cfg Peer) (*transport.Reader, *transport.Writer, error) {
	if cfg.MonMap != nil || cfg.InitialMaps != nil || cfg.Action != nil || cfg.Command != nil || cfg.Reply != nil || cfg.Service != nil || cfg.Release != 0 || cfg.FSID != (ceph.FSID{}) {
		return nil, nil, errors.New("daemon options on a handshake-only peer")
	}
	return authenticate(conn, cfg)
}

func authenticate(conn net.Conn, cfg Peer) (*transport.Reader, *transport.Writer, error) {
	if cfg.Mode > 2 || cfg.Role != 1 && cfg.Role != 2 && cfg.Role != 4 && cfg.Role != 16 {
		return nil, nil, errors.New("unsupported peer role or mode")
	}
	if cfg.Role != 1 && (cfg.Name != "" || cfg.Entity != 0 || cfg.AuthProof != nil || cfg.ExtraTickets != nil || cfg.AuthTTL != 0 || cfg.MgrTTL != 0 || cfg.Services != 0) {
		return nil, nil, errors.New("MON authentication options on a service peer")
	}
	if cfg.Role != 2 && (cfg.Reconnect != nil || cfg.CephFS) {
		return nil, nil, errors.New("MDS options on another peer")
	}
	if cfg.ClientID == 0 {
		cfg.ClientID = 42
	}
	if cfg.AuthDoneID == 0 {
		cfg.AuthDoneID = cfg.ClientID
	}
	if cfg.Mode == 0 {
		cfg.Mode = 2
	}
	script, err := peertest.Begin(conn, transport.Banner{Supported: 3, Required: 1}, 0, false)
	if err != nil {
		return nil, nil, err
	}
	script.Payload = cfg.Payload
	steps := peertest.Steps{Role: cfg.Role, Compression: true, Hello: func(p []byte) error {
		if cfg.HelloEntity != nil {
			cfg.HelloEntity(p[0])
		}
		return nil
	}, Auth: func() (bool, error) {
		return true, script.Authenticate(func() (cephx.Key, []byte, error) { return cfg.exchange(script.Read, script.Write) }, nil)
	}, Identify: func(i peertest.Identity) error { return cfg.identify(script, i) }}
	if cfg.Reconnect != nil {
		steps.Reconnect = func(f transport.Frame) (bool, error) {
			tag, p := cfg.Reconnect(f)
			if err := script.Write(tag, p); err != nil {
				return false, err
			}
			switch tag {
			case transport.SessionReconnectOK:
				return false, nil
			case transport.SessionRetry, transport.SessionRetryGlobal:
				return true, nil
			default:
				return false, ErrSessionNotResumed
			}
		}
	}
	if err := script.Accept(steps); err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return script.R, script.W, nil
}

func (cfg Peer) identify(script *peertest.Script, i peertest.Identity) error {
	if cfg.ClientIdent != nil {
		cfg.ClientIdent(i)
	}
	clientAddresses, target := i.Addresses, i.Target
	clientID, supported, required, flags, cookie := i.Name, i.Supported, i.Required, i.Flags, i.Cookie
	if cfg.ClientAddresses != nil {
		cfg.ClientAddresses(clientAddresses)
	}
	if cfg.ClientGlobalSeq != nil {
		cfg.ClientGlobalSeq(i.GlobalSeq)
	}
	if cfg.ClientName != nil {
		cfg.ClientName(clientID, supported, required)
	}
	wantSupported, wantRequired := policy.Features, messenger.RequiredFeatures
	if cfg.CephFS {
		wantSupported, wantRequired = policy.CephFSFeatures, policy.CephFSFeatures&^policy.Features|messenger.RequiredFeatures
	}
	if cfg.Role == 2 && (clientID != cfg.AuthDoneID || supported != wantSupported || required != wantRequired || flags != 0 || cookie == 0 || len(clientAddresses) != 1 || target.Type != ceph.AddressMsgr2 || target.Nonce != 0 && target.Nonce != 17 || target.Endpoint != netip.MustParseAddrPort("192.0.2.1:6805")) {
		return errors.New("MDS fresh stateful client ident changed identity, address, flags, cookie or fixed features")
	}
	if cfg.Ident != nil {
		cfg.Ident(target)
	}
	addresses := cfg.Addresses
	if addresses == nil {
		addresses = []ceph.Address{target}
	}
	features := policy.Features
	if cfg.CephFS {
		features = policy.CephFSFeatures
	}

	if cfg.Role == 4 {
		features |= 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64
	}
	if cfg.ServerFeatures != 0 {
		features = cfg.ServerFeatures
	}

	reply := peertest.Identity{Addresses: addresses, Name: cfg.ID, GlobalSeq: 1, Supported: features, Required: messenger.RequiredFeatures, Flags: 1}
	if cfg.Role == 2 {
		reply.Flags, reply.Cookie = 0, 0x1020304050607080
	}
	return script.WriteIdent(reply, nil)
}

func Daemon(conn net.Conn, cfg Peer) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if cfg.Role != 1 && (cfg.MonMap != nil || cfg.InitialMaps != nil || cfg.FSID != (ceph.FSID{}) || cfg.Release != 0) {
		return errors.New("MON maps on a service peer")
	}
	if cfg.InitialMaps != nil && cfg.MonMap != nil || cfg.Release != 0 && (cfg.InitialMaps != nil || cfg.MonMap != nil) {
		return errors.New("conflicting MON map sources")
	}
	r, w, err := authenticate(conn, cfg)
	if err != nil {
		return err
	}
	type incoming struct {
		frame transport.Frame
		err   error
	}
	frames := make(chan incoming)
	closed := make(chan struct{})
	defer close(closed)
	go func() {
		for {
			f, err := r.Read()
			select {
			case frames <- incoming{f, err}:
			case <-closed:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	var sequence uint64
	send := func(m message.Message) error {
		sequence++
		m.Sequence = sequence
		m.Priority = 127
		if m.Version == 0 {
			m.Version = 1
		}
		return w.Write(transport.MessageFrame(m))
	}
	if cfg.Role == 1 {
		if cfg.InitialMaps != nil {
			if err := cfg.InitialMaps(send); err != nil {
				return err
			}
		} else {
			monMap := cfg.MonMap
			if monMap == nil {
				monMap = MonMap(cfg.Release, cfg.FSID)
			}
			if err := send(message.Message{Type: ceph.MonMapMessage, Front: monMap}); err != nil {
				return err
			}
			if err := send(message.Message{Type: ceph.MgrMapMessage, Front: mapProfile(cfg.Release).Manager(1, 99, 6800)}); err != nil {
				return err
			}
		}
	}
	for {
		got := <-frames
		if got.err != nil {
			return got.err
		}
		f := got.frame
		if f.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(f)
		if err != nil {
			return err
		}
		if m.Type == ceph.SubscribeMessage {
			continue
		}
		if cfg.Service != nil {
			handled, err := cfg.Service(m, send)
			if err != nil {
				return err
			}
			if handled {
				continue
			}
		}
		if m.Type == ceph.MonGetVersionMessage && cfg.Role == 1 {
			d := wire.NewDecoder(m.Front)
			handle, what := d.U64(), d.String()
			if what == "fsmap" {
				continue // stands for a MON that never answers
			}
			e := wire.Encoder{}
			if what == "mdsmap" {
				e.U64(handle + 1000) // a wrong handle is a protocol error
			} else {
				e.U64(handle)
			}
			e.U64(42)
			e.U64(3)
			if err := send(message.Message{Type: ceph.MonGetVersionReplyMessage, Version: 2, CompatVersion: 2, Transaction: m.Transaction, Front: e.Data}); err != nil {
				return err
			}
			continue
		}
		var action Action
		if cfg.Action != nil {
			action = cfg.Action(m)
		}
		if m.Type == ceph.GetPoolStatsMessage && cfg.Role == 1 {
			if action == Ignore {
				continue
			}
			var e wire.Encoder
			codec.PaxosPrefix(&e, 41)
			e.Raw(cfg.FSID[:])
			e.U32(0)
			e.U8(1)
			reply := message.Message{Type: ceph.GetPoolStatsReplyMessage, Version: 2, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data}
			if cfg.Reply != nil {
				cfg.Reply(&reply)
			}
			if err := send(reply); err != nil {
				return err
			}
			continue
		}
		if m.Type == ceph.StatfsMessage && cfg.Role == 1 {
			if action == Ignore {
				continue
			}
			e := wire.Encoder{}
			e.Raw(cfg.FSID[:])
			e.U64(41)
			e.U64(1000)
			e.U64(300)
			e.U64(700)
			e.U64(12)
			response := message.Message{Type: ceph.StatfsReplyMessage, Version: 1, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data}
			if cfg.Reply != nil {
				cfg.Reply(&response)
			}
			if err := send(response); err != nil {
				return err
			}
			continue
		}
		if m.Type == ceph.PoolOpMessage && cfg.Role == 1 {
			if cfg.Command != nil {
				cfg.Command(m)
			}
			if action == Ignore {
				continue
			}
			response := PoolOpReply(cfg.FSID, m)
			if cfg.Reply != nil {
				cfg.Reply(&response)
			}
			if err := send(response); err != nil {
				return err
			}
			continue
		}
		tell := m.Type == ceph.TellCommandMessage
		if !tell && (cfg.Role == 1 && m.Type != ceph.MonCommandMessage || cfg.Role == 16 && m.Type != ceph.MgrCommandMessage) {
			return errors.New("wrong command daemon")
		}
		if cfg.Command != nil {
			cfg.Command(m)
		}
		if action == Drop {
			return nil
		}
		if action == Switch {
			if err := send(message.Message{Type: ceph.MgrMapMessage, Front: mapProfile(cfg.Release).Manager(2, 100, 6801)}); err != nil {
				return err
			}
		}
		if action == Ignore {
			continue
		}
		code := int32(0)
		if action == Deny {
			code = -13
		}
		e := wire.Encoder{}
		typ := ceph.MgrCommandReplyMessage
		if tell {
			typ = ceph.TellCommandReplyMessage
		} else if cfg.Role == 1 {
			codec.PaxosPrefix(&e, 0)
			typ = ceph.MonCommandReplyMessage
		}
		e.U32(uint32(code))
		e.String("status text")
		if cfg.Role == 1 && !tell {
			e.U32(0)
		}
		data := m.Data
		if len(data) == 0 {
			data = []byte(`{"ok":true}`)
		}
		response := message.Message{Type: typ, Version: 1, CompatVersion: 1, Transaction: m.Transaction, Front: e.Data, Data: data}
		if cfg.Reply != nil {
			cfg.Reply(&response)
		}
		if err := send(response); err != nil {
			return err
		}
	}
}

// Dialer connects the MON seed to a synthetic MON and the MGR endpoints of
// MgrMap (ports 6800 and 6801) to synthetic MGRs 99 and 100.
func Dialer(t testing.TB, release byte, fsid [16]byte) func(context.Context, string, string) (net.Conn, error) {
	return DialerWithCredential(t, release, fsid, nil)
}

// DialerWithCredential binds the same credential to MON and MGR.
func DialerWithCredential(t testing.TB, release byte, fsid [16]byte, credential []byte) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, peer := net.Pipe()
		role, id := uint8(1), uint64(0)
		if strings.HasSuffix(endpoint, ":6800") {
			role, id = 16, 99
		}
		if strings.HasSuffix(endpoint, ":6801") {
			role, id = 16, 100
		}
		cfg := Peer{Role: role, ID: id, Action: ControlScript, Credential: credential, ServerFeatures: mapProfile(release).Supported}
		if role == 1 {
			cfg.FSID, cfg.Release = fsid, release
		}
		DaemonUntilDisconnect(t, peer, cfg)
		return client, nil
	}
}

// WaitFor polls ok until it holds or ctx ends.
func WaitFor(t *testing.T, ctx context.Context, what string, ok func() bool) {
	t.Helper()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for", what)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// PoolOpReply answers an MPoolOp like the MON would for a pool that
// accepts it: unmanaged-snapshot creation returns snapshot id 7, the name
// "deny" is refused with EPERM and every other operation succeeds without data.
func PoolOpReply(fsid [16]byte, request message.Message) message.Message {
	d := wire.NewDecoder(request.Front)
	d.U64()
	d.U16()
	d.U64()
	d.Raw(16)
	d.U32()
	op := d.U32()
	d.U64()
	d.U64()
	name := d.String()
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, 0)
	e.Raw(fsid[:])
	code := int32(0)
	if name == "deny" {
		code = -1
	}
	e.U32(uint32(code))
	e.U32(5) // epoch
	if op == mon.PoolOpCreateUnmanagedSnap && code == 0 {
		e.U8(1)
		e.U32(8)
		e.U64(7)
	} else {
		e.U8(0)
	}
	return message.Message{Type: ceph.PoolOpReplyMessage, Version: 1, CompatVersion: 1, Transaction: request.Transaction, Front: e.Data}
}

// DaemonUntilDisconnect serves a test that observes the client side only.
// The client may deliberately terminate the connection at any protocol step.
func DaemonUntilDisconnect(t testing.TB, conn net.Conn, cfg Peer) {
	peertest.Run(t, conn, func() error { return Daemon(conn, cfg) })
}

func (cfg Peer) exchange(read func(transport.Tag) ([]byte, error), write func(transport.Tag, []byte) error) (cephx.Key, []byte, error) {
	p, err := read(transport.AuthRequest)
	if err != nil {
		return cephx.Key{}, nil, err
	}
	d := wire.NewDecoder(p)
	if d.U32() != 2 || d.U32() != 1 || d.U32() != cfg.Mode {
		return cephx.Key{}, nil, errors.New("bad method/mode")
	}
	authPayload := d.Bytes()
	if err := d.Done(); err != nil {
		return cephx.Key{}, nil, err
	}
	encoded := cfg.Credential
	if encoded == nil {
		encoded = Credential()
	}
	key, err := cephx.ParseKey(base64.StdEncoding.EncodeToString(encoded))
	if err != nil {
		return cephx.Key{}, nil, err
	}
	secret := make([]byte, 40)
	for i := range secret {
		secret[i] = byte(i)
	}
	var final []byte
	if cfg.Role == 1 {
		entity, name := cfg.Entity, cfg.Name
		if entity == 0 {
			entity = 8
		}
		if name == "" {
			name = "test"
		}
		initial := wire.NewDecoder(authPayload)
		if initial.U8() != 10 || initial.U32() != entity || initial.String() != name {
			return cephx.Key{}, nil, errors.New("identity")
		}
		previousGlobalID := initial.U64()
		if err := initial.Done(); err != nil {
			return cephx.Key{}, nil, err
		}
		challenge := wire.Encoder{}
		challenge.U8(1)
		challenge.U64(0x1234)
		more := wire.Encoder{}
		more.Bytes(challenge.Data)
		if err := write(transport.AuthReplyMore, more.Data); err != nil {
			return cephx.Key{}, nil, err
		}
		p, err := read(transport.AuthRequestMore)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		container := wire.NewDecoder(p)
		proof := wire.NewDecoder(container.Bytes())
		if proof.U16() != 0x100 || proof.U8() != 3 {
			return cephx.Key{}, nil, errors.New("auth request version")
		}
		nonce, got := proof.U64(), proof.U64()
		proof.U8()
		oldSecretID, oldTicket := proof.U64(), proof.Bytes()
		services := cfg.Services
		if services == 0 {
			services = ceph.EntityTypeAuth | ceph.EntityTypeMgr
		}
		if proof.U32() != services || proof.Done() != nil {
			return cephx.Key{}, nil, errors.New("ticket request")
		}
		if cfg.AuthProof != nil {
			cfg.AuthProof(previousGlobalID, oldSecretID, oldTicket)
		}
		challengeBlob := wire.Encoder{}
		challengeBlob.U64(0x1234)
		challengeBlob.U64(nonce)
		hash := key.Signature(challengeBlob.Data)
		if key.Type() == cephx.AES {
			sealed, err := key.Seal(0, challengeBlob.Data)
			if err != nil {
				return cephx.Key{}, nil, err
			}
			wrapped := wire.Encoder{}
			wrapped.Bytes(sealed)
			hash = wrapped.Data
		}
		var want uint64
		for i := 0; i+8 <= len(hash); i += 8 {
			want ^= binary.LittleEndian.Uint64(hash[i:])
		}
		if got != want {
			return cephx.Key{}, nil, errors.New("bad challenge proof")
		}
		tickets, err := Ticket(key, encoded, ceph.EntityTypeAuth, cfg.AuthTTL)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		connSecret := wire.Encoder{}
		connSecret.Bytes(secret)
		encrypted, err := key.Seal(3, connSecret.Data)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		wrapped := wire.Encoder{}
		wrapped.Bytes(encrypted)
		issue := cfg.ExtraTickets
		if issue == nil {
			issue = func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
				return ServiceTickets(key, encoded, services, ttl)
			}
		}
		extra, err := issue(key, encoded, cfg.MgrTTL)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		response := wire.Encoder{}
		response.U16(0x100)
		response.U32(0)
		response.Raw(tickets)
		response.Bytes(wrapped.Data)
		response.Bytes(extra)
		final = response.Data
	} else {
		service := ceph.EntityTypeMgr
		switch cfg.Role {
		case 4:
			service = ceph.EntityTypeOSD
		case 2:
			service = ceph.EntityTypeMDS
		}
		parse := peertest.Proof{Key: key, GlobalID: cfg.ClientID, Service: service}.ReadProof
		nonce, challenged, _, err := parse(authPayload)
		if err != nil || challenged {
			return cephx.Key{}, nil, errors.New("service initial proof")
		}
		challenge := wire.Encoder{}
		challenge.U8(1)
		challenge.U64(57)
		encrypted, err := key.Seal(cephx.UsageAuthorizeChallenge, challenge.Data)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		more := wire.Encoder{}
		more.Bytes(encrypted)
		if err := write(transport.AuthReplyMore, more.Data); err != nil {
			return cephx.Key{}, nil, err
		}
		p, err := read(transport.AuthRequestMore)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		moreReply := wire.NewDecoder(p)
		actual, challenged, challengePlusOne, err := parse(moreReply.Bytes())
		if err != nil || moreReply.Done() != nil || actual != nonce || !challenged || challengePlusOne != 58 {
			return cephx.Key{}, nil, errors.New("service challenge proof")
		}
		reply := wire.Encoder{}
		reply.U8(2)
		reply.U64(nonce + 1)
		reply.Bytes(secret)
		encrypted, err = key.Seal(cephx.UsageAuthorizeReply, reply.Data)
		if err != nil {
			return cephx.Key{}, nil, err
		}
		out := wire.Encoder{}
		out.Bytes(encrypted)
		final = out.Data
	}
	done := wire.Encoder{}
	done.U64(cfg.AuthDoneID)
	done.U32(cfg.Mode)
	done.Bytes(final)
	if err := write(transport.AuthDone, done.Data); err != nil {
		return cephx.Key{}, nil, err
	}
	if cfg.Mode == 1 {
		return key, nil, nil
	}
	return key, secret, nil
}
