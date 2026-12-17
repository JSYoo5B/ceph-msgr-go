package clienttest

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type TraceReader struct {
	io.Reader
	Active bool
	Data   bytes.Buffer
}

func (r *TraceReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.Active {
		r.Data.Write(p[:n])
	}
	return n, err
}

type TraceWriter struct {
	io.Writer
	Active bool
	Data   bytes.Buffer
}

func (w *TraceWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if w.Active {
		w.Data.Write(p[:n])
	}
	return n, err
}

// Credential returns the encoded aes256k secret every synthetic peer accepts.
func Credential() []byte {
	e := wire.Encoder{}
	e.U16(2)
	e.U32(0)
	e.U32(0)
	e.U16(32)
	e.Raw(bytes.Repeat([]byte{0x27}, 32))
	return e.Data
}

func Ticket(key cephx.Key, encoded []byte, service uint32, validity time.Duration) ([]byte, error) {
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
	blob.U64(7)
	blob.Bytes([]byte("opaque"))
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
// service: MGR first, as the original mock did, then OSD, MON and MDS.
func ServiceTickets(key cephx.Key, encoded []byte, services uint32, validity time.Duration) ([]byte, error) {
	extra, err := Ticket(key, encoded, ceph.EntityTypeMgr, validity)
	if err != nil {
		return nil, err
	}
	count := uint32(1)
	for _, service := range []uint32{ceph.EntityTypeOSD, ceph.EntityTypeMon, ceph.EntityTypeMDS} {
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
	FSID        ceph.FSID
	Release     byte
	Role        uint8
	ID          uint64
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
	// Entity and name are the expected initial identity (default CLIENT,
	// "test"); helloEntity observes the HELLO Entity type.
	Entity      uint32
	Name        string
	HelloEntity func(uint8)
	// ExtraTickets replaces mockServiceTickets for the initial reply.
	ExtraTickets func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error)
	// Mode is the only connection Mode the peer accepts and selects: 2
	// (secure, the default when zero) or 1 (CRC, keeping CRC framing).
	Mode uint32
}

// The synthetic peer exercises actual CephX state transitions and client
// routing. It shares the Go frame codec and is not a real-Ceph wire oracle.
func Authenticate(conn net.Conn, cfg Peer) (*transport.Reader, *transport.Writer, error) {
	if cfg.ClientID == 0 {
		cfg.ClientID = 42
	}
	if cfg.Mode == 0 {
		cfg.Mode = 2
	}
	rx := &TraceReader{Reader: conn, Active: true}
	tx := &TraceWriter{Writer: conn, Active: true}
	if _, err := transport.ReadBanner(rx, transport.Banner{Supported: 3, Required: 1}); err != nil {
		return nil, nil, err
	}
	if err := transport.WriteFull(tx, (transport.Banner{Supported: 3, Required: 1}).Encode()); err != nil {
		return nil, nil, err
	}
	r, w := transport.NewReader(rx, 0), transport.NewWriter(tx, 0)
	write := func(tag transport.Tag, p []byte) error {
		if cfg.Payload != nil {
			p = cfg.Payload(tag, p)
		}
		return w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
	}
	read := func(tag transport.Tag) ([]byte, error) {
		f, err := r.Read()
		if err != nil {
			return nil, err
		}
		if f.Tag != tag || len(f.Segments) != 1 {
			return nil, fmt.Errorf("expected tag %d, got %d", tag, f.Tag)
		}
		return f.Segments[0], nil
	}
	if p, err := read(transport.Hello); err != nil {
		return nil, nil, err
	} else if cfg.HelloEntity != nil && len(p) > 0 {
		cfg.HelloEntity(p[0])
	}
	hello := wire.Encoder{}
	hello.U8(cfg.Role)
	codec.EncodeAddress(&hello, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")})
	if err := write(transport.Hello, hello.Data); err != nil {
		return nil, nil, err
	}
	p, err := read(transport.AuthRequest)
	if err != nil {
		return nil, nil, err
	}
	d := wire.NewDecoder(p)
	if d.U32() != 2 || d.U32() != 1 || d.U32() != cfg.Mode {
		return nil, nil, errors.New("bad method/mode")
	}
	authPayload := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, nil, err
	}
	encoded := Credential()
	key, _ := cephx.ParseKey(base64.StdEncoding.EncodeToString(encoded))
	secret := make([]byte, 40)
	for i := range secret {
		secret[i] = byte(i)
	}
	var final []byte
	if cfg.Role == 1 {
		entity, name := cfg.Entity, cfg.Name
		if entity == 0 {
			entity, name = 8, "test"
		}
		initial := wire.NewDecoder(authPayload)
		if initial.U8() != 10 || initial.U32() != entity || initial.String() != name {
			return nil, nil, errors.New("identity")
		}
		previousGlobalID := initial.U64()
		if err := initial.Done(); err != nil {
			return nil, nil, err
		}
		challenge := wire.Encoder{}
		challenge.U8(1)
		challenge.U64(0x1234)
		more := wire.Encoder{}
		more.Bytes(challenge.Data)
		if err := write(transport.AuthReplyMore, more.Data); err != nil {
			return nil, nil, err
		}
		p, err := read(transport.AuthRequestMore)
		if err != nil {
			return nil, nil, err
		}
		container := wire.NewDecoder(p)
		proof := wire.NewDecoder(container.Bytes())
		if proof.U16() != 0x100 || proof.U8() != 3 {
			return nil, nil, errors.New("auth request version")
		}
		nonce, got := proof.U64(), proof.U64()
		proof.U8()
		oldSecretID, oldTicket := proof.U64(), proof.Bytes()
		services := cfg.Services
		if services == 0 {
			services = ceph.EntityTypeAuth | ceph.EntityTypeMgr
		}
		if proof.U32() != services || proof.Done() != nil {
			return nil, nil, errors.New("ticket request")
		}
		if cfg.AuthProof != nil {
			cfg.AuthProof(previousGlobalID, oldSecretID, oldTicket)
		}
		challengeBlob := wire.Encoder{}
		challengeBlob.U64(0x1234)
		challengeBlob.U64(nonce)
		hash := key.Signature(challengeBlob.Data)
		var want uint64
		for i := 0; i < len(hash); i += 8 {
			want ^= binary.LittleEndian.Uint64(hash[i:])
		}
		if got != want {
			return nil, nil, errors.New("bad challenge proof")
		}
		tickets, err := Ticket(key, encoded, ceph.EntityTypeAuth, cfg.AuthTTL)
		if err != nil {
			return nil, nil, err
		}
		connSecret := wire.Encoder{}
		connSecret.Bytes(secret)
		encrypted, err := key.Seal(3, connSecret.Data)
		if err != nil {
			return nil, nil, err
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
			return nil, nil, err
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
		if cfg.Role == 4 {
			service = ceph.EntityTypeOSD
		}
		parse := func(p []byte) (uint64, bool, uint64, error) {
			d := wire.NewDecoder(p)
			if d.U8() != 1 || d.U64() != cfg.ClientID || d.U32() != service {
				return 0, false, 0, errors.New("mgr authorizer")
			}
			d.U8()
			d.U64()
			d.Bytes()
			plain, err := key.Open(0x10, d.Bytes())
			if err != nil {
				return 0, false, 0, err
			}
			body := wire.NewDecoder(plain)
			if body.U8() != 2 {
				return 0, false, 0, wire.ErrVersion
			}
			nonce, challenged, challenge := body.U64(), body.Bool(), body.U64()
			return nonce, challenged, challenge, body.Done()
		}
		nonce, challenged, _, err := parse(authPayload)
		if err != nil || challenged {
			return nil, nil, errors.New("mgr initial proof")
		}
		challenge := wire.Encoder{}
		challenge.U8(1)
		challenge.U64(57)
		encrypted, err := key.Seal(0x11, challenge.Data)
		if err != nil {
			return nil, nil, err
		}
		more := wire.Encoder{}
		more.Bytes(encrypted)
		if err := write(transport.AuthReplyMore, more.Data); err != nil {
			return nil, nil, err
		}
		p, err := read(transport.AuthRequestMore)
		if err != nil {
			return nil, nil, err
		}
		moreReply := wire.NewDecoder(p)
		actual, challenged, challengePlusOne, err := parse(moreReply.Bytes())
		if err != nil || actual != nonce || !challenged || challengePlusOne != 58 {
			return nil, nil, errors.New("mgr challenge proof")
		}
		reply := wire.Encoder{}
		reply.U8(2)
		reply.U64(nonce + 1)
		reply.Bytes(secret)
		encrypted, err = key.Seal(0x12, reply.Data)
		if err != nil {
			return nil, nil, err
		}
		out := wire.Encoder{}
		out.Bytes(encrypted)
		final = out.Data
	}
	done := wire.Encoder{}
	done.U64(cfg.ClientID)
	done.U32(cfg.Mode)
	done.Bytes(final)
	if err := write(transport.AuthDone, done.Data); err != nil {
		return nil, nil, err
	}
	sig := key.Signature(rx.Data.Bytes())
	expected := key.Signature(tx.Data.Bytes())
	rx.Active, tx.Active = false, false
	if cfg.Mode == 2 {
		if err := r.EnableSecure(secret[:16], secret[28:40]); err != nil {
			return nil, nil, err
		}
		if err := w.EnableSecure(secret[:16], secret[16:28]); err != nil {
			return nil, nil, err
		}
	}
	p, err = read(transport.AuthSignature)
	if err != nil {
		return nil, nil, err
	}
	if !hmac.Equal(p, expected) {
		return nil, nil, errors.New("transcript")
	}
	if err := write(transport.AuthSignature, sig); err != nil {
		return nil, nil, err
	}
	if _, err := read(transport.CompressionRequest); err != nil {
		return nil, nil, err
	}
	noCompression := wire.Encoder{}
	noCompression.U8(0)
	noCompression.U32(0)
	if err := write(transport.CompressionDone, noCompression.Data); err != nil {
		return nil, nil, err
	}
	p, err = read(transport.ClientIdent)
	if err != nil {
		return nil, nil, err
	}
	clientIdent := wire.NewDecoder(p)
	clientAddresses := codec.DecodeAddresses(clientIdent)
	target := codec.DecodeAddress(clientIdent)
	if err := clientIdent.Err(); err != nil {
		return nil, nil, err
	}
	if cfg.ClientAddresses != nil {
		cfg.ClientAddresses(clientAddresses)
	}
	if cfg.ClientGlobalSeq != nil || cfg.ClientName != nil {
		name, globalSeq := clientIdent.U64(), clientIdent.U64()
		supported, required := clientIdent.U64(), clientIdent.U64()
		if cfg.ClientGlobalSeq != nil {
			cfg.ClientGlobalSeq(globalSeq)
		}
		if cfg.ClientName != nil {
			cfg.ClientName(name, supported, required)
		}
	}
	if cfg.Ident != nil {
		cfg.Ident(target)
	}
	addresses := cfg.Addresses
	if addresses == nil {
		addresses = []ceph.Address{target}
	}
	ident := wire.Encoder{}
	codec.EncodeAddresses(&ident, addresses)
	ident.U64(cfg.ID)
	ident.U64(1)
	features := policy.Features
	if cfg.Role == 4 {
		features |= 1<<8 | 1<<9
	}
	if cfg.ServerFeatures != 0 {
		features = cfg.ServerFeatures
	}
	ident.U64(features)
	ident.U64(messenger.RequiredFeatures)
	ident.U64(1)
	ident.U64(0)
	if err := write(transport.ServerIdent, ident.Data); err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return r, w, nil
}

func Daemon(conn net.Conn, cfg Peer) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	r, w, err := Authenticate(conn, cfg)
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
			if err := send(message.Message{Type: ceph.MgrMapMessage, Front: MgrMap(1, 99, 6800)}); err != nil {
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
			if err := send(message.Message{Type: ceph.MonGetVersionReplyMessage, Version: 2, Transaction: m.Transaction, Front: e.Data}); err != nil {
				return err
			}
			continue
		}
		if m.Type == ceph.StatfsMessage && cfg.Role == 1 {
			if len(m.Front) == 43 && m.Front[34] == 1 && m.Front[42] == 0x7f {
				continue // the pool id 0x7f... stands for a request the MON ignores
			}
			e := wire.Encoder{}
			e.Raw(cfg.FSID[:])
			e.U64(41)
			e.U64(1000)
			e.U64(300)
			e.U64(700)
			e.U64(12)
			if err := send(message.Message{Type: ceph.StatfsReplyMessage, Version: 1, Transaction: m.Transaction, Front: e.Data}); err != nil {
				return err
			}
			continue
		}
		if m.Type == ceph.PoolOpMessage && cfg.Role == 1 {
			if cfg.Command != nil {
				cfg.Command(m)
			}
			if strings.Contains(string(m.Front), "block") {
				continue
			}
			if err := send(PoolOpReply(cfg.FSID, m)); err != nil {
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
		if strings.Contains(string(m.Front), "drop") {
			return nil
		}
		if strings.Contains(string(m.Front), "switch") {
			if err := send(message.Message{Type: ceph.MgrMapMessage, Front: MgrMap(2, 100, 6801)}); err != nil {
				return err
			}
		}
		if strings.Contains(string(m.Front), "block") {
			continue
		}
		code := int32(0)
		if strings.Contains(string(m.Front), "deny") {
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
		response := message.Message{Type: typ, Transaction: m.Transaction, Front: e.Data, Data: data}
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
func Dialer(release byte, fsid [16]byte) func(context.Context, string, string) (net.Conn, error) {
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
		go func() { _ = Daemon(peer, Peer{FSID: fsid, Release: release, Role: role, ID: id}) }()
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
	return message.Message{Type: ceph.PoolOpReplyMessage, Version: 1, Transaction: request.Transaction, Front: e.Data}
}

// DaemonUntilDisconnect serves a test that observes the client side only.
// The client may deliberately terminate the connection at any protocol step.
func DaemonUntilDisconnect(conn net.Conn, cfg Peer) { _ = Daemon(conn, cfg) }
