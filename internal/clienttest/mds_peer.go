package clienttest

import (
	"crypto/hmac"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrSessionNotResumed is the failure of AuthenticateMDS when its Reconnect
// answered a SESSION_RECONNECT without resuming the session.
var ErrSessionNotResumed = errors.New("mock MDS answered SESSION_RECONNECT without resuming")

// AuthenticateMDS is the synthetic peer side of a client handshake that
// selects the MDS service and a fresh stateful MDS session; cfg.Role 1 is
// a MON and 2 an MDS. This independent synthetic peer exercises public
// service selection and a fresh stateful MDS handshake. It is not native
// interoperability evidence.
func AuthenticateMDS(conn net.Conn, cfg Peer) (*transport.Reader, *transport.Writer, error) {
	if cfg.ClientID == 0 {
		cfg.ClientID = 42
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
	if _, err := read(transport.Hello); err != nil {
		return nil, nil, err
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
	if d.U32() != 2 || d.U32() != 1 {
		return nil, nil, errors.New("bad method/mode count")
	}
	mode := d.U32()
	if mode != 1 && mode != 2 {
		return nil, nil, errors.New("bad connection mode")
	}
	authPayload := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, nil, err
	}
	key, encoded := CredentialKey()
	secret := make([]byte, 40)
	for i := range secret {
		secret[i] = byte(i)
	}
	var final []byte
	if cfg.Role == 1 {
		initial := wire.NewDecoder(authPayload)
		if initial.U8() != 10 || initial.U32() != 8 || initial.String() != "test" {
			return nil, nil, errors.New("identity")
		}
		initial.U64()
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
		proof.U64()
		proof.Bytes()
		services := cfg.Services
		if services == 0 {
			services = ceph.EntityTypeAuth | ceph.EntityTypeMgr
		}
		if proof.U32() != services || proof.Done() != nil {
			return nil, nil, errors.New("ticket request")
		}
		challengeBlob := wire.Encoder{}
		challengeBlob.U64(0x1234)
		challengeBlob.U64(nonce)
		hash := cephx.FromKey(key).Signature(challengeBlob.Data)
		var want uint64
		for i := 0; i < len(hash); i += 8 {
			want ^= binary.LittleEndian.Uint64(hash[i:])
		}
		if got != want {
			return nil, nil, errors.New("bad challenge proof")
		}
		tickets, err := Ticket(cephx.FromKey(key), encoded, ceph.EntityTypeAuth, cfg.AuthTTL)
		if err != nil {
			return nil, nil, err
		}
		connSecret := wire.Encoder{}
		connSecret.Bytes(secret)
		encrypted, err := cephx.FromKey(key).Seal(3, connSecret.Data)
		if err != nil {
			return nil, nil, err
		}
		wrapped := wire.Encoder{}
		wrapped.Bytes(encrypted)
		// Construct each selected optional service ticket independently and
		// combine its entry, rather than assuming a fixed MGR/OSD count.
		extra := []byte{1, 0, 0, 0, 0}
		var count uint32
		for _, service := range []uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMDS} {
			if services&service == 0 {
				continue
			}
			ticket, err := Ticket(cephx.FromKey(key), encoded, service, cfg.MgrTTL)
			if err != nil {
				return nil, nil, err
			}
			extra = append(extra, ticket[5:]...)
			count++
		}
		binary.LittleEndian.PutUint32(extra[1:5], count)
		if cfg.ExtraTickets != nil {
			if extra, err = cfg.ExtraTickets(cephx.FromKey(key), encoded, cfg.MgrTTL); err != nil {
				return nil, nil, err
			}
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
		parse := func(p []byte) (uint64, bool, uint64, error) {
			d := wire.NewDecoder(p)
			if d.U8() != 1 || d.U64() != cfg.ClientID || d.U32() != service {
				return 0, false, 0, errors.New("mgr authorizer")
			}
			d.U8()
			d.U64()
			d.Bytes()
			plain, err := cephx.FromKey(key).Open(0x10, d.Bytes())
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
		encrypted, err := cephx.FromKey(key).Seal(0x11, challenge.Data)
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
		encrypted, err = cephx.FromKey(key).Seal(0x12, reply.Data)
		if err != nil {
			return nil, nil, err
		}
		out := wire.Encoder{}
		out.Bytes(encrypted)
		final = out.Data
	}
	done := wire.Encoder{}
	done.U64(cfg.ClientID)
	done.U32(mode)
	done.Bytes(final)
	if err := write(transport.AuthDone, done.Data); err != nil {
		return nil, nil, err
	}
	sig := cephx.FromKey(key).Signature(rx.Data.Bytes())
	expected := cephx.FromKey(key).Signature(tx.Data.Bytes())
	rx.Active, tx.Active = false, false
	if mode == 2 {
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
	f, err := r.Read()
	if err != nil {
		return nil, nil, err
	}
	for f.Tag == transport.SessionReconnect && cfg.Reconnect != nil {
		tag, payload := cfg.Reconnect(f)
		if err := write(tag, payload); err != nil {
			return nil, nil, err
		}
		if tag == transport.SessionReconnectOK {
			_ = conn.SetDeadline(time.Time{})
			return r, w, nil
		}
		if tag != transport.SessionRetry && tag != transport.SessionRetryGlobal {
			return nil, nil, ErrSessionNotResumed
		}
		// A retry answer expects another SESSION_RECONNECT.
		if f, err = r.Read(); err != nil {
			return nil, nil, err
		}
	}
	if f.Tag != transport.ClientIdent || len(f.Segments) != 1 {
		return nil, nil, fmt.Errorf("expected tag %d, got %d", transport.ClientIdent, f.Tag)
	}
	p = f.Segments[0]
	clientIdent := wire.NewDecoder(p)
	clientAddresses := codec.DecodeAddresses(clientIdent)
	target := codec.DecodeAddress(clientIdent)
	if cfg.ClientAddresses != nil {
		cfg.ClientAddresses(clientAddresses)
	}
	clientID, globalSeq := clientIdent.U64(), clientIdent.U64()
	if cfg.ClientGlobalSeq != nil {
		cfg.ClientGlobalSeq(globalSeq)
	}
	supported, required := clientIdent.U64(), clientIdent.U64()
	flags, cookie := clientIdent.U64(), clientIdent.U64()
	if err := clientIdent.Done(); err != nil {
		return nil, nil, err
	}
	wantSupported, wantRequired := policy.Features, messenger.RequiredFeatures
	if cfg.CephFS {
		wantSupported, wantRequired = policy.CephFSFeatures, policy.CephFSFeatures&^policy.Features|messenger.RequiredFeatures
	}
	if cfg.Role == 2 && (clientID != cfg.ClientID || supported != wantSupported || required != wantRequired || flags != 0 || cookie == 0 || len(clientAddresses) != 1 || target.Type != 2 || target.Nonce != 0 && target.Nonce != 17 || target.Endpoint != netip.MustParseAddrPort("192.0.2.1:6805")) {
		return nil, nil, errors.New("MDS fresh stateful client ident changed identity, address, flags, cookie or fixed features")
	}
	if err := clientIdent.Err(); err != nil {
		return nil, nil, err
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
	if cfg.CephFS {
		features = policy.CephFSFeatures
	}
	if cfg.ServerFeatures != 0 {
		features = cfg.ServerFeatures
	}
	if cfg.Role == 4 {
		features |= 1<<8 | 1<<9
	}
	ident.U64(features)
	ident.U64(messenger.RequiredFeatures)
	if cfg.Role == 2 {
		ident.U64(0) // fresh stateful; no CEPH_MSG_CONNECT_LOSSY
		ident.U64(0x1020304050607080)
	} else {
		ident.U64(1)
		ident.U64(0)
	}
	if err := write(transport.ServerIdent, ident.Data); err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return r, w, nil
}

// MDSMonitor is the synthetic MON, authenticated by AuthenticateMDS, of a
// client with cfg: it sends a MonMap and an MgrMap, answers keepalives and
// answers every MON command with an empty success.
func MDSMonitor(conn net.Conn, cfg Peer) error {
	defer cleanuptest.Close(conn)
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	r, w, err := AuthenticateMDS(conn, cfg)
	if err != nil {
		return err
	}
	var seq uint64
	send := func(m message.Message) error {
		seq++
		m.Sequence, m.Priority, m.Version, m.CompatVersion = seq, 127, 1, 1
		return w.Write(transport.MessageFrame(m))
	}
	if err := send(message.Message{Type: ceph.MonMapMessage, Front: MonMap(20, [16]byte{1})}); err != nil {
		return err
	}
	if err := send(message.Message{Type: ceph.MgrMapMessage, Front: MgrMap(1, 99, 6800)}); err != nil {
		return err
	}
	for {
		frame, err := r.Read()
		if err != nil {
			return err
		}
		if frame.Tag == transport.Keepalive {
			if err := w.Write(transport.Frame{Tag: transport.KeepaliveAck, Segments: frame.Segments}); err != nil {
				return err
			}
			continue
		}
		if frame.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(frame)
		if err != nil {
			return err
		}
		if m.Type == ceph.SubscribeMessage {
			continue
		}
		if m.Type != ceph.MonCommandMessage {
			return fmt.Errorf("unexpected MON message %d", m.Type)
		}
		e := wire.Encoder{}
		codec.PaxosPrefix(&e, 0)
		e.U32(0)
		e.String("MON barrier")
		e.U32(0)
		if err := send(message.Message{Type: ceph.MonCommandReplyMessage, Transaction: m.Transaction, Front: e.Data}); err != nil {
			return err
		}
	}
}

// MDSMonitorUntilDisconnect serves a test that observes only the client's result.
func MDSMonitorUntilDisconnect(conn net.Conn, cfg Peer) { _ = MDSMonitor(conn, cfg) }
