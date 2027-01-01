package mgr

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestSecureIdentRewriteChangesOnlyTheFirstServerIdent drives
// secureIdentConn with a synthetic secure handshake: the peer's AUTH_REQUEST
// carries a ticket sealed with a rotating secret the listener's lookup
// holds, AUTH_DONE carries the connection secret sealed with the ticket's
// session key, and the acceptor then writes AUTH_SIGNATURE, SERVER_IDENT
// (with a segment longer than the first secure chunk) and a three-segment
// MESSAGE in secure frames, in fragmented writes. Only the first
// connection's SERVER_IDENT loses its lossy flag and gains the cookie; every
// frame still decrypts with the acceptor's key and nonce sequence; a later
// connection passes byte for byte; and a ticket whose secret ID the lookup
// lacks stops the wrapper instead of passing frames unread.
func TestSecureIdentRewriteChangesOnlyTheFirstServerIdent(t *testing.T) {
	ringEncoded := wire.Encoder{}
	ringEncoded.U16(cephx.AES256K)
	ringEncoded.U32(0)
	ringEncoded.U32(0)
	ringEncoded.U16(32)
	ringEncoded.Raw(bytes.Repeat([]byte{0x41}, 32))
	ring, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(ringEncoded.Data))
	if err != nil {
		t.Fatal(err)
	}
	session, sessionBytes := clienttest.CredentialKey(t)
	const secretID = 5
	authorizer := wire.Encoder{}
	authorizer.U8(1)
	authorizer.U64(4100)
	authorizer.U32(ceph.EntityTypeMgr)
	authorizer.U8(1)
	authorizer.U64(secretID)
	ticket, err := daemontest.PeerTicketInfo(cephx.FromKey(ring), sessionBytes, ceph.EntityTypeOSD, "0", 4100)
	if err != nil {
		t.Fatal(err)
	}
	authorizer.Bytes(ticket)
	authorizer.Bytes([]byte{1, 2, 3})
	request := wire.Encoder{}
	request.U32(2)
	request.U32(1)
	request.U32(2)
	request.Bytes(authorizer.Data)
	var inbound bytes.Buffer
	inbound.Write(transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}.Encode())
	in := transport.NewWriter(&inbound, 1<<20)
	for _, f := range []transport.Frame{{Tag: transport.Hello, Segments: [][]byte{{1, 2, 3}}}, {Tag: transport.AuthRequest, Segments: [][]byte{request.Data}}} {
		if err := in.Write(f); err != nil {
			t.Fatal(err)
		}
	}

	secret := bytes.Repeat([]byte{0x5a}, 64)
	for i := range secret {
		secret[i] ^= byte(i)
	}
	replyPlain := wire.Encoder{}
	replyPlain.U8(2)
	replyPlain.U64(77)
	replyPlain.Bytes(secret)
	sealed, err := cephx.FromKey(session).Seal(0x12, replyPlain.Data)
	if err != nil {
		t.Fatal(err)
	}
	reply := wire.Encoder{}
	reply.Bytes(sealed)
	done := wire.Encoder{}
	done.U64(4100)
	done.U32(2)
	done.Bytes(reply.Data)
	ident := make([]byte, 70)
	binary.LittleEndian.PutUint64(ident[54:], 1) // lossy
	var stream bytes.Buffer
	stream.Write(transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}.Encode())
	w := transport.NewWriter(&stream, 1<<20)
	for _, f := range []transport.Frame{{Tag: transport.Hello, Segments: [][]byte{{4, 5}}}, {Tag: transport.AuthReplyMore, Segments: [][]byte{{6}}}, {Tag: transport.AuthDone, Segments: [][]byte{done.Data}}} {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	plainLength := stream.Len()
	if err := w.EnableSecure(secret[:16], secret[16:28]); err != nil {
		t.Fatal(err)
	}
	for _, f := range []transport.Frame{{Tag: transport.AuthSignature, Segments: [][]byte{bytes.Repeat([]byte{9}, 32)}}, {Tag: transport.ServerIdent, Segments: [][]byte{ident}}, {Tag: transport.Message, Segments: [][]byte{{9}, {8, 8}, {7, 7, 7}}}} {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	original := stream.Bytes()

	listener := &secureIdentListener{keys: func(id uint64) (cephx.Key, bool) { return cephx.FromKey(ring), id == secretID }, cookie: 0x1122334455667789}
	run := func(lookup func(uint64) (cephx.Key, bool)) ([]byte, error) {
		listener.keys = lookup
		var out bytes.Buffer
		conn := &secureIdentConn{Conn: secureStreamConn{in: bytes.NewReader(inbound.Bytes()), out: &out}, listener: listener}
		buf := make([]byte, 5)
		for {
			if _, err := conn.Read(buf); err != nil {
				break
			}
		}
		for rest := original; len(rest) > 0; {
			n := min(7, len(rest))
			if _, err := conn.Write(rest[:n]); err != nil {
				return out.Bytes(), err
			}
			rest = rest[n:]
		}
		return out.Bytes(), nil
	}
	holds := func(id uint64) (cephx.Key, bool) { return cephx.FromKey(ring), id == secretID }
	first, err := run(holds)
	if err != nil || !listener.rewritten.Load() || len(first) != len(original) || !bytes.Equal(first[:plainLength], original[:plainLength]) {
		t.Fatal("first SERVER_IDENT not rewritten in place", len(first), len(original), err)
	}
	r := transport.NewReader(bytes.NewReader(first[plainLength:]), 1<<20)
	if err := r.EnableSecure(secret[:16], secret[16:28]); err != nil {
		t.Fatal(err)
	}
	signature, _ := r.Read()
	server, err := r.Read()
	message, merr := r.Read()
	if err != nil || merr != nil || signature.Tag != transport.AuthSignature || server.Tag != transport.ServerIdent || message.Tag != transport.Message || len(message.Segments) != 3 || !bytes.Equal(message.Segments[2], []byte{7, 7, 7}) {
		t.Fatal("rewritten secure stream", signature.Tag, server.Tag, message.Tag, err, merr)
	}
	seg := server.Segments[0]
	if flags, cookie := binary.LittleEndian.Uint64(seg[54:]), binary.LittleEndian.Uint64(seg[62:]); flags != 0 || cookie != listener.cookie || !bytes.Equal(seg[:54], ident[:54]) {
		t.Fatalf("flags %d cookie %#x", flags, cookie)
	}
	if second, err := run(holds); err != nil || !bytes.Equal(second, original) {
		t.Fatal("a later connection's SERVER_IDENT was rewritten", err)
	}
	listener.claimed.Store(false)
	if _, err := run(func(uint64) (cephx.Key, bool) { return cephx.Key{}, false }); err == nil {
		t.Fatal("a ticket whose secret the lookup lacks passed unread")
	}
}
