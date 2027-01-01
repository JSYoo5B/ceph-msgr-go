package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// These tests use synthetic captures only. Frames are produced by the
// product's internal/transport writer, so they check that the separate capture
// walker, reassembly and passive derivation agree with that writer; they are
// not evidence of native interoperability (see the package doc in main.go).

type pcapBuilder struct {
	buf     bytes.Buffer
	t       time.Time
	snaplen uint32
}

func newPcap(snaplen uint32) *pcapBuilder {
	b := &pcapBuilder{t: time.Unix(1_700_000_000, 0), snaplen: snaplen}
	h := make([]byte, 24)
	binary.LittleEndian.PutUint32(h[0:], 0xa1b2c3d4)
	binary.LittleEndian.PutUint16(h[4:], 2)
	binary.LittleEndian.PutUint16(h[6:], 4)
	binary.LittleEndian.PutUint32(h[16:], snaplen)
	binary.LittleEndian.PutUint32(h[20:], linkEthernet)
	b.buf.Write(h)
	return b
}

func (b *pcapBuilder) tcp(src, dst netip.AddrPort, seq, ack uint32, flags uint8, payload []byte) {
	ip := make([]byte, 20+20+len(payload))
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:], uint16(len(ip)))
	ip[8], ip[9] = 64, 6
	s4, d4 := src.Addr().As4(), dst.Addr().As4()
	copy(ip[12:], s4[:])
	copy(ip[16:], d4[:])
	t := ip[20:]
	binary.BigEndian.PutUint16(t[0:], src.Port())
	binary.BigEndian.PutUint16(t[2:], dst.Port())
	binary.BigEndian.PutUint32(t[4:], seq)
	binary.BigEndian.PutUint32(t[8:], ack)
	t[12], t[13] = 5<<4, flags
	copy(t[20:], payload)
	frame := append(make([]byte, 12), 0x08, 0x00)
	frame = append(frame, ip...)
	caplen := uint32(len(frame))
	if caplen > b.snaplen {
		caplen = b.snaplen
	}
	b.t = b.t.Add(time.Millisecond)
	h := make([]byte, 16)
	binary.LittleEndian.PutUint32(h[0:], uint32(b.t.Unix()))
	binary.LittleEndian.PutUint32(h[4:], uint32(b.t.Nanosecond()/1000))
	binary.LittleEndian.PutUint32(h[8:], caplen)
	binary.LittleEndian.PutUint32(h[12:], uint32(len(frame)))
	b.buf.Write(h)
	b.buf.Write(frame[:caplen])
}

var (
	cliAddr = netip.MustParseAddrPort("10.0.0.1:40000")
	monAddr = netip.MustParseAddrPort("10.0.0.2:3300")
)

// conversation writes a TCP connection carrying the two byte streams, split
// into small, interleaved segments with one retransmission.
func conversation(b *pcapBuilder, client, server netip.AddrPort, c2s, s2c []byte, chunk int, close bool) {
	const ci, si = 1000, 5000
	b.tcp(client, server, ci, 0, tcpSYN, nil)
	b.tcp(server, client, si, ci+1, tcpSYN|tcpACK, nil)
	b.tcp(client, server, ci+1, si+1, tcpACK, nil)
	var co, so int
	for co < len(c2s) || so < len(s2c) {
		if co < len(c2s) {
			n := min(chunk, len(c2s)-co)
			b.tcp(client, server, uint32(ci+1+co), uint32(si+1+so), tcpACK, c2s[co:co+n])
			if co == 0 {
				b.tcp(client, server, uint32(ci+1+co), uint32(si+1+so), tcpACK, c2s[co:co+n]) // retransmission
			}
			co += n
		}
		if so < len(s2c) {
			n := min(chunk+3, len(s2c)-so)
			b.tcp(server, client, uint32(si+1+so), uint32(ci+1+co), tcpACK, s2c[so:so+n])
			so += n
		}
	}
	if close {
		b.tcp(server, client, uint32(si+1+so), uint32(ci+1+co), tcpFIN|tcpACK, nil)
		b.tcp(client, server, uint32(ci+1+co), uint32(si+2+so), tcpFIN|tcpACK, nil)
	}
}

func encodedKey(kind uint16, secret []byte) string {
	e := wire.Encoder{}
	e.U16(kind)
	e.U32(1)
	e.U32(0)
	e.U16(uint16(len(secret)))
	e.Raw(secret)
	return base64.StdEncoding.EncodeToString(e.Data)
}

func mustKey(t *testing.T, kind uint16, fill byte, n int) (cephx.Key, []byte) {
	t.Helper()
	secret := bytes.Repeat([]byte{fill}, n)
	k, err := cephx.ParseKey(encodedKey(kind, secret))
	if err != nil {
		t.Fatal(err)
	}
	e := wire.Encoder{}
	e.U16(kind)
	e.U32(1)
	e.U32(0)
	e.U16(uint16(len(secret)))
	e.Raw(secret)
	return k, e.Data
}

// authDone builds a MON CephX AUTH_DONE payload: one AUTH ticket encrypted
// with the client key and a connection secret sealed with the session key.
func authDone(t *testing.T, client cephx.Key, sessionEncoded []byte, session cephx.Key, secret []byte) []byte {
	t.Helper()
	ticket := wire.Encoder{}
	ticket.U8(1)
	ticket.Raw(sessionEncoded)
	ticket.U32(3600)
	ticket.U32(0)
	sealed, err := client.Seal(4, ticket.Data)
	if err != nil {
		t.Fatal(err)
	}
	blob := wire.Encoder{}
	blob.U8(1)
	blob.U64(7)
	blob.Bytes([]byte("opaque-ticket"))
	e := wire.Encoder{}
	e.U16(0x100)
	e.U32(0)
	e.U8(1)
	e.U32(1)
	e.U32(0x20) // CEPH_ENTITY_TYPE_AUTH
	e.U8(1)
	e.Bytes(sealed)
	e.U8(0)
	e.Bytes(blob.Data)
	inner := wire.Encoder{}
	inner.Bytes(secret)
	conn, err := session.Seal(3, inner.Data)
	if err != nil {
		t.Fatal(err)
	}
	ce := wire.Encoder{}
	ce.Bytes(conn)
	e.Bytes(ce.Data)
	e.Bytes(nil)
	return e.Data
}

func banner() []byte {
	return transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}.Encode()
}

func frame(t *testing.T, w *transport.Writer, tag transport.Tag, seg []byte) {
	t.Helper()
	if err := w.Write(transport.Frame{Tag: tag, Segments: [][]byte{seg}}); err != nil {
		t.Fatal(err)
	}
}

// monStreams produces a MON session in the given mode, with one MESSAGE in
// each direction after SERVER_IDENT.
func monStreams(t *testing.T, mode uint32, payload, secret []byte) ([]byte, []byte) {
	var c2s, s2c bytes.Buffer
	c2s.Write(banner())
	s2c.Write(banner())
	cw, sw := transport.NewWriter(&c2s, 0), transport.NewWriter(&s2c, 0)
	frame(t, cw, transport.Hello, []byte{8, 0})
	frame(t, sw, transport.Hello, []byte{1, 0})
	req := wire.Encoder{}
	req.U32(2)
	req.U32(1)
	req.U32(mode)
	req.Bytes([]byte("initial"))
	frame(t, cw, transport.AuthRequest, req.Data)
	frame(t, sw, transport.AuthReplyMore, []byte("challenge"))
	frame(t, cw, transport.AuthRequestMore, []byte("proof"))
	done := wire.Encoder{}
	done.U64(4242)
	done.U32(mode)
	done.Bytes(payload)
	frame(t, sw, transport.AuthDone, done.Data)
	if mode == modeSecure {
		if err := cw.EnableSecure(secret[:16], secret[28:40]); err != nil {
			t.Fatal(err)
		}
		if err := sw.EnableSecure(secret[:16], secret[16:28]); err != nil {
			t.Fatal(err)
		}
	}
	frame(t, cw, transport.AuthSignature, bytes.Repeat([]byte{1}, 32))
	frame(t, sw, transport.AuthSignature, bytes.Repeat([]byte{2}, 32))
	frame(t, cw, transport.ClientIdent, bytes.Repeat([]byte{3}, 70))
	frame(t, sw, transport.ServerIdent, bytes.Repeat([]byte{4}, 70))
	m := message.Message{Sequence: 1, Transaction: 9, Type: ceph.MonCommandMessage, Version: 1, Front: []byte("front")}
	if err := cw.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	m = message.Message{Sequence: 1, Transaction: 9, AckSequence: 1, Type: ceph.MonCommandReplyMessage, Version: 1, Front: bytes.Repeat([]byte{5}, 100), Data: []byte("{}")}
	if err := sw.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	return c2s.Bytes(), s2c.Bytes()
}

func tags(frames []frameInfo) string {
	var s []string
	for _, f := range frames {
		s = append(s, f.Tag)
	}
	return strings.Join(s, ",")
}

func fixture(t *testing.T) (cephx.Key, []byte, []byte) {
	client, _ := mustKey(t, cephx.AES256K, 0x11, 32)
	session, sessionEncoded := mustKey(t, cephx.AES, 0x22, 16)
	secret := make([]byte, 40)
	for i := range secret {
		secret[i] = byte(i + 1)
	}
	return client, authDone(t, client, sessionEncoded, session, secret), secret
}

const wantClient = "HELLO,AUTH_REQUEST,AUTH_REQUEST_MORE,AUTH_SIGNATURE,CLIENT_IDENT,MESSAGE"
const wantServer = "HELLO,AUTH_REPLY_MORE,AUTH_DONE,AUTH_SIGNATURE,SERVER_IDENT,MESSAGE"

func TestSecureCaptureOpaqueWithoutKey(t *testing.T) {
	_, payload, secret := fixture(t)
	c2s, s2c := monStreams(t, modeSecure, payload, secret)
	b := newPcap(65535)
	conversation(b, cliAddr, monAddr, c2s, s2c, 7, true)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	c := rep.Connections[0]
	if c.ConMode != "secure" || c.TCPOutcome != "server FIN first" || c.C2S.Retransmitted != 1 {
		t.Fatalf("connection %+v", c)
	}
	if got := tags(c.C2S.Msgr.Frames); got != "HELLO,AUTH_REQUEST,AUTH_REQUEST_MORE" {
		t.Fatalf("client tags %s", got)
	}
	if c.MsgrOutcome != "authenticated; post-auth secure traffic opaque" {
		t.Fatalf("opaque outcome %q", c.MsgrOutcome)
	}
	if c.S2C.Msgr.OpaqueBytes == 0 || c.C2S.Msgr.OpaqueBytes == 0 {
		t.Fatalf("secure traffic should be opaque: %+v %+v", c.S2C.Msgr, c.C2S.Msgr)
	}
}

func TestSecureCapturePassiveDerivation(t *testing.T) {
	client, payload, secret := fixture(t)
	c2s, s2c := monStreams(t, modeSecure, payload, secret)
	b := newPcap(65535)
	conversation(b, cliAddr, monAddr, c2s, s2c, 5, true)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20,
		Entity: "client.test", Key: &client})
	if err != nil {
		t.Fatal(err)
	}
	c := rep.Connections[0]
	if c.SecretState != "derived from captured AUTH_DONE" {
		t.Fatalf("secret state %q", c.SecretState)
	}
	if got := tags(c.C2S.Msgr.Frames); got != wantClient {
		t.Fatalf("client tags %s", got)
	}
	if got := tags(c.S2C.Msgr.Frames); got != wantServer {
		t.Fatalf("server tags %s", got)
	}
	last := c.S2C.Msgr.Frames[len(c.S2C.Msgr.Frames)-1]
	if last.Message == nil || last.Message.Type != ceph.MonCommandReplyMessage || last.Message.Tid != 9 || last.Message.AckSeq != 1 || !last.Encrypted {
		t.Fatalf("reply %+v", last)
	}
	if c.MsgrOutcome != "session established; messages exchanged" {
		t.Fatalf("outcome %q", c.MsgrOutcome)
	}
	// A wrong key must fail closed rather than mislabel frames.
	other, _ := mustKey(t, cephx.AES256K, 0x33, 32)
	b = newPcap(65535)
	conversation(b, cliAddr, monAddr, c2s, s2c, 5, true)
	rep, err = analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20,
		Entity: "client.test", Key: &other})
	if err != nil {
		t.Fatal(err)
	}
	if s := rep.Connections[0].SecretState; !strings.HasPrefix(s, "derivation failed") {
		t.Fatalf("wrong key state %q", s)
	}
}

func TestCRCCaptureDecodesWithoutKey(t *testing.T) {
	_, payload, _ := fixture(t)
	c2s, s2c := monStreams(t, modeCRC, payload, nil)
	b := newPcap(65535)
	conversation(b, cliAddr, monAddr, c2s, s2c, 11, false)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	c := rep.Connections[0]
	if c.ConMode != "crc" || c.TCPOutcome != "open at capture end" {
		t.Fatalf("connection %+v", c)
	}
	if tags(c.C2S.Msgr.Frames) != wantClient || tags(c.S2C.Msgr.Frames) != wantServer {
		t.Fatalf("tags %s / %s", tags(c.C2S.Msgr.Frames), tags(c.S2C.Msgr.Frames))
	}
}

func TestRefusedAndGapAndTruncation(t *testing.T) {
	_, payload, _ := fixture(t)
	c2s, s2c := monStreams(t, modeCRC, payload, nil)
	b := newPcap(65535)
	closed := netip.MustParseAddrPort("10.0.0.2:3301")
	b.tcp(cliAddr, closed, 77, 0, tcpSYN, nil)
	b.tcp(closed, cliAddr, 0, 78, tcpRST|tcpACK, nil)
	// A capture that lost one server segment which the client acknowledged.
	const ci, si = 1000, 5000
	other := netip.MustParseAddrPort("10.0.0.1:40001")
	b.tcp(other, monAddr, ci, 0, tcpSYN, nil)
	b.tcp(monAddr, other, si, ci+1, tcpSYN|tcpACK, nil)
	b.tcp(other, monAddr, ci+1, si+1, tcpACK, c2s[:26])
	b.tcp(monAddr, other, si+1, ci+27, tcpACK, s2c[:40])
	b.tcp(monAddr, other, si+61, ci+27, tcpACK, s2c[60:80]) // bytes 40..60 missing
	b.tcp(other, monAddr, ci+27, si+81, tcpACK, nil)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if got := rep.Connections[0].TCPOutcome; got != "refused (SYN answered by RST)" {
		t.Fatalf("refused outcome %q", got)
	}
	g := rep.Connections[1].S2C
	// Only bytes 40..60 are missing; the captured tail 60..80 is not loss.
	if len(g.Gaps) != 1 || g.Gaps[0] != (gap{40, 20}) || g.AckedNotCaptured != 20 {
		t.Fatalf("gap report %+v", g)
	}
	// Snaplen truncation is reported per record and as missing bytes.
	b = newPcap(80)
	conversation(b, cliAddr, monAddr, c2s, s2c, 64, false)
	rep, err = analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Pcap.Truncated == 0 || rep.Connections[0].C2S.SnaplenMissing == 0 || len(rep.Connections[0].C2S.Gaps) == 0 {
		t.Fatalf("truncation not reported: %+v %+v", rep.Pcap, rep.Connections[0].C2S)
	}
}

// A SYN retransmitted with the same ISN is one connection attempt (observed
// live while the MON restarted); a new ISN on the same four-tuple is a new one.
func TestSYNRetransmissionAndTupleReuse(t *testing.T) {
	b := newPcap(65535)
	b.tcp(cliAddr, monAddr, 100, 0, tcpSYN, nil)
	b.tcp(cliAddr, monAddr, 100, 0, tcpSYN, nil)
	b.tcp(monAddr, cliAddr, 900, 101, tcpSYN|tcpACK, nil)
	b.tcp(cliAddr, monAddr, 101, 901, tcpRST, nil)
	b.tcp(cliAddr, monAddr, 5000, 0, tcpSYN, nil)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Connections) != 2 || rep.Connections[0].SYNs != 2 || rep.Connections[0].TCPOutcome != "client RST first" ||
		rep.Connections[1].TCPOutcome != "unanswered SYN" {
		t.Fatalf("connections %+v", rep.Connections)
	}
}

func TestRejectsPcapng(t *testing.T) {
	_, err := analyze("x", bytes.NewReader([]byte{0x0a, 0x0d, 0x0d, 0x0a, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}), analysisOptions{})
	if err != errPcapng {
		t.Fatalf("got %v", err)
	}
}

func TestMonLogCrossCheck(t *testing.T) {
	_, payload, _ := fixture(t)
	c2s, s2c := monStreams(t, modeCRC, payload, nil)
	b := newPcap(65535)
	conversation(b, cliAddr, monAddr, c2s, s2c, 9, true)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	prefix := "2026-01-01T00:00:00.000+0000 7f 10 --2- [v2:10.0.0.2:3300/0] >> v2:10.0.0.1:40000/0 conn(0xabc 0xdef crc :-1 s=READY pgs=0 cs=0 l=1).handle_read_frame_dispatch tag="
	var log strings.Builder
	for _, tag := range []int{1, 2, 5, 7, 8, 17} {
		log.WriteString(prefix)
		log.WriteString(string(rune('0' + tag/10)))
		log.WriteString(string(rune('0' + tag%10)))
		log.WriteString("\n")
	}
	log.WriteString("x 2 --2- [v2:10.0.0.2:3300/0] >> v2:10.0.0.1:40000/0 conn(0xabc 0xdef crc :-1 s=READY).write_message sending message m=0x1 seq=1 mon_command_ack([...]=0 v0) v1\n")
	logs, err := parseMonLog(strings.NewReader(log.String()))
	if err != nil {
		t.Fatal(err)
	}
	cross := crosscheck(rep, logs, 3300)
	if len(cross) != 1 || !cross[0].TagsEqual || !cross[0].ModeEqual || !cross[0].SeqsEqual {
		t.Fatalf("cross-check %+v", cross)
	}
	// Native clients advertise IP:0/nonce. A same-host native client (the
	// MON's own readiness check) must not be paired with the capture client.
	native := strings.ReplaceAll(log.String(), "v2:10.0.0.1:40000/0", "10.0.0.2:0/111")
	native = strings.ReplaceAll(native, "0xabc", "0x111")
	own := strings.ReplaceAll(log.String(), "v2:10.0.0.1:40000/0", "10.0.0.1:0/222")
	logs, err = parseMonLog(strings.NewReader(native + own))
	if err != nil {
		t.Fatal(err)
	}
	cross = crosscheck(rep, logs, 3300)
	if len(cross) != 1 || cross[0].Log == nil || cross[0].Log.Pointer != "0xabc" || !cross[0].TagsEqual {
		t.Fatalf("IP-only cross-check %+v", cross)
	}
	if peerHasIP([]string{"110.0.0.1:0/1"}, "10.0.0.1:5") || !peerHasIP([]string{"[v2:10.0.0.1:0/1]"}, "10.0.0.1:5") {
		t.Fatal("peer IP boundary")
	}
}

// Bytes beyond the per-direction analysis bound were captured; they must be
// reported as analysis-limit truncation, never as peer-acknowledged capture
// loss, and the prefix within the bound stays reassembled.
func TestAnalysisLimitIsNotCaptureLoss(t *testing.T) {
	const ci, si = 1000, 5000
	b := newPcap(65535)
	b.tcp(cliAddr, monAddr, ci, 0, tcpSYN, nil)
	b.tcp(monAddr, cliAddr, si, ci+1, tcpSYN|tcpACK, nil)
	b.tcp(cliAddr, monAddr, ci+1, si+1, tcpACK, []byte("abc"))
	b.tcp(monAddr, cliAddr, si+1, ci+4, tcpACK, nil)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 2, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	d := rep.Connections[0].C2S
	if d.AckedNotCaptured != 0 || d.LimitExcluded != 1 || d.Limit != 2 || d.Reassembled != 2 || len(d.Gaps) != 0 {
		t.Fatalf("limit truncation misattributed: %+v", d)
	}
	// A real capture loss before the bound is still reported as such.
	b = newPcap(65535)
	b.tcp(cliAddr, monAddr, ci, 0, tcpSYN, nil)
	b.tcp(monAddr, cliAddr, si, ci+1, tcpSYN|tcpACK, nil)
	b.tcp(cliAddr, monAddr, ci+1, si+1, tcpACK, []byte("a"))
	b.tcp(monAddr, cliAddr, si+1, ci+4, tcpACK, nil) // acknowledges 3 bytes; 2 not captured
	rep, err = analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if d := rep.Connections[0].C2S; d.AckedNotCaptured != 2 || d.LimitExcluded != 0 {
		t.Fatalf("capture loss not reported: %+v", d)
	}
}

// Payload captured after a gap is counted, not decoded; it must not be
// reported as acknowledged capture loss. Only the hole itself is missing, and
// retransmitted overlaps and the FIN sequence number are not payload.
func TestAckedMissingCountsOnlyUncapturedRanges(t *testing.T) {
	const ci, si = 1000, 5000
	run := func(extra func(b *pcapBuilder)) dirReport {
		b := newPcap(65535)
		b.tcp(cliAddr, monAddr, ci, 0, tcpSYN, nil)
		b.tcp(monAddr, cliAddr, si, ci+1, tcpSYN|tcpACK, nil)
		b.tcp(cliAddr, monAddr, ci+1, si+1, tcpACK, []byte("a")) // [0,1)
		b.tcp(cliAddr, monAddr, ci+3, si+1, tcpACK, []byte("c")) // [2,3), [1,2) lost
		extra(b)
		rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		return rep.Connections[0].C2S
	}
	d := run(func(b *pcapBuilder) { b.tcp(monAddr, cliAddr, si+1, ci+4, tcpACK, nil) })
	if d.Reassembled != 1 || d.BytesAfterGap != 1 || len(d.Gaps) != 1 || d.Gaps[0] != (gap{1, 1}) || d.AckedNotCaptured != 1 {
		t.Fatalf("gap with captured tail: %+v", d)
	}
	// A retransmission of the captured tail and a FIN acknowledged by the peer
	// add no missing payload.
	d = run(func(b *pcapBuilder) {
		b.tcp(cliAddr, monAddr, ci+3, si+1, tcpACK, []byte("c"))
		b.tcp(cliAddr, monAddr, ci+4, si+1, tcpACK|tcpFIN, nil)
		b.tcp(monAddr, cliAddr, si+1, ci+5, tcpACK, nil)
	})
	if d.AckedNotCaptured != 1 {
		t.Fatalf("retransmission or FIN counted as lost: %+v", d)
	}
}

func TestCRCSessionOutcome(t *testing.T) {
	const incomplete = "authenticated; no SERVER_IDENT decoded"
	const resumed = "session resumed (SESSION_RECONNECT_OK)"
	for _, tc := range []struct {
		name        string
		reply       transport.Tag
		messageFrom string
		want        string
	}{
		{"request only", 0, "", incomplete},
		{"retry", transport.SessionRetry, "", incomplete},
		{"global retry", transport.SessionRetryGlobal, "", incomplete},
		{"reset", transport.SessionReset, "", incomplete},
		{"resumed", transport.SessionReconnectOK, "", resumed},
		{"server message", transport.SessionReconnectOK, "server", resumed + "; messages decoded"},
		{"client message", transport.SessionReconnectOK, "client", resumed + "; messages decoded"},
		{"initial", transport.ServerIdent, "", "session established (SERVER_IDENT)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rep := crcSessionReport(t, tc.reply, tc.messageFrom)
			c := rep.Connections[0]
			if c.ConMode != "crc" || c.MsgrOutcome != tc.want {
				t.Fatalf("mode %q outcome %q, want crc %q", c.ConMode, c.MsgrOutcome, tc.want)
			}
			var out strings.Builder
			printSummary(&out, rep)
			if !strings.Contains(out.String(), `outcome="`+tc.want+`"`) {
				t.Fatal(out.String())
			}
		})
	}
}

func crcSessionReport(t *testing.T, reply transport.Tag, messageFrom string) *report {
	t.Helper()
	var client, server bytes.Buffer
	client.Write(banner())
	server.Write(banner())
	cw, sw := transport.NewWriter(&client, 0), transport.NewWriter(&server, 0)
	frame(t, cw, transport.Hello, []byte{8, 0})
	frame(t, sw, transport.Hello, []byte{2, 0})
	frame(t, cw, transport.AuthRequest, make([]byte, 12))
	var done wire.Encoder
	done.U64(42)
	done.U32(modeCRC)
	done.Bytes(nil)
	frame(t, sw, transport.AuthDone, done.Data)
	request := transport.SessionReconnect
	if reply == transport.ServerIdent {
		request = transport.ClientIdent
	}
	frame(t, cw, request, make([]byte, 32))
	if reply != 0 {
		frame(t, sw, reply, make([]byte, 8))
	}
	if messageFrom != "" {
		writer := sw
		if messageFrom == "client" {
			writer = cw
		}
		if err := writer.Write(transport.MessageFrame(message.Message{Sequence: 1, Type: 1, Version: 1})); err != nil {
			t.Fatal(err)
		}
	}
	b := newPcap(65535)
	conversation(b, cliAddr, monAddr, client.Bytes(), server.Bytes(), 64, false)
	rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	rep.Capture = &coverage{Source: "synthetic"}
	return rep
}

func TestTraceCorrelation(t *testing.T) {
	now := time.Unix(100, 0)
	server := monAddr.String()
	rep := report{Connections: []connReport{
		{ID: 1, First: now.Add(2 * time.Second), Client: cliAddr.String(), Server: server},
		{ID: 2, First: now.Add(-2 * time.Second), Server: server},
		{ID: 3, First: now, Server: server},
	}}
	tr := traceFile{
		Connections: []traceConn{
			{Phase: "wrong peer", Local: cliAddr.String(), Remote: "10.0.0.3:3300"},
			{Phase: "connected", Local: "[::ffff:10.0.0.1]:40000", Remote: server},
			{Phase: "duplicate", Local: cliAddr.String(), Remote: server},
			{Phase: "unavailable", Target: server, DialError: "refused", DialStart: now, DialEnd: now},
		},
		Commands: []traceCommand{{Phase: "connected", Prefix: "status"}},
	}
	correlate(&rep, &tr)
	for i, want := range []string{"", "unavailable (failed dial)", "connected"} {
		if rep.Connections[i].Phase != want {
			t.Errorf("connection %d: got %q, want %q", i, rep.Connections[i].Phase, want)
		}
	}
	if len(rep.Unmatched) != 2 || rep.Unmatched[0].Phase != "wrong peer" || rep.Unmatched[1].Phase != "duplicate" ||
		len(rep.Commands) != 1 || rep.Commands[0].Prefix != "status" {
		t.Fatalf("unmatched %v commands %v", rep.Unmatched, rep.Commands)
	}
}

func TestAuthenticationRetry(t *testing.T) {
	var client, server bytes.Buffer
	client.Write(banner())
	server.Write(banner())
	cw, sw := transport.NewWriter(&client, 0), transport.NewWriter(&server, 0)
	frame(t, cw, transport.Hello, []byte{8, 0})
	frame(t, sw, transport.Hello, []byte{2, 0})
	frame(t, cw, transport.AuthRequest, make([]byte, 12))
	frame(t, sw, transport.AuthBadMethod, make([]byte, 16))
	read := func() connReport {
		t.Helper()
		b := newPcap(65535)
		conversation(b, cliAddr, monAddr, client.Bytes(), server.Bytes(), 64, true)
		rep, err := analyze("synthetic", &b.buf, analysisOptions{ServerPorts: []uint16{3300}, MaxBytes: 1 << 20, FrameLimit: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		return rep.Connections[0]
	}
	if got := read().MsgrOutcome; got != "authentication refused (AUTH_BAD_METHOD)" {
		t.Fatal(got)
	}
	frame(t, cw, transport.AuthRequest, []byte{2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	frame(t, sw, transport.AuthReplyMore, []byte("challenge"))
	frame(t, cw, transport.AuthRequestMore, []byte("reply"))
	var done wire.Encoder
	done.U64(42)
	done.U32(modeSecure)
	done.Bytes(nil)
	frame(t, sw, transport.AuthDone, done.Data)
	client.WriteString("opaque")
	got := read()
	if got.MsgrOutcome != "authenticated; post-auth secure traffic opaque" || len(got.S2C.Msgr.Frames) != 4 ||
		len(got.C2S.Msgr.Frames) != 4 || got.C2S.Msgr.OpaqueBytes != 6 {
		t.Fatalf("outcome %q, client %+v, server %+v", got.MsgrOutcome, got.C2S.Msgr, got.S2C.Msgr)
	}
}
