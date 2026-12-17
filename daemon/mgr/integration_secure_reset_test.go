package mgr

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// secureIdentListener is a test-only fault injection for a secure-mode Go
// MGR listener, the secure counterpart of the integration package's CRC
// statefulIdentListener: the first SERVER_IDENT written on any accepted
// connection is rewritten to claim a stateful session (lossy flag cleared,
// a nonzero cookie). SERVER_IDENT follows AUTH_SIGNATURE, so no signed
// transcript changes, but it is an encrypted frame. The wrapper therefore
// follows the handshake as the stock OSD's peer would see it: it decrypts
// the ticket of the peer's first AUTH_REQUEST with keys (the Go daemon's
// rotating MGR set) to learn the session key, decrypts the connection
// secret from the AUTH_DONE the acceptor writes, and then reads and
// rewrites the acceptor's secure frames with the acceptor's own transmit
// key and nonce sequence (secret[:16], secret[16:28];
// messenger acceptor.verifyTranscripts). The rewritten frame keeps
// its length, so the nonce sequence of every later frame is unchanged.
// Nothing here is logged.
type secureIdentListener struct {
	net.Listener
	keys      func(uint64) (cephx.Key, bool)
	cookie    uint64
	claimed   atomic.Bool
	rewritten atomic.Bool
}

func (l *secureIdentListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &secureIdentConn{Conn: conn, listener: l}, nil
}

type secureIdentConn struct {
	net.Conn
	listener *secureIdentListener

	mu         sync.Mutex
	inbound    []byte
	inBanner   bool
	sessionKey *cephx.Key

	pending     []byte
	outBanner   bool
	aead        cipher.AEAD
	nonce       [12]byte
	key         []byte
	passthrough bool
	err         error
}

const secureIdentBound = 1 << 20

func (c *secureIdentConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		if c.sessionKey == nil && c.err == nil {
			c.inbound = append(c.inbound, p[:n]...)
			if len(c.inbound) > secureIdentBound {
				c.err = errors.New("secure SERVER_IDENT rewrite: inbound bound exceeded before AUTH_REQUEST")
			} else {
				c.err = c.findSessionKey()
			}
		}
		c.mu.Unlock()
	}
	return n, err
}

// findSessionKey parses the peer's banner and plain frames up to its first
// AUTH_REQUEST and decrypts that authorizer's ticket.
func (c *secureIdentConn) findSessionKey() error {
	if !c.inBanner {
		if len(c.inbound) < 10 {
			return nil
		}
		n := 10 + int(binary.LittleEndian.Uint16(c.inbound[8:10]))
		if len(c.inbound) < n {
			return nil
		}
		c.inbound, c.inBanner = c.inbound[n:], true
	}
	for len(c.inbound) > 0 {
		input := bytes.NewReader(c.inbound)
		frame, err := transport.NewReader(input, secureIdentBound).Read()
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("secure SERVER_IDENT rewrite: inbound frame: %w", err)
		}
		c.inbound = c.inbound[len(c.inbound)-input.Len():]
		if frame.Tag != transport.AuthRequest {
			continue
		}
		key, err := authorizerSessionKey(frame.Segments[0], c.listener.keys)
		if err != nil {
			return err
		}
		c.sessionKey, c.inbound = &key, nil
		return nil
	}
	return nil
}

// authorizerSessionKey decodes AUTH_REQUEST (method, modes, CephX
// authorizer) and returns the session key of its ticket, decrypted with
// the rotating secret of the ticket's secret ID.
func authorizerSessionKey(payload []byte, keys func(uint64) (cephx.Key, bool)) (cephx.Key, error) {
	d := wire.NewDecoder(payload)
	d.U32() // method
	for n := d.Count(4, 32); n > 0; n-- {
		d.U32()
	}
	authorizer := wire.NewDecoder(d.Bytes())
	authorizer.U8()
	authorizer.U64()
	authorizer.U32()
	authorizer.U8()
	secretID := authorizer.U64()
	blob := authorizer.Bytes()
	if d.Err() != nil || authorizer.Err() != nil {
		return cephx.Key{}, errors.New("secure SERVER_IDENT rewrite: malformed AUTH_REQUEST")
	}
	ring, ok := keys(secretID)
	if !ok {
		return cephx.Key{}, fmt.Errorf("secure SERVER_IDENT rewrite: no rotating secret %d", secretID)
	}
	plain, err := ring.Open(0x30, blob)
	if err != nil {
		return cephx.Key{}, fmt.Errorf("secure SERVER_IDENT rewrite: ticket: %w", err)
	}
	t := wire.NewDecoder(plain)
	t.U8()
	t.U8()
	t.U32()
	t.Bytes()
	t.U64()
	t.U64()
	t.U32()
	t.U32()
	t.U32()
	t.U32()
	t.U8()
	t.U8()
	t.Bytes()
	t.U32()
	key := cephx.DecodeKey(t)
	if t.Done() != nil {
		return cephx.Key{}, errors.New("secure SERVER_IDENT rewrite: malformed ticket info")
	}
	return key, nil
}

func (c *secureIdentConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.passthrough {
		return c.Conn.Write(p)
	}
	if c.err != nil {
		return 0, c.err
	}
	if len(c.pending)+len(p) > secureIdentBound {
		c.err = errors.New("secure SERVER_IDENT rewrite exceeds its pending-byte bound")
		return 0, c.err
	}
	c.pending = append(c.pending, p...)
	if c.err = c.forward(); c.err != nil {
		return 0, c.err
	}
	return len(p), nil
}

// forward writes every complete banner or frame pending: plain frames up to
// AUTH_DONE, whose reply yields the connection secret, then secure frames,
// rewriting the listener's first SERVER_IDENT, and everything after a
// SERVER_IDENT unparsed.
func (c *secureIdentConn) forward() error {
	if !c.outBanner {
		if len(c.pending) < 10 {
			return nil
		}
		n := 10 + int(binary.LittleEndian.Uint16(c.pending[8:10]))
		if len(c.pending) < n {
			return nil
		}
		if err := transport.WriteFull(c.Conn, c.pending[:n]); err != nil {
			return err
		}
		c.pending, c.outBanner = c.pending[n:], true
	}
	for len(c.pending) > 0 && !c.passthrough {
		if c.aead == nil {
			input := bytes.NewReader(c.pending)
			frame, err := transport.NewReader(input, secureIdentBound).Read()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("secure SERVER_IDENT rewrite: %w", err)
			}
			consumed := len(c.pending) - input.Len()
			if frame.Tag == transport.AuthDone {
				if err := c.enableSecure(frame.Segments[0]); err != nil {
					return err
				}
			}
			if err := transport.WriteFull(c.Conn, c.pending[:consumed]); err != nil {
				return err
			}
			c.pending = c.pending[consumed:]
			continue
		}
		total, chunks, tag, ok, err := c.secureFrameShape()
		if err != nil || !ok {
			return err
		}
		out := c.pending[:total]
		if tag == transport.ServerIdent {
			c.passthrough = true
			if c.listener.claimed.CompareAndSwap(false, true) {
				if out, err = c.rewriteServerIdent(out); err != nil {
					return err
				}
				c.listener.rewritten.Store(true)
			}
		}
		if err := transport.WriteFull(c.Conn, out); err != nil {
			return err
		}
		c.pending = c.pending[total:]
		binary.LittleEndian.PutUint64(c.nonce[4:], binary.LittleEndian.Uint64(c.nonce[4:])+uint64(chunks))
	}
	if c.passthrough && len(c.pending) > 0 {
		if err := transport.WriteFull(c.Conn, c.pending); err != nil {
			return err
		}
		c.pending = nil
	}
	return nil
}

// enableSecure decrypts the connection secret of AUTH_DONE (global ID,
// mode, then the CephXAuthorizeReply sealed with the session key, version
// 2 with the secret) and installs the acceptor's transmit key and nonce.
func (c *secureIdentConn) enableSecure(payload []byte) error {
	if c.sessionKey == nil {
		return errors.New("secure SERVER_IDENT rewrite: AUTH_DONE before a decrypted AUTH_REQUEST")
	}
	d := wire.NewDecoder(payload)
	d.U64()
	d.U32()
	reply := wire.NewDecoder(d.Bytes())
	sealed := reply.Bytes()
	if d.Err() != nil || reply.Err() != nil {
		return errors.New("secure SERVER_IDENT rewrite: malformed AUTH_DONE")
	}
	plain, err := c.sessionKey.Open(0x12, sealed)
	if err != nil {
		return fmt.Errorf("secure SERVER_IDENT rewrite: authorizer reply: %w", err)
	}
	r := wire.NewDecoder(plain)
	version := r.U8()
	r.U64()
	secret := r.Bytes()
	if r.Err() != nil || version != 2 || len(secret) < 40 {
		return errors.New("secure SERVER_IDENT rewrite: no connection secret in AUTH_DONE")
	}
	block, err := aes.NewCipher(secret[:16])
	if err != nil {
		return err
	}
	if c.aead, err = cipher.NewGCM(block); err != nil {
		return err
	}
	c.key = bytes.Clone(secret[:16])
	copy(c.nonce[:], secret[16:28])
	return nil
}

// secureFrameShape reads the pending secure frame's preamble without
// consuming a nonce and returns its total length, its number of sealed
// chunks and its tag, or ok false while it is incomplete (transport.Reader
// readSecure: an 80-byte first chunk with the 32-byte preamble, the rest of
// segment 0 beyond 48 bytes, and the other segments with the epilogue).
func (c *secureIdentConn) secureFrameShape() (total, chunks int, tag transport.Tag, ok bool, err error) {
	if len(c.pending) < 96 {
		return 0, 0, 0, false, nil
	}
	first, err := c.aead.Open(nil, c.nonce[:], c.pending[:96], nil)
	if err != nil {
		return 0, 0, 0, false, fmt.Errorf("secure SERVER_IDENT rewrite: preamble: %w", err)
	}
	segments := int(first[1])
	if segments < 1 || segments > 4 {
		return 0, 0, 0, false, errors.New("secure SERVER_IDENT rewrite: segment count")
	}
	padded := func(n int) int { return (n + 15) &^ 15 }
	total, chunks = 96, 1
	if size := int(binary.LittleEndian.Uint32(first[2:])); size > 48 {
		total += padded(size-48) + 16
		chunks++
	}
	if segments > 1 {
		total += 32
		for i := 1; i < segments; i++ {
			total += padded(int(binary.LittleEndian.Uint32(first[2+6*i:])))
		}
		chunks++
	}
	if len(c.pending) < total {
		return 0, 0, 0, false, nil
	}
	return total, chunks, transport.Tag(first[0]), true, nil
}

// rewriteServerIdent decrypts one complete SERVER_IDENT at the current
// nonce, clears its lossy flag, sets the listener's cookie and encrypts it
// again at the same nonce.
func (c *secureIdentConn) rewriteServerIdent(frameBytes []byte) ([]byte, error) {
	r := transport.NewReader(bytes.NewReader(frameBytes), secureIdentBound)
	if err := r.EnableSecure(c.key, c.nonce[:]); err != nil {
		return nil, err
	}
	frame, err := r.Read()
	if err != nil || len(frame.Segments) != 1 || len(frame.Segments[0]) < 16 {
		return nil, fmt.Errorf("secure SERVER_IDENT rewrite: decode: %v", err)
	}
	seg := bytes.Clone(frame.Segments[0])
	binary.LittleEndian.PutUint64(seg[len(seg)-16:], 0) // flags: not CEPH_MSG_CONNECT_LOSSY
	binary.LittleEndian.PutUint64(seg[len(seg)-8:], c.listener.cookie)
	var out bytes.Buffer
	w := transport.NewWriter(&out, secureIdentBound)
	if err := w.EnableSecure(c.key, c.nonce[:]); err != nil {
		return nil, err
	}
	if err := w.Write(transport.Frame{Tag: frame.Tag, Segments: [][]byte{seg}, Alignment: frame.Alignment}); err != nil {
		return nil, err
	}
	if out.Len() != len(frameBytes) {
		return nil, fmt.Errorf("secure SERVER_IDENT rewrite changed the frame length %d -> %d", len(frameBytes), out.Len())
	}
	return out.Bytes(), nil
}

// secureSpecimenEvent is the part of a mgr-handshake-log event (control
// the MGR handshake log helpers) the specimen reads.
type secureSpecimenEvent struct {
	Line         int    `json:"line"`
	Time         string `json:"time"`
	Process      int    `json:"process"`
	Endpoint     int    `json:"endpoint"`
	Conn         string `json:"conn"`
	Kind         string `json:"kind"`
	Lossy        string `json:"lossy"`
	ServerCookie string `json:"server_cookie"`
	GID          string `json:"gid"`
	GlobalSeq    string `json:"global_seq"`
	Flags        string `json:"flags"`
	Cookie       string `json:"cookie"`
	PeerCookie   string `json:"peer_cookie"`
	Full         string `json:"full"`
}

func (e secureSpecimenEvent) String() string {
	return fmt.Sprintf("%s p%d %s %s l=%s gid=%s gs=%s flags=%s cookie=%s peer_cookie=%s full=%s", e.Time, e.Process, e.Conn, e.Kind, e.Lossy, e.GID, e.GlobalSeq, e.Flags, e.Cookie, e.PeerCookie, e.Full)
}

// osdHandshakeEvents reads osd.0's events for endpoint.
func osdHandshakeEvents(t *testing.T, ctx context.Context, controlDir, label, endpoint string) []secureSpecimenEvent {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-handshake-log", "mgr-handshake-log-completed", label, "osd", "0", endpoint); err != nil {
		t.Fatal("handshake log", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-handshake-log.json"))
	var receipt struct {
		Label    string                `json:"label"`
		Admitted bool                  `json:"admitted"`
		Events   []secureSpecimenEvent `json:"events"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || !receipt.Admitted {
		t.Fatal("handshake log receipt", label, err)
	}
	return receipt.Events
}

// secureSpecimenSteps is the integration package's specimenSteps on this
// package's events: within the one connection lifetime (process and
// pointer, from the stateful READY claimed to the next stop, connect or
// accept of the pointer) and from cut on, fault_reconnect, SESSION_RECONNECT
// with the claimed server cookie and no client cookie, a decoded
// SESSION_RESET full=1, reset_session, the fresh CLIENT_IDENT with
// clientSeq, SERVER_IDENT from gid with serverSeq, lossy and without a
// cookie, and READY lossy.
func secureSpecimenSteps(events []secureSpecimenEvent, claimed secureSpecimenEvent, cut time.Time, clientSeq, serverSeq string, gid uint64) (int, []secureSpecimenEvent) {
	at := slices.IndexFunc(events, func(e secureSpecimenEvent) bool { return e.Line == claimed.Line && e.Kind == "ready" })
	if at < 0 || events[at].Lossy != "0" || events[at].ServerCookie == "0" {
		return 0, nil
	}
	serverCookie := events[at].ServerCookie
	var sequence []secureSpecimenEvent
	for _, e := range events[at+1:] {
		if e.Process != claimed.Process || e.Conn != claimed.Conn {
			continue
		}
		if e.Kind == "stop" || e.Kind == "connect" || e.Kind == "accept" {
			break
		}
		when, err := time.Parse("2006-01-02T15:04:05.999999-0700", e.Time)
		if err == nil && !when.Before(cut) && e.Kind != "message_write_attempt" {
			sequence = append(sequence, e)
		}
	}
	want := []func(secureSpecimenEvent) bool{
		func(e secureSpecimenEvent) bool { return e.Kind == "fault_reconnect" },
		func(e secureSpecimenEvent) bool {
			return e.Kind == "reconnect_sent" && e.PeerCookie == serverCookie && e.Cookie == "0"
		},
		func(e secureSpecimenEvent) bool { return e.Kind == "reset_received" && e.Full == "1" },
		func(e secureSpecimenEvent) bool { return e.Kind == "reset_session" },
		func(e secureSpecimenEvent) bool { return e.Kind == "client_ident_sent" && e.GlobalSeq == clientSeq },
		func(e secureSpecimenEvent) bool {
			return e.Kind == "server_ident_received" && e.GID == fmt.Sprint(gid) && e.Flags == "1" && e.Cookie == "0" && e.GlobalSeq == serverSeq
		},
		func(e secureSpecimenEvent) bool { return e.Kind == "ready" && e.Lossy == "1" },
	}
	step := 0
	for _, e := range sequence {
		if step < len(want) && want[step](e) {
			step++
		}
	}
	return step, sequence
}

// TestCephMgrSecureResetSpecimenIntegration is the reset specimen of
// TestCephMgrPeerResetIntegration in secure mode: a stock OSD decodes
// a SESSION_RESET that the Go MGR acceptor writes in a secure frame. The
// stock MGRs stop, a Go Daemon (scoped mgr.<id> principal) becomes the
// active MGR, and secureIdentListener rewrites the first SERVER_IDENT it
// writes, so osd.0 holds a stateful session with a nonzero server cookie.
// Closing that session must make the same osd.0 connection lifetime log, in
// its own debug_ms 5 log read by the fixture control mgr-handshake-log,
// fault_reconnect, a SESSION_RECONNECT carrying that cookie, a decoded
// SESSION_RESET full=1 (written by the Go acceptor, messenger
// Accept), reset_session, and a fresh CLIENT_IDENT and SERVER_IDENT, after
// which the Go listener admits the session again, in secure mode. The stock
// MGRs are restored afterwards.
//
// The CRC specimen stays in TestCephMgrPeerResetIntegration, beside the
// stock cells it is the observer control for. This one lives in this
// package because the rewrite needs the Go daemon's rotating MGR secrets,
// which no exported API returns.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
// (handle_server_ident adopts the lossy bit; start_session_connect,
// handle_session_reset, reset_session).
//
//spec:live MGR acceptor
//scenario:row mgr-daemon.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrsecureresetspecimen key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:row mgr-daemon.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrsecureresetspecimen key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated stops the stock MGRs so that a Go MGR daemon becomes active; restarts them
func TestCephMgrSecureResetSpecimenIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if _, admitted := wipeDump(t, ctx, controlDir, "secure-specimen-admission"); !admitted {
		t.Skip("stopping the stock MGRs requires this test alone with fixture capability mgr-daemon-control")
	}
	base := controltest.NativeOptions(t)
	if connect.Mode(base.ConnectionMode) != messenger.SecureMode {
		t.Fatal("this specimen rewrites a secure frame; the CRC specimen is TestCephMgrPeerResetIntegration's")
	}
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	wipeCommand(t, ctx, admin, map[string]any{"prefix": "config set", "who": "osd.0", "name": "debug_ms", "value": "5/5"})
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		wipeCommand(t, cleanup, admin, map[string]any{"prefix": "config rm", "who": "osd.0", "name": "debug_ms"})
	}()
	ttl := principalRunningTTL(t, ctx, admin)

	name := fmt.Sprintf("gosrst%d", time.Now().UnixNano()%1_000_000)
	entity := "mgr." + name
	var created []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(wipeCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile mgr", "osd", "allow *", "mds", "allow *"}, "format": "json"}), &created); err != nil || len(created) != 1 {
		t.Fatal("scoped MGR credential", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		wipeCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	key, err := ceph.ParseKey(created[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	var localMu sync.Mutex
	var local netip.Addr
	daemon, err := Dial(ctx, Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			conn, err := base.DialContext(ctx, network, endpoint)
			if err == nil {
				if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
					localMu.Lock()
					local = tcp.AddrPort().Addr().Unmap()
					localMu.Unlock()
				}
			}
			return conn, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(daemon)
	gid := daemon.Identity().GlobalID
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating MGR secrets", err)
	}
	bound, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	var cookie, nonce [8]byte
	if _, err := rand.Read(cookie[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	rewrite := &secureIdentListener{Listener: bound, keys: func(id uint64) (cephx.Key, bool) { return daemon.core.RotatingKey(id) }, cookie: binary.LittleEndian.Uint64(cookie[:]) | 1}
	localMu.Lock()
	host := local
	localMu.Unlock()
	advertised := []ceph.Address{{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: netip.AddrPortFrom(host, uint16(bound.Addr().(*net.TCPAddr).Port))}}
	listener, err := daemon.Listen(presence.ListenerOptions{
		Listener: rewrite, Addresses: advertised, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 5 * time.Second,
		Authorize: func(_ context.Context, id presence.PeerIdentity) error {
			if id.Entity != "osd.0" {
				return errors.New("only osd.0 is expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(listener)

	// Become the active MGR.
	var beaconMu sync.Mutex
	beacon := Beacon{Metadata: map[string]string{"gotest": "standby"}}
	stopBeacons, beaconsDone := make(chan struct{}), make(chan struct{})
	var beaconErr error
	go func() {
		defer close(beaconsDone)
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			beaconMu.Lock()
			current := beacon
			beaconMu.Unlock()
			send, stop := context.WithTimeout(context.Background(), 20*time.Second)
			monitor, err := daemon.Monitor(send)
			if err == nil {
				err = monitor.SendBeacon(send, current)
			}
			stop()
			if err != nil {
				beaconMu.Lock()
				beaconErr = err
				beaconMu.Unlock()
				return
			}
			select {
			case <-stopBeacons:
				return
			case <-tick.C:
			}
		}
	}()
	beaconsStopped := false
	endBeacons := func() error {
		if !beaconsStopped {
			beaconsStopped = true
			close(stopBeacons)
		}
		<-beaconsDone
		beaconMu.Lock()
		defer beaconMu.Unlock()
		return beaconErr
	}
	defer func() { _ = endBeacons() }()
	stock := wipeDumpUntil(t, ctx, controlDir, "secure-specimen-standby", func(d wipeMgrDump) bool {
		return d.Available && len(d.Standbys) == 2 && slices.ContainsFunc(d.Standbys, func(s struct {
			GID  uint64 `json:"gid"`
			Name string `json:"name"`
		}) bool {
			return s.GID == gid
		})
	})
	stockNames := []string{stock.ActiveName}
	for _, s := range stock.Standbys {
		if s.GID != gid {
			stockNames = append(stockNames, s.Name)
		}
	}
	restored := false
	defer func() {
		if restored {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for _, n := range stockNames {
			if err := testcluster.ControlDaemon(cleanup, controlDir, "start", "mgr", n); err != nil {
				t.Error("restart stock MGR", n, err)
			}
		}
	}()
	for _, n := range stockNames {
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", n); err != nil {
			t.Fatal("stop stock MGR", n, err)
		}
	}
	for _, n := range append(stockNames[1:], stockNames[0]) {
		wipeCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": n})
	}
	wipeDumpUntil(t, ctx, controlDir, "secure-specimen-selected", func(d wipeMgrDump) bool { return d.ActiveGID == gid })
	beaconMu.Lock()
	beacon = Beacon{Available: true, Addresses: advertised, Metadata: map[string]string{"gotest": "secure-reset-specimen"}}
	beaconMu.Unlock()
	active := wipeDumpUntil(t, ctx, controlDir, "secure-specimen-available", func(d wipeMgrDump) bool {
		return d.ActiveGID == gid && d.Available && len(d.ActiveAddrs.Addrvec) == 1 && d.ActiveAddrs.Addrvec[0].Nonce == advertised[0].Nonce
	})
	t.Logf("Go MGR %s/%d active at native epoch %d on %v/%d; stock %v stopped", entity, gid, active.Epoch, advertised[0].Endpoint, advertised[0].Nonce, stockNames)

	accept := func(label string) *presence.Peer {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, 90*time.Second)
		defer stop()
		peer, err := listener.Accept(wait)
		if err != nil {
			t.Fatalf("%s: no stock OSD session: %v (listener %+v)", label, err, listener.State())
		}
		if id := peer.Identity(); id.Entity != "osd.0" || id.MgrGlobalID != gid || id.ConnectionMode != messenger.SecureMode {
			t.Fatalf("%s: identity %+v", label, id)
		}
		go func() {
			for {
				if _, err := peer.Next(context.Background()); err != nil {
					return
				}
			}
		}()
		return peer
	}
	peer := accept("stateful-claim")
	if !rewrite.rewritten.Load() {
		t.Fatal("the first admitted session's SERVER_IDENT was not rewritten")
	}
	endpoint := fmt.Sprintf("%s/%d", advertised[0].Endpoint, advertised[0].Nonce)
	var claimed secureSpecimenEvent
	for attempt, deadline := 1, time.Now().Add(time.Minute); ; attempt++ {
		events := osdHandshakeEvents(t, ctx, controlDir, fmt.Sprintf("secure-specimen-claim-%d", attempt), endpoint)
		if i := slices.IndexFunc(events, func(e secureSpecimenEvent) bool { return e.Kind == "ready" && e.Lossy == "0" && e.ServerCookie != "0" }); i >= 0 {
			claimed = events[i]
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("osd.0 did not log a stateful READY session with the rewritten SERVER_IDENT:", events)
		}
		time.Sleep(time.Second)
	}
	t.Logf("osd.0 connection %s holds a stateful secure session: %v", claimed.Conn, claimed)
	cut := time.Now().Add(-time.Second)
	_ = peer.Close()

	resumed := accept("after-reset")
	id := resumed.Identity()
	if id.Generation <= peer.Identity().Generation {
		t.Fatalf("session after the reset: %+v", id)
	}
	t.Logf("Go listener admitted secure session %d after the reset: CLIENT_IDENT flags %d, cookie nonzero %v", id.Generation, id.PeerFlags, id.PeerCookie != 0)
	events := osdHandshakeEvents(t, ctx, controlDir, "secure-specimen-reset", endpoint)
	step, sequence := secureSpecimenSteps(events, claimed, cut, fmt.Sprint(id.PeerGlobalSeq), fmt.Sprint(id.Generation), gid)
	for _, e := range sequence {
		t.Logf("specimen osd.0 %v", e)
	}
	if step != 7 {
		t.Fatalf("osd.0 connection %s: secure reset specimen stopped at step %d of 7 within the claimed lifetime; no decoded SESSION_RESET full=1 in that order: %v", claimed.Conn, step, sequence)
	}
	t.Logf("secure reset specimen: osd.0 connection %s resumed with the claimed server cookie, decoded SESSION_RESET full=1 from the Go acceptor in a secure frame, reset its session and identified afresh", claimed.Conn)

	_ = resumed.Close()
	_ = listener.Close()
	if err := endBeacons(); err != nil {
		t.Fatal("beacon loop", err)
	}
	_ = daemon.Close()
	for _, n := range stockNames {
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", n); err != nil {
			t.Fatal("restart stock MGR", n, err)
		}
	}
	restored = true
	wipeCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": name})
	back := wipeDumpUntil(t, ctx, controlDir, "secure-specimen-restored", func(d wipeMgrDump) bool {
		return d.Available && d.ActiveGID != gid && slices.Contains(stockNames, d.ActiveName)
	})
	t.Logf("restored: stock %s/%d active at native epoch %d", back.ActiveName, back.ActiveGID, back.Epoch)
}

// secureStreamConn reads a fixed inbound stream and records what is written.
type secureStreamConn struct {
	in  io.Reader
	out *bytes.Buffer
}

func (c secureStreamConn) Read(p []byte) (int, error)       { return c.in.Read(p) }
func (c secureStreamConn) Write(p []byte) (int, error)      { return c.out.Write(p) }
func (c secureStreamConn) Close() error                     { return nil }
func (c secureStreamConn) LocalAddr() net.Addr              { return nil }
func (c secureStreamConn) RemoteAddr() net.Addr             { return nil }
func (c secureStreamConn) SetDeadline(time.Time) error      { return nil }
func (c secureStreamConn) SetReadDeadline(time.Time) error  { return nil }
func (c secureStreamConn) SetWriteDeadline(time.Time) error { return nil }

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
