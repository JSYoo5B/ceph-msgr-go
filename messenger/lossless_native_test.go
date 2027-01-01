package messenger

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// TestLosslessFramesMatchNativeAssembly compares the frames of a lossless
// MON-peer session, as the connector and the acceptor build them, with the
// same frames assembled by native Ceph v20.2.4 FrameAssembler (rev1, data
// CRC) from frames_v2.h, byte for byte: CLIENT_IDENT and SESSION_RECONNECT
// of the connector, SERVER_IDENT with a session cookie and RECONNECT_OK of
// the acceptor, and the acceptor's answers to a SESSION_RECONNECT it does
// not resume (RETRY, RETRY_GLOBAL, WAIT, full and partial SESSION_RESET),
// each produced by the decision that sends it. The vectors are the "frames"
// set of internal/cephx/testdata/mon-role-native-provenance.json, whose
// producer hashes the cephx package test binds.
//
//spec:vector MON daemon role
func TestLosslessFramesMatchNativeAssembly(t *testing.T) {
	frames := monRoleNativeFrames(t)
	self := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
	peer := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3300")}
	const supported, required = 0x3f01cfbffffdffff, 0x0401020002040000
	const clientCookie, serverCookie = 0x1111222233334444, 0x5555666677778888
	r, err := NewLossless(LosslessConfig{Self: 1, PeerType: 1, Name: 7, Addresses: []ceph.Address{self}, Supported: testPeerFeatures,
		Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Dial: noDial, Authenticator: noAuthenticator})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	// The vectors use fixed masks (not the current MON-peer masks, which
	// NewLossless checks against the base requirement), so that they test
	// the frame layout only.
	r.config.Supported, r.config.Required = supported, required
	r.mu.Lock()
	l := r.newLinkLocked([]ceph.Address{peer})
	r.mu.Unlock()
	l.mu.Lock()
	l.clientCookie, l.globalSeq = clientCookie, 11
	clientIdent, err := l.clientIdentLocked()
	l.serverCookie, l.globalSeq, l.connectSeq, l.inSeq = serverCookie, 12, 3, 41
	reconnect := l.reconnectFrameLocked()
	l.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	a := &acceptor{
		policy: AcceptPolicy{ServerID: 7, Addresses: []ceph.Address{self}},
		peer:   AcceptedPeer{ServerGlobalSeq: 13},
		masks:  AcceptPeerFeatures{supported, required},
		claim:  &linkClaim{serverCookie: serverCookie},
	}
	got := map[string]transport.Frame{
		"client_ident": clientIdent,
		"reconnect":    reconnect,
		"server_ident": {Tag: transport.ServerIdent, Segments: [][]byte{a.serverIdentPayload()}},
	}

	// The acceptor's answers to SESSION_RECONNECT, from the decisions of
	// native handle_reconnect (see TestLosslessDecisions).
	low := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3301")}
	high := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3301")}
	for name, c := range map[string]struct {
		state           linkState
		cc, sc, cs, pgs uint64
		rc              reconnectRequest
	}{
		"retry":         {linkReady, 1, 2, 4, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}},
		"retry_global":  {linkReady, 1, 2, 1, 17, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}},
		"wait":          {linkConnecting, 1, 2, 2, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}},
		"reset_full":    {linkReady, 1, 2, 1, 5, reconnectRequest{clientCookie: 3, globalSeq: 6, connectSeq: 2}},
		"reset_partial": {linkReady, 1, 0, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}},
		"reconnect_ok":  {linkStandby, 1, 2, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}},
	} {
		reg, err := NewLossless(LosslessConfig{Self: 1, PeerType: 1, Addresses: []ceph.Address{low}, Supported: testPeerFeatures,
			Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Dial: noDial, Authenticator: noAuthenticator})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(reg.Close)
		reg.mu.Lock()
		link := reg.newLinkLocked([]ceph.Address{high})
		reg.mu.Unlock()
		link.state, link.clientCookie, link.serverCookie, link.connectSeq, link.peerGlobalSeq = c.state, c.cc, c.sc, c.cs, c.pgs
		link.identity.Generation, link.established, link.inSeq = 1, true, 41
		c.rc.addresses = []ceph.Address{high}
		claim, answer, err := reg.reconnect(c.rc, PeerAuth{})
		if err != nil {
			t.Fatal(name, err)
		}
		if claim != nil {
			// A resumed session is answered with RECONNECT_OK and the
			// last message sequence received.
			answer = answerFrame{transport.SessionReconnectOK, u64Payload(claim.inSeq)}
		}
		got[name] = transport.Frame{Tag: answer.tag, Segments: [][]byte{answer.payload}}
	}
	if len(got) != len(frames) {
		t.Fatalf("%d frames, %d native vectors", len(got), len(frames))
	}
	for name, frame := range got {
		var out bytes.Buffer
		if err := transport.NewWriter(&out, 1<<20).Write(frame); err != nil {
			t.Fatal(name, err)
		}
		native, err := hex.DecodeString(frames[name])
		if err != nil || !bytes.Equal(out.Bytes(), native) {
			t.Errorf("%s: Go %x, native %x", name, out.Bytes(), native)
		}
	}
}

// monRoleNativeFrames returns the "frames" set of
// internal/cephx/testdata/mon-role-native-provenance.json.
func monRoleNativeFrames(t *testing.T) map[string]string {
	t.Helper()
	var proof struct {
		Fixtures struct {
			Frames map[string]string `json:"frames"`
		} `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "internal", "cephx", "testdata", "mon-role-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil || len(proof.Fixtures.Frames) != 9 {
		t.Fatal("native MON-role frames", err)
	}
	return proof.Fixtures.Frames
}
