package messenger

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The continuation frames have no role discriminator. Replay the pinned
// FrameAssembler vectors with MDS policy, including a changed cookie that
// must keep the queued send through the next identification.
//
//spec:vector MDS daemon peer and client sessions
func TestMDSContinuationTranscript(t *testing.T) {
	frames := monRoleNativeFrames(t)
	check := func(name string, f transport.Frame) {
		t.Helper()
		var b bytes.Buffer
		if err := transport.NewWriter(&b, 1<<20).Write(f); err != nil {
			t.Fatal(err)
		}
		if hex.EncodeToString(b.Bytes()) != frames[name] {
			t.Fatalf("%s: %x", name, b.Bytes())
		}
	}
	cfg := LosslessConfig{Self: uint8(ceph.EntityTypeMDS), PeerType: uint8(ceph.EntityTypeMDS), Name: 7, Addresses: []ceph.Address{lowAddress}, Supported: testPeerFeatures, Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Policy: PeerNoReset, Dial: noDial, Authenticator: noAuthenticator}
	r, err := NewLossless(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	// The vector masks are layout inputs, independent of admission.
	r.config.Supported, r.config.Required = 0x3f01cfbffffdffff, 0x0401020002040000
	l := decisionLink(r, linkConnecting)
	l.clientCookie, l.serverCookie = 0x1111222233334444, 0x5555666677778888
	l.globalSeq, l.connectSeq, l.inSeq = 12, 3, 41
	l.outSeq = 19
	pending := &Outbound{link: l, generation: 1, done: make(chan struct{})}
	l.queue = []*Outbound{pending}
	request := l.reconnectFrameLocked()
	check("reconnect", request)
	rc, err := decodeReconnectRequest(wire.NewDecoder(request.Segments[0]))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Addresses = []ceph.Address{highAddress}
	remote, err := NewLossless(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(remote.Close)
	remote.mu.Lock()
	other := remote.newLinkLocked([]ceph.Address{lowAddress})
	remote.mu.Unlock()
	other.state, other.clientCookie = linkConnecting, 3
	_, a, err := remote.reconnect(rc, PeerAuth{})
	if err != nil {
		t.Fatal(err)
	}
	reset := transport.Frame{Tag: a.tag, Segments: [][]byte{a.payload}}
	check("reset_partial", reset)
	f, tr, err := l.answer(l.attempt, reset, &authenticatedChannel{})
	if err != nil || tr != nil || f.Tag != transport.ClientIdent || l.identity.Generation != 2 || l.inSeq != 0 || l.outSeq != 19 || l.connectSeq != 0 || l.serverCookie != 0 || l.clientCookie != 0x1111222233334444 || len(l.queue) != 1 || l.queue[0] != pending || signaledDone(pending.done) {
		t.Fatalf("partial reset: frame %v state %+v err %v", f.Tag, l.State(), err)
	}
}
