package messenger

import (
	"bytes"
	"encoding/hex"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// TestAcceptFramesMatchNativeAssembly compares every control frame the
// acceptor writes, assembled by the Go CRC-mode msgr2.1 writer, with the
// same frame assembled by native Ceph v20.2.4 FrameAssembler (rev1, data
// CRC) from frames_v2.h, byte for byte. The vectors are the "frames" set of
// internal/cephx/testdata/mgr-acceptor-native-provenance.json, whose
// producer hashes the cephx package test binds. Secure-mode frames are
// covered by the frame codec's own tests, not here.
//
//spec:vector MGR acceptor
func TestAcceptFramesMatchNativeAssembly(t *testing.T) {
	frames := messengertest.NativeFrames(t)
	a := &acceptor{
		policy: AcceptPolicy{Self: 0x10, ServerID: 9001, Mode: SecureMode, Peers: map[uint8]AcceptPeerFeatures{4: {testMgrOSDFeatures, testMgrOSDRequiredFeatures}},
			Addresses: []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.10:6800")}}},
		socketPeer: ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.20:51234")},
		peer:       AcceptedPeer{ServerGlobalSeq: 1},
		masks:      AcceptPeerFeatures{testMgrOSDFeatures, testMgrOSDRequiredFeatures},
		verifier:   testVerifier{},
	}
	payload := []byte{1, 2, 3}
	for name, frame := range map[string]transport.Frame{
		"hello":                  {Tag: transport.Hello, Segments: [][]byte{a.helloPayload()}},
		"auth_reply_more":        {Tag: transport.AuthReplyMore, Segments: [][]byte{authReplyMorePayload(payload)}},
		"auth_done":              {Tag: transport.AuthDone, Segments: [][]byte{authDonePayload(4242, SecureMode, payload)}},
		"auth_bad_method":        {Tag: transport.AuthBadMethod, Segments: [][]byte{a.badMethodPayload(2, cephx.CodeEACCES)}},
		"ident_missing_features": {Tag: transport.IdentMissingFeatures, Segments: [][]byte{identMissingFeaturesPayload(1 << 21)}},
		"server_ident":           {Tag: transport.ServerIdent, Segments: [][]byte{a.serverIdentPayload()}},
		"session_reset":          {Tag: transport.SessionReset, Segments: [][]byte{sessionResetPayload()}},
		"compression_done":       {Tag: transport.CompressionDone, Segments: [][]byte{compressionDonePayload(CompressionNone)}},
	} {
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
