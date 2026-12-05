package session

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

// TestAcceptFramesMatchNativeAssembly compares every control frame the
// acceptor writes, assembled by the Go CRC-mode msgr2.1 writer, with the
// same frame assembled by native Ceph v20.2.4 FrameAssembler (rev1, data
// CRC) from frames_v2.h, byte for byte. The vectors are the "frames" set of
// internal/cephx/testdata/mgr-acceptor-native-provenance.json, whose
// producer hashes the cephx package test binds. Secure-mode frames are
// covered by the frame codec's own tests, not here.
func TestAcceptFramesMatchNativeAssembly(t *testing.T) {
	frames := nativeFrames(t)
	a := &acceptor{
		policy: AcceptPolicy{Self: 0x10, ServerID: 9001, Mode: SecureMode, Peers: map[uint8]AcceptPeerFeatures{4: {MgrOSDPeerFeatures, MgrOSDPeerRequiredFeatures}},
			Addresses: []msgr.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.10:6800")}}},
		socketPeer: msgr.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.20:51234")},
		peer:       AcceptedPeer{ServerGlobalSeq: 1},
		masks:      AcceptPeerFeatures{MgrOSDPeerFeatures, MgrOSDPeerRequiredFeatures},
	}
	payload := []byte{1, 2, 3}
	for name, frame := range map[string]msgr.Frame{
		"hello":                  {Tag: msgr.Hello, Segments: [][]byte{a.helloPayload()}},
		"auth_reply_more":        {Tag: msgr.AuthReplyMore, Segments: [][]byte{authReplyMorePayload(payload)}},
		"auth_done":              {Tag: msgr.AuthDone, Segments: [][]byte{authDonePayload(4242, SecureMode, payload)}},
		"auth_bad_method":        {Tag: msgr.AuthBadMethod, Segments: [][]byte{a.badMethodPayload(2, errnoEACCES)}},
		"ident_missing_features": {Tag: msgr.IdentMissingFeatures, Segments: [][]byte{identMissingFeaturesPayload(1 << 21)}},
		"server_ident":           {Tag: msgr.ServerIdent, Segments: [][]byte{a.serverIdentPayload()}},
		"session_reset":          {Tag: msgr.SessionReset, Segments: [][]byte{sessionResetPayload()}},
		"compression_done":       {Tag: msgr.CompressionDone, Segments: [][]byte{compressionDonePayload()}},
	} {
		var out bytes.Buffer
		if err := msgr.NewWriter(&out, 1<<20).Write(frame); err != nil {
			t.Fatal(name, err)
		}
		native, err := hex.DecodeString(frames[name])
		if err != nil || !bytes.Equal(out.Bytes(), native) {
			t.Errorf("%s: Go %x, native %x", name, out.Bytes(), native)
		}
	}
}

// nativeFrames returns the "frames" set of
// internal/cephx/testdata/mgr-acceptor-native-provenance.json: the eight
// acceptor control frames and the WAIT frame, each assembled by native Ceph
// v20.2.4 in CRC mode.
func nativeFrames(t *testing.T) map[string]string {
	t.Helper()
	var proof struct {
		Fixtures struct {
			Frames map[string]string `json:"frames"`
		} `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "cephx", "testdata", "mgr-acceptor-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil || len(proof.Fixtures.Frames) != 9 {
		t.Fatal("native frames", err)
	}
	return proof.Fixtures.Frames
}

// nativeWaitFrame returns the WAIT frame that native Ceph v20.2.4 assembles
// with WaitFrame::Encode() (rev1, data CRC; the "wait" vector of the
// provenance file above), as the Go CRC-mode reader decodes it. An accepting
// ProtocolV2 sends exactly this frame to ask a client to wait
// (src/msg/async/ProtocolV2.cc). The Go writer must assemble the decoded
// frame back into the native bytes, so a CRC-mode synthetic peer that writes
// it puts the native WAIT bytes on the wire; a secure-mode peer seals the
// same tag and payload.
func nativeWaitFrame(t *testing.T) msgr.Frame {
	t.Helper()
	native, err := hex.DecodeString(nativeFrames(t)["wait"])
	if err != nil || len(native) == 0 {
		t.Fatal("native wait frame", err)
	}
	r := bytes.NewReader(native)
	f, err := msgr.NewReader(r, 1<<20).Read()
	if err != nil || r.Len() != 0 || f.Tag != msgr.Wait || len(f.Segments) != 1 || len(f.Segments[0]) != 0 {
		t.Fatalf("native wait frame decoded as %+v, %d trailing bytes: %v", f, r.Len(), err)
	}
	var out bytes.Buffer
	if err := msgr.NewWriter(&out, 1<<20).Write(f); err != nil || !bytes.Equal(out.Bytes(), native) {
		t.Fatalf("wait frame: Go %x, native %x: %v", out.Bytes(), native, err)
	}
	return f
}
