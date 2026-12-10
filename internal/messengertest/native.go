package messengertest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// testdata is internal/cephx/testdata, wherever the test runs.
func testdata() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "cephx", "testdata")
}

// NativeFrames returns the "frames" set of
// internal/cephx/testdata/mgr-acceptor-native-provenance.json: the eight
// acceptor control frames and the WAIT frame, each assembled by native Ceph
// v20.2.4 in CRC mode.
func NativeFrames(t testing.TB) map[string]string {
	t.Helper()
	var proof struct {
		Fixtures struct {
			Frames map[string]string `json:"frames"`
		} `json:"fixtures"`
	}
	raw, err := os.ReadFile(filepath.Join(testdata(), "mgr-acceptor-native-provenance.json"))
	if err != nil || json.Unmarshal(raw, &proof) != nil || len(proof.Fixtures.Frames) != 9 {
		t.Fatal("native frames", err)
	}
	return proof.Fixtures.Frames
}

// NativeWaitFrame returns the WAIT frame that native Ceph v20.2.4 assembles
// with WaitFrame::Encode() (rev1, data CRC; the "wait" vector of the
// provenance file above), as the Go CRC-mode reader decodes it. An accepting
// ProtocolV2 sends exactly this frame to ask a client to wait
// (src/msg/async/ProtocolV2.cc). The Go writer must assemble the decoded
// frame back into the native bytes, so a CRC-mode synthetic peer that writes
// it puts the native WAIT bytes on the wire; a secure-mode peer seals the
// same tag and payload.
func NativeWaitFrame(t testing.TB) transport.Frame {
	t.Helper()
	native, err := hex.DecodeString(NativeFrames(t)["wait"])
	if err != nil || len(native) == 0 {
		t.Fatal("native wait frame", err)
	}
	r := bytes.NewReader(native)
	f, err := transport.NewReader(r, 1<<20).Read()
	if err != nil || r.Len() != 0 || f.Tag != transport.Wait || len(f.Segments) != 1 || len(f.Segments[0]) != 0 {
		t.Fatalf("native wait frame decoded as %+v, %d trailing bytes: %v", f, r.Len(), err)
	}
	var out bytes.Buffer
	if err := transport.NewWriter(&out, 1<<20).Write(f); err != nil || !bytes.Equal(out.Bytes(), native) {
		t.Fatalf("wait frame: Go %x, native %x: %v", out.Bytes(), native, err)
	}
	return f
}
