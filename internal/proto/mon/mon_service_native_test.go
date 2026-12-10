package mon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// TestMonServicePingMatchesNative reads the native MPing request of
// testdata/mon-ping-native-provenance.json (see
// TestPingNativeSourceProducerVectors) and writes each native reply payload
// as the MON's MPing answer.
func TestMonServicePingMatchesNative(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "mon-ping-native-provenance.json"))
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Fixtures map[string]struct {
			Front  string `json:"front_hex"`
			Header struct {
				Type    uint16 `json:"type"`
				Version uint16 `json:"version"`
				Compat  uint16 `json:"compat"`
			} `json:"native_header"`
			Decoded struct {
				Raw string `json:"raw_hex"`
			} `json:"decoded_ping"`
		} `json:"fixtures"`
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	unhexed := func(s string) []byte {
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	request := proof.Fixtures["mon-ping-native-request"]
	m := message.Message{Type: request.Header.Type, Version: request.Header.Version, CompatVersion: request.Header.Compat,
		Front: unhexed(request.Front)}
	if err := DecodeMonPingRequest(m, uint32(m.FrameSize())); err != nil {
		t.Fatal("native MPing request", err)
	}
	if err := DecodeMonPingRequest(m, uint32(m.FrameSize())-1); err == nil {
		t.Fatal("MPing request decoded above its frame limit")
	}
	for _, name := range []string{"mon-ping-native-reply-empty", "mon-ping-native-reply-json", "mon-ping-native-reply-binary"} {
		v := proof.Fixtures[name]
		front := unhexed(v.Front)
		got, err := EncodeMonPingReply(unhexed(v.Decoded.Raw), uint32(41+len(front)))
		if err != nil || got.Type != v.Header.Type || got.Version != v.Header.Version || got.CompatVersion != v.Header.Compat ||
			!bytes.Equal(got.Front, front) {
			t.Errorf("%s: %d %d/%d %x (%v), native %+v %x", name, got.Type, got.Version, got.CompatVersion, got.Front, err, v.Header, front)
		}
		if _, err := EncodeMonPingReply(unhexed(v.Decoded.Raw), uint32(40+len(front))); err == nil {
			t.Errorf("%s: encoded above its frame limit", name)
		}
	}
}
