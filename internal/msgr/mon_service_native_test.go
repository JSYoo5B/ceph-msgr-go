package msgr

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"os"
	"path/filepath"
	"testing"
)

// monNativeRoundTrip reads the native vector m with dec and writes the
// decoded value back with enc, which must reproduce the native envelope and
// front. The MON-role side (dec when monDecodes, enc otherwise) must work
// exactly at the frame limit and refuse one byte below it.
func monNativeRoundTrip[T any](t *testing.T, name string, m message.Message, monDecodes bool, dec func(message.Message, uint32) (T, error),
	enc func(T, uint32) (message.Message, error)) {
	t.Helper()
	limit := uint32(m.FrameSize())
	v, err := dec(m, limit+1)
	if err != nil {
		t.Errorf("%s: %v", name, err)
		return
	}
	if monDecodes {
		if _, err := dec(m, limit); err != nil {
			t.Errorf("%s: refused at its frame limit: %v", name, err)
		}
		if _, err := dec(m, limit-1); err == nil {
			t.Errorf("%s: decoded above its frame limit", name)
		}
	} else if _, err := enc(v, limit-1); err == nil {
		t.Errorf("%s: encoded above its frame limit", name)
	}
	got, err := enc(v, limit)
	if err != nil {
		t.Errorf("%s: re-encode: %v", name, err)
		return
	}
	if got.Type != m.Type || got.Version != m.Version || got.CompatVersion != m.CompatVersion || !bytes.Equal(got.Front, m.Front) {
		t.Errorf("%s: %d %d/%d %x, native %d %d/%d %x", name, got.Type, got.Version, got.CompatVersion, got.Front,
			m.Type, m.Version, m.CompatVersion, m.Front)
	}
}

// TestMonServiceOSDControlMatchesNative runs the accepting MON's codecs for
// the OSD control messages over the native vectors of
// testdata/osd-role-native-provenance.json (see osdRoleVectors): each
// OSD-to-MON request a MON decodes is written back by the OSD-role encoder,
// and each MON-to-OSD message a MON encodes is read by the OSD-role decoder,
// both reproducing the native bytes.
func TestMonServiceOSDControlMatchesNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	m := func(name string) message.Message { return osdRoleMessage(t, vectors, name) }
	monNativeRoundTrip(t, "boot", m("boot"), true, DecodeOSDBoot, EncodeOSDBoot)
	monNativeRoundTrip(t, "alive", m("alive"), true, DecodeOSDAlive, EncodeOSDAlive)
	for _, name := range []string{"failure", "failure-alive"} {
		monNativeRoundTrip(t, name, m(name), true, DecodeOSDFailure, EncodeOSDFailure)
	}
	monNativeRoundTrip(t, "full", m("full"), true, DecodeOSDFull, EncodeOSDFull)
	monNativeRoundTrip(t, "mark-me-dead", m("mark-me-dead"), true, DecodeOSDMarkMeDead, EncodeOSDMarkMeDead)
	monNativeRoundTrip(t, "pg-created", m("pg-created"), true, DecodeOSDPGCreated, EncodeOSDPGCreated)
	monNativeRoundTrip(t, "pg-ready-to-merge", m("pg-ready-to-merge"), true, DecodeOSDPGReadyToMerge, EncodeOSDPGReadyToMerge)
	monNativeRoundTrip(t, "get-purged-snaps", m("get-purged-snaps"), true, DecodeMonGetPurgedSnaps, EncodeMonGetPurgedSnaps)
	monNativeRoundTrip(t, "purged-snaps-reply", m("purged-snaps-reply"), false, DecodeMonGetPurgedSnapsReply, EncodeMonGetPurgedSnapsReply)
	monNativeRoundTrip(t, "pg-create2", m("pg-create2"), false, DecodeOSDPGCreate2, EncodeOSDPGCreate2)
}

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
