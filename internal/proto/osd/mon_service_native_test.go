package osd_test

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// TestMonServiceOSDControlMatchesNative runs the accepting MON's codecs for
// the OSD control messages over the native vectors of
// testdata/osd-role-native-provenance.json (see osdRoleVectors): each
// OSD-to-MON request a MON decodes is written back by the OSD-role encoder,
// and each MON-to-OSD message a MON encodes is read by the OSD-role decoder,
// both reproducing the native bytes.
func TestMonServiceOSDControlMatchesNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	m := func(name string) message.Message { return osdRoleMessage(t, vectors, name) }
	prototest.NativeRoundTrip(t, "boot", m("boot"), true, osd.DecodeOSDBoot, osd.EncodeOSDBoot)
	prototest.NativeRoundTrip(t, "alive", m("alive"), true, osd.DecodeOSDAlive, osd.EncodeOSDAlive)
	for _, name := range []string{"failure", "failure-alive"} {
		prototest.NativeRoundTrip(t, name, m(name), true, osd.DecodeOSDFailure, osd.EncodeOSDFailure)
	}
	prototest.NativeRoundTrip(t, "full", m("full"), true, osd.DecodeOSDFull, osd.EncodeOSDFull)
	prototest.NativeRoundTrip(t, "mark-me-dead", m("mark-me-dead"), true, osd.DecodeOSDMarkMeDead, osd.EncodeOSDMarkMeDead)
	prototest.NativeRoundTrip(t, "pg-created", m("pg-created"), true, osd.DecodeOSDPGCreated, osd.EncodeOSDPGCreated)
	prototest.NativeRoundTrip(t, "pg-ready-to-merge", m("pg-ready-to-merge"), true, osd.DecodeOSDPGReadyToMerge, osd.EncodeOSDPGReadyToMerge)
	prototest.NativeRoundTrip(t, "get-purged-snaps", m("get-purged-snaps"), true, osd.DecodeMonGetPurgedSnaps, osd.EncodeMonGetPurgedSnaps)
	prototest.NativeRoundTrip(t, "purged-snaps-reply", m("purged-snaps-reply"), false, osd.DecodeMonGetPurgedSnapsReply, osd.EncodeMonGetPurgedSnapsReply)
	prototest.NativeRoundTrip(t, "pg-create2", m("pg-create2"), false, osd.DecodeOSDPGCreate2, osd.EncodeOSDPGCreate2)
}
