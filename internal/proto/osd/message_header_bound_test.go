package osd

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	// WRITEFULL makes the v6 request larger than its v8 reply budget.
	prototest.CheckFrameLimit(t, "daemon MOSDOp v6 with v8 reply", func(limit uint32) (message.Message, error) {
		r := oracleRequest()
		const size = 4096
		r.Operations = []Operation{{Code: ceph.OSDOpWriteFull, Length: size, Data: make([]byte, size)}}
		return EncodeObjecterRequest(r, oracleFeatures|featureNewOSDReply, limit)
	})
	// A long cursor makes the request larger than the minimum reply
	// budget, so only the request frame can cause the refusal.
	prototest.CheckFrameLimit(t, "SCRUBLS v6", func(limit uint32) (message.Message, error) {
		return EncodeScrubListRequest(ScrubListRequest{
			ClientInc: 1, MapEpoch: 11, PG: PG{Pool: 7, Seed: 3},
			StartAfter: cephosd.ScrubObject{Name: strings.Repeat("x", 256)},
			MaxReturn:  1, MaxOutputBytes: MinPGListBytes,
		}, oracleFeatures, limit)
	})
	delta := cephosd.Span{Seconds: 1}
	prototest.CheckFrameLimit(t, "MOSDPing", func(limit uint32) (message.Message, error) {
		return EncodeOSDPing(cephosd.OSDPing{Op: 1, Padding: 2000}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDPing with delta_ub", func(limit uint32) (message.Message, error) {
		return EncodeOSDPing(cephosd.OSDPing{Op: 1, DeltaUB: &delta}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDAlive", func(limit uint32) (message.Message, error) { return EncodeOSDAlive(cephosd.OSDAlive{Want: 3}, limit) })
	prototest.CheckFrameLimit(t, "MOSDFailure", func(limit uint32) (message.Message, error) {
		return EncodeOSDFailure(cephosd.OSDFailure{TargetOSD: 1, Epoch: 2}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDMarkMeDown", func(limit uint32) (message.Message, error) {
		return EncodeOSDMarkMeDown(cephosd.OSDMarkMeDown{TargetOSD: 1, Epoch: 2}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDMarkMeDead", func(limit uint32) (message.Message, error) {
		return EncodeOSDMarkMeDead(cephosd.OSDMarkMeDead{TargetOSD: 1, Epoch: 2}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDFull", func(limit uint32) (message.Message, error) { return EncodeOSDFull(cephosd.OSDFull{MapEpoch: 2}, limit) })
	prototest.CheckFrameLimit(t, "MOSDBeacon", func(limit uint32) (message.Message, error) {
		return EncodeOSDBeacon(cephosd.OSDBeacon{PGs: make([]ceph.PGID, 64)}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDPGTemp", func(limit uint32) (message.Message, error) {
		return EncodeOSDPGTemp(cephosd.OSDPGTemp{MapEpoch: 2}, limit)
	})
	prototest.CheckFrameLimit(t, "MOSDPGCreated", func(limit uint32) (message.Message, error) { return EncodeOSDPGCreated(cephosd.OSDPGCreated{}, limit) })
	prototest.CheckFrameLimit(t, "MOSDPGReadyToMerge", func(limit uint32) (message.Message, error) {
		return EncodeOSDPGReadyToMerge(cephosd.OSDPGReadyToMerge{Ready: true}, limit)
	})
	prototest.CheckFrameLimit(t, "MMonGetPurgedSnaps", func(limit uint32) (message.Message, error) {
		return EncodeMonGetPurgedSnaps(cephosd.MonGetPurgedSnaps{Start: 1, Last: 9}, limit)
	})
}
