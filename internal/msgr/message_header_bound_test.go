package msgr

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestBoundedEncodersCountTheMessageHeader encodes each bounded outbound
// message at the exact size of its frame (the 41-byte message header and
// every segment) and one byte under it: the first must be accepted
// unchanged, the second refused with wire.ErrLimit. An encoder that bounds
// only its segments accepts the second.
func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	delta := Span{Seconds: 1}
	rows := []struct {
		name   string
		encode func(limit uint32) (message.Message, error)
	}{
		{"MMgrCommandReply", func(limit uint32) (message.Message, error) {
			return CommandReplyFor(MgrCommandMessage, 7, -22, "bad request", make([]byte, 1024), limit)
		}},
		{"MCommandReply", func(limit uint32) (message.Message, error) {
			return CommandReplyFor(TellCommandMessage, 7, -22, "bad request", make([]byte, 1024), limit)
		}},
		{"MCommandReply without status or output", func(limit uint32) (message.Message, error) {
			return CommandReplyFor(TellCommandMessage, 0, 0, "", nil, limit)
		}},
		{"MMgrConfigure", func(limit uint32) (message.Message, error) {
			return EncodeMgrConfigure(MgrConfigureData{StatsPeriod: 5}, 0, limit)
		}},
		{"MOSDPing", func(limit uint32) (message.Message, error) {
			return EncodeOSDPing(OSDPing{Op: 1, Padding: 2000}, limit)
		}},
		{"MOSDPing with delta_ub", func(limit uint32) (message.Message, error) {
			return EncodeOSDPing(OSDPing{Op: 1, DeltaUB: &delta}, limit)
		}},
		{"MOSDAlive", func(limit uint32) (message.Message, error) { return EncodeOSDAlive(OSDAlive{Want: 3}, limit) }},
		{"MOSDFailure", func(limit uint32) (message.Message, error) {
			return EncodeOSDFailure(OSDFailure{TargetOSD: 1, Epoch: 2}, limit)
		}},
		{"MOSDMarkMeDown", func(limit uint32) (message.Message, error) {
			return EncodeOSDMarkMeDown(OSDMarkMeDown{TargetOSD: 1, Epoch: 2}, limit)
		}},
		{"MOSDMarkMeDead", func(limit uint32) (message.Message, error) {
			return EncodeOSDMarkMeDead(OSDMarkMeDead{TargetOSD: 1, Epoch: 2}, limit)
		}},
		{"MOSDFull", func(limit uint32) (message.Message, error) { return EncodeOSDFull(OSDFull{MapEpoch: 2}, limit) }},
		{"MOSDBeacon", func(limit uint32) (message.Message, error) {
			return EncodeOSDBeacon(OSDBeacon{PGs: make([]PGID, 64)}, limit)
		}},
		{"MOSDPGTemp", func(limit uint32) (message.Message, error) { return EncodeOSDPGTemp(OSDPGTemp{MapEpoch: 2}, limit) }},
		{"MOSDPGCreated", func(limit uint32) (message.Message, error) { return EncodeOSDPGCreated(OSDPGCreated{}, limit) }},
		{"MOSDPGReadyToMerge", func(limit uint32) (message.Message, error) {
			return EncodeOSDPGReadyToMerge(OSDPGReadyToMerge{Ready: true}, limit)
		}},
		{"MMonGetPurgedSnaps", func(limit uint32) (message.Message, error) {
			return EncodeMonGetPurgedSnaps(MonGetPurgedSnaps{Start: 1, Last: 9}, limit)
		}},
		{"MMonSubscribe", func(limit uint32) (message.Message, error) {
			return SubscribeItems([]SubscribeItem{{What: "osdmap", Start: 5}}, "host", limit)
		}},
	}
	for _, r := range rows {
		m, err := r.encode(1 << 20)
		if err != nil {
			t.Fatal(r.name, err)
		}
		limit := m.FrameSize()
		if limit != 41+uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)) {
			t.Fatalf("%s: frame size %d", r.name, limit)
		}
		got, err := r.encode(uint32(limit))
		if err != nil {
			t.Errorf("%s: a message of exactly the %d-byte limit was refused: %v", r.name, limit, err)
		} else if got.FrameSize() != limit {
			t.Errorf("%s: frame of %d bytes at the limit, %d unbounded", r.name, got.FrameSize(), limit)
		}
		if _, err := r.encode(uint32(limit) - 1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s: a message one byte over the %d-byte limit: %v", r.name, limit-1, err)
		}
	}
}
