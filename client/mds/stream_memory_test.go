package mds

import (
	"encoding/binary"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Repeat the native MDS map under distinct IDs in a synthetic full map.
// This models decoder storage only, not a filesystem configuration.
func streamFullMap(rank message.Message) message.Message {
	blob := rank.Front[24 : 24+binary.LittleEndian.Uint32(rank.Front[20:24])]
	var body, front wire.Encoder
	body.U32(1)
	body.Raw(make([]byte, 12+36+1))
	body.U32(256)
	for id := range uint32(256) {
		var entry wire.Encoder
		entry.U32(id)
		entry.Bytes(blob)
		entry.Struct(1, 1, make([]byte, 5))
		body.Struct(2, 1, entry.Data)
	}
	body.Raw(make([]byte, 3*4+1+8))
	front.U32(1)
	front.Struct(8, 6, body.Data)
	return message.Message{Type: ceph.FSMapMessage, Version: 1, CompatVersion: 1, Front: front.Data}
}

// The queue estimate covers collections as well as the original front.
// Report the backing capacity once, even when RawMap retains nearly all of it.
func BenchmarkFilesystemStreamRetention(b *testing.B) {
	rank := mdsMapsTestMessage(b, true, 1)
	for _, tc := range []struct {
		name   string
		topic  mapTopic
		m      message.Message
		offset int
	}{
		{"MDSMap", rankMap, rank, 24},
		{"FSMap", fullMap, streamFullMap(rank), 4},
		{"FSMapUser", directoryMap, mdsMapsTestMessage(b, false, 1), 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			source := messenger.New(&messenger.Transport{}, messenger.Config{})
			c := &clientRef{core: &client.Core{Ctx: b.Context(), Mon: source, MonReady: true, FSID: ceph.FSID{1}}, options: &control.Options{MaxFrameSize: 8 << 20}}
			s := &monMDSMapWatch{client: c, ctx: b.Context(), topic: tc.topic, source: source, limit: 8 << 20, changed: make(chan struct{})}
			*s.slotLocked() = s
			for b.Loop() {
				s.hasEpoch = false
				if err := c.handleMonMDSMap(source, tc.m); err != nil || s.queueCount != 1 {
					b.Fatal("map not queued", err)
				}
				b.ReportMetric(float64(s.bufferedBytes), "charged-B")
				q, err := s.next(b.Context())
				if err != nil || s.queueHead != nil || s.queueTail != nil || s.bufferedBytes != 0 {
					b.Fatal("queue retained map", err)
				}
				front, raw := q.fs.RawFront, q.fs.RawMap
				if q.full != nil {
					front, raw = q.full.RawFront, q.full.RawMap
				}
				if tc.topic == rankMap {
					front, raw = q.mds.RawFront, q.mds.RawMap
				}
				if &front[0] == &tc.m.Front[0] || &raw[0] != &front[tc.offset] {
					b.Fatal("unexpected map ownership")
				}
				b.ReportMetric(float64(cap(front)), "front-backing-B")
			}
		})
	}
}
