package objectsession

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func benchmarkSession(b *testing.B, reply message.Message) *Session[struct{}] {
	b.Helper()
	return scriptedSession(b, func(m message.Message, send func(message.Message) error) (bool, error) {
		if m.Type != ceph.OSDOpMessage || m.Version != 6 || m.Transaction == 0 {
			return true, errors.New("unexpected object request")
		}
		response := reply
		response.Transaction = m.Transaction
		return true, send(response)
	})
}

func BenchmarkSessionRead(b *testing.B) {
	for _, size := range []int{4096, 1 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			data := bytes.Repeat([]byte{42}, size)
			s := benchmarkSession(b, readReply(data))
			req := osd.Request{Object: osd.Object{Pool: 1, Name: "object"}, MapEpoch: 5,
				Operations: []osd.Operation{{Code: osd.Read, Length: uint64(size)}}}
			ctx := b.Context()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			var tid uint64
			for b.Loop() {
				got, err := s.Request(ctx, req)
				tid++
				if err != nil || got.Transaction != tid || len(got.Operations) != 1 || !bytes.Equal(got.Operations[0].Data, data) {
					b.Fatalf("read transaction %d: %v", tid, err)
				}
			}
		})
	}
}
