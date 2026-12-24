package osd

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

func BenchmarkWriteFullEncoding(b *testing.B) {
	for _, size := range []int{4096, 4 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			conn := nativeReplyV8Connection(control.OSDProfileObjectHash)
			data := make([]byte, size)
			data[size-1] = 1
			req := Request{
				Object: Object{Pool: 1, Name: "object", Hash: 9}, MapEpoch: 7,
				Operations: []Operation{{Code: WriteFull, Length: uint64(size), Data: data}},
			}
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				input, err := conn.requestInput(req)
				if err != nil {
					b.Fatal(err)
				}
				prepared, err := conn.prepare(input, nil)
				if err != nil {
					b.Fatal(err)
				}
				msg, err := prepared.Encode()
				if err != nil || len(msg.Front) == 0 || len(msg.Data) != size || msg.Data[size-1] != 1 {
					b.Fatalf("encode write: %v", err)
				}
			}
		})
	}
}
