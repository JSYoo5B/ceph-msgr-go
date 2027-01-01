package osd

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"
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

func BenchmarkCompoundCompletion(b *testing.B) {
	const profile = control.OSDProfileObjectHash
	conn := nativeReplyV8Connection(profile)
	for _, kind := range []string{"checksum", "sparse"} {
		b.Run(kind, func(b *testing.B) {
			var req Request
			var msg message.Message
			if kind == "checksum" {
				req = checksumCompoundInput()
				msg = checksumCompoundMessage(req, profile, [][]byte{checksumCompoundPayload(11, 22), nil, make([]byte, 4)}, []int32{0, 0, 4}, 0, false)
			} else {
				req = sparseReadCompoundInput()
				msg = sparseReadCompoundMessage(req, profile, [][]byte{sparseReadCompoundPayload(0, []byte{1}), make([]byte, 4), sparseReadCompoundPayload(128, []byte{2})}, []uint64{1, 4, 1}, []int32{0, 4, 0}, 0)
			}
			in, err := conn.requestInput(req)
			if err != nil {
				b.Fatal(err)
			}
			prepared, err := conn.prepare(in, nil)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(msg.Data)))
			for b.Loop() {
				decoded, err := conn.decodeObjectReply(msg, true)
				if err != nil {
					b.Fatal(err)
				}
				result := rawOSDReply(decoded)
				if err := prepared.ValidateReply(decoded, false); err != nil {
					b.Fatal(err)
				}
				result.fillObjectOutputs(in.Operations, decoded)
				if kind == "checksum" && len(result.Operations[0].Checksum.Values) != 2 || kind == "sparse" && len(result.Operations[2].SparseRead.Extents) != 1 {
					b.Fatal("missing compound output")
				}
			}
		})
	}
}
