package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"
)

// These synthetic peers send independently generated native envelopes: the
// mapext-native-* and checksum-native-* vectors of internal/proto/osd/testdata
// (regenerate with `encode-osd-mapext` and `encode-osd-checksum`, see
// runNativeEncoder in integration/fixture). The checksum suite has one request
// and four logical replies for each of CRC32C, xxHash32 and xxHash64, with
// xxHash64 seed and result bits above uint32. checksum-native-provenance.json is
// the receipt that produced the files; checksum-native-provenance-20261110.json
// is a later receipt of the current driver with byte-identical segments. The
// native wrappers feed logical outputs to the real reply encoder, so the vectors
// prove wire format, not allocation layout or hash execution; actual
// daemon/native-librados acceptance is covered by the opt-in integration tests.
func TestOSDReadMetadataPublicNativePayloads(t *testing.T) {
	for _, tc := range []struct {
		kind, request, reply, suffix string
		op                           Operation
		code                         int32
	}{
		{"mapext", "mapext-native-request-v6-map", "mapext-native-reply-v6-", "populated", Operation{Code: MapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 512}}, 0},
		{"mapext", "mapext-native-request-v6-map", "mapext-native-reply-v6-", "empty", Operation{Code: MapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 512}}, 0},
		{"mapext", "mapext-native-request-v6-map", "mapext-native-reply-v6-", "enoent", Operation{Code: MapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 512}}, -2},
		{"mapext", "mapext-native-request-v6-map", "mapext-native-reply-v6-", "eacces", Operation{Code: MapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 512}}, -13},
		{"checksum", "checksum-native-request-v6-crc32c", "checksum-native-reply-v6-", "success", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: 2, ChunkSize: 4, Seed: uint64(^uint32(0))}}, 0},
		{"checksum", "checksum-native-request-v6-crc32c", "checksum-native-reply-v6-", "trimmed", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: 2, ChunkSize: 4, Seed: uint64(^uint32(0))}}, 0},
		{"checksum", "checksum-native-request-v6-crc32c", "checksum-native-reply-v6-", "eof", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: 2, ChunkSize: 4, Seed: uint64(^uint32(0))}}, 0},
		{"checksum", "checksum-native-request-v6-crc32c", "checksum-native-reply-v6-", "unaligned", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: 2, ChunkSize: 4, Seed: uint64(^uint32(0))}}, -22},
		{"checksum", "checksum-native-request-v6-xxhash32", "checksum-native-reply-v6-xxhash32-", "success", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash32, ChunkSize: 4, Seed: 0x89abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash32", "checksum-native-reply-v6-xxhash32-", "trimmed", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash32, ChunkSize: 4, Seed: 0x89abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash32", "checksum-native-reply-v6-xxhash32-", "eof", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash32, ChunkSize: 4, Seed: 0x89abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash32", "checksum-native-reply-v6-xxhash32-", "unaligned", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash32, ChunkSize: 4, Seed: 0x89abcdef}}, -22},
		{"checksum", "checksum-native-request-v6-xxhash64", "checksum-native-reply-v6-xxhash64-", "success", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash64, ChunkSize: 4, Seed: 0x0123456789abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash64", "checksum-native-reply-v6-xxhash64-", "trimmed", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash64, ChunkSize: 4, Seed: 0x0123456789abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash64", "checksum-native-reply-v6-xxhash64-", "eof", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash64, ChunkSize: 4, Seed: 0x0123456789abcdef}}, 0},
		{"checksum", "checksum-native-request-v6-xxhash64", "checksum-native-reply-v6-xxhash64-", "unaligned", Operation{Code: Checksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumXXHash64, ChunkSize: 4, Seed: 0x0123456789abcdef}}, -22},
	} {
		snapshots := []uint64{0, 4}
		for _, snapshot := range snapshots {
			t.Run(fmt.Sprintf("%s/%s/snap-%d", tc.request, tc.suffix, snapshot), func(t *testing.T) {
				c, peers, dials := osdTestClient(t)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
				if err != nil {
					t.Fatal(err)
				}
				peer := <-peers
				input := Request{ReadSnapshot: snapshot, ClientIncarnation: 1, MapEpoch: 11, Object: Object{Pool: 7, Name: tc.kind + "-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344}, Operations: []Operation{tc.op}}
				type response struct {
					r Reply
					e error
				}
				done := make(chan response, 1)
				go func() { r, e := o.Request(ctx, input); done <- response{r, e} }()
				sent := peer.next(t)
				expectedFront := bytes.Clone(nativeAllocHintFixture(t, tc.request, "front"))
				// This composes the separately verified read-snapshot tail with
				// the retained head metadata vector; it is not a fresh native
				// snapshot metadata vector. Actual combination coverage is live.
				if snapshot != 0 {
					binary.LittleEndian.PutUint64(expectedFront[len(expectedFront)-59:], snapshot)
				}
				if !bytes.Equal(sent.Front, expectedFront) || !bytes.Equal(sent.Data, nativeAllocHintFixture(t, tc.request, "data")) {
					t.Fatal("public native request differs")
				}
				front, data := nativeAllocHintFixture(t, tc.reply+tc.suffix, "front"), nativeAllocHintFixture(t, tc.reply+tc.suffix, "data")
				_ = osdMapsWrite(peer, message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: sent.Transaction, Front: front, Data: data})
				got := <-done
				if tc.code < 0 {
					var unknown *messenger.OutcomeUnknownError
					if errors.As(got.e, &unknown) {
						t.Fatal("known metadata refusal became unknown", got.e)
					}
					var server *Error
					if !errors.As(got.e, &server) || server.Code != tc.code {
						t.Fatal(got.e)
					}
				} else if got.e != nil {
					t.Fatal(got.e)
				}
				if !bytes.Equal(got.r.RawData, data) || !bytes.Equal(got.r.RawFront, front) || got.r.Submission.Transaction != sent.Transaction || got.r.Transaction != sent.Transaction || got.r.MapEpoch != 11 {
					t.Fatal("metadata raw output or identity lost")
				}
				op := got.r.Operations[0]
				if tc.kind == "checksum" {
					if op.Checksum.Type != tc.op.Checksum.Type || op.Checksum.ChunkSize != 4 {
						t.Fatal("checksum union lost", op)
					}
					want := 0
					if tc.suffix == "success" {
						want = 2
					}
					if tc.suffix == "trimmed" {
						want = 1
					}
					wantFirst := uint64(0x11223344)
					if tc.op.Checksum.Type == cephosd.ChecksumXXHash64 {
						wantFirst = 0x1122334455667788
					}
					if len(op.Checksum.Values) != want || want > 0 && op.Checksum.Values[0] != wantFirst {
						t.Fatal("checksum values lost", op)
					}
				} else if tc.suffix == "populated" && len(op.Extents) != 2 {
					t.Fatal("extent decode lost", op)
				}
				if o.session.Err() != nil || dials.Load() != 1 {
					t.Fatal("metadata read reconnected or invalidated a healthy session")
				}
				select {
				case replay := <-peer.requests:
					t.Fatal("metadata read replayed", replay.Transaction)
				default:
				}
			})
		}
	}
}
