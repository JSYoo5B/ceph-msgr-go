package osd

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"os"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Fresh native SDK objects encoded these payloads independently of Go: the five
// omap-range-native-* vectors (regenerate with `encode-osd-omap-range`, see
// runNativeEncoder in integration/fixture; provenance in
// internal/proto/osd/testdata/omap-range-native-provenance.json). Every request range
// is ordered, so Go's local refusal of a reversed range is not exercised. Refusal
// shapes follow the OMAPRMKEYRANGE handler of
// ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc: -EOPNOTSUPP for a pool without
// OMAP support (supports_omap in src/osd/osd_types.h is false only for erasure
// pools), then -ENOENT for a missing object; the constructed versions do not
// model set_enoent_reply_versions. The synthetic peer verifies public submission,
// ONDISK acceptance, FAILOK and known-refusal conversion. It does not establish
// live OMAP range removal, execution, staging, durability, erasure pool refusal
// or authentication.
func TestOSDOmapRemoveKeyRangePublicResultsMatchFreshNativePayloads(t *testing.T) {
	binary := Operation{Code: RemoveOmapKeyRange, Omap: cephosd.OmapInput{RangeBegin: "b\x00", RangeEnd: "c\xff"}}
	empty := Operation{Code: RemoveOmapKeyRange, Flags: FailOK}
	high := Operation{Code: RemoveOmapKeyRange, Omap: cephosd.OmapInput{RangeEnd: "\xff"}}
	single := Operation{Code: RemoveOmapKeyRange, Omap: cephosd.OmapInput{RangeBegin: "a", RangeEnd: "b"}}
	failOKRange := Operation{Code: RemoveOmapKeyRange, Flags: FailOK, Omap: cephosd.OmapInput{RangeBegin: "a", RangeEnd: "b"}}
	set := Operation{Code: SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "k", Value: []byte("v")}}}}
	write, returnVec := uint64(osdproto.FlagWrite), uint64(osdproto.FlagReturnVec)
	for _, tc := range []struct {
		fixture            string
		ops                []Operation
		flags              uint64
		code               int32
		results            []int32
		lengths            []uint64
		matchNativeRequest bool
	}{
		{fixture: "omap-range-native-reply-v6-success", matchNativeRequest: true, ops: []Operation{binary, empty, high},
			flags: cephosd.FlagOnDisk | write | returnVec, results: []int32{0, 0, 0}, lengths: []uint64{12, 8, 9}},
		{fixture: "omap-range-native-reply-v6-enoent", ops: []Operation{single},
			flags: cephosd.FlagAck | cephosd.FlagOnDisk | write | returnVec, code: -2, results: []int32{-2}, lengths: []uint64{10}},
		{fixture: "omap-range-native-reply-v6-failok", ops: []Operation{failOKRange, set},
			flags: cephosd.FlagOnDisk | write | returnVec, results: []int32{-2, 0}, lengths: []uint64{10, 14}},
		{fixture: "omap-range-native-reply-v6-eopnotsupp", ops: []Operation{single},
			flags: cephosd.FlagAck | cephosd.FlagOnDisk | write | returnVec, code: -95, results: []int32{-95}, lengths: []uint64{10}},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			readFixture := func(name, segment string) []byte {
				p, err := os.ReadFile("../../internal/proto/osd/testdata/" + name + "." + segment + ".hex")
				if err != nil {
					t.Fatal(err)
				}
				return osdOmapLiteral(t, string(p))
			}
			front, data := readFixture(tc.fixture, "front"), readFixture(tc.fixture, "data")
			if len(data) != 0 {
				t.Fatal("native OMAP range removal reply unexpectedly carries data")
			}
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := Request{ClientIncarnation: 1, MapEpoch: 11,
				Object:           Object{Pool: 7, Name: "omap-range-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344},
				ModificationTime: Time{Seconds: 1700000000, Nanoseconds: 5}, Operations: tc.ops}
			type response struct {
				reply Reply
				err   error
			}
			finished := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); finished <- response{reply, err} }()
			request := peer.next(t)
			if tc.matchNativeRequest {
				if !bytes.Equal(request.Front, readFixture("omap-range-native-request-v6-all", "front")) || !bytes.Equal(request.Data, readFixture("omap-range-native-request-v6-all", "data")) {
					t.Fatal("public OMAP range removal request differs from fresh native front/data")
				}
			}
			m := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: front, Data: data}
			_ = osdMapsWrite(peer, m)
			var got response
			select {
			case got = <-finished:
			case <-ctx.Done():
				t.Fatal("fresh native payload left public request pending", ctx.Err())
			}
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			if tc.code < 0 {
				// A known server refusal is not an uncertain outcome.
				if !errors.As(got.err, &server) || server.Code != tc.code || errors.As(got.err, &unknown) {
					t.Fatal("native known OMAP range removal refusal did not remain a server result", got.err)
				}
			} else if got.err != nil {
				t.Fatal("native OMAP range removal reply rejected", got.err)
			}
			want := Submission{Transaction: request.Transaction, GlobalID: 42, ClientIncarnation: 1, MapEpoch: 11}
			if got.reply.Submission != want || got.reply.Transaction != request.Transaction || got.reply.GlobalID != 42 || got.reply.Code != tc.code || got.reply.Object != input.Object.Name ||
				got.reply.PG != (PG{Pool: 7, Seed: 0x11223344}) || got.reply.Flags != tc.flags || got.reply.MapEpoch != 11 || got.reply.UserVersion != 19 ||
				!bytes.Equal(got.reply.RawFront, front) || len(got.reply.RawData) != 0 || len(got.reply.Operations) != len(tc.ops) {
				t.Fatal("native OMAP range removal identity, completion flags or raw payload changed", got.reply)
			}
			for i, result := range got.reply.Operations {
				if result.Code != tc.ops[i].Code || result.Flags != uint32(tc.ops[i].Flags) || result.Result != tc.results[i] || result.Offset != 0 || result.Length != tc.lengths[i] ||
					result.TruncateSize != 0 || result.TruncateSequence != 0 || result.Xattr != (cephosd.XattrResult{}) || result.PayloadLength != 0 || len(result.Data) != 0 {
					t.Fatal("native per-op result or echoed range removal input union changed", i, result)
				}
			}
			if o.session.Err() != nil {
				t.Fatal("native OMAP range removal reply invalidated the session", o.session.Err())
			}
			if err := o.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-peer.done:
			case <-ctx.Done():
				t.Fatal("native codec peer cleanup stalled", ctx.Err())
			}
			if dials.Load() != 1 {
				t.Fatal("native OMAP range removal reply automatically reconnected", dials.Load())
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("client replayed a native OMAP range removal request", replay.Transaction)
			default:
			}
		})
	}
}
