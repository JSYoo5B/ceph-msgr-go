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
// omap-cmp-native-* vectors (regenerate with `encode-osd-omap-cmp`, see
// runNativeEncoder in integration/fixture; provenance in
// internal/proto/osd/testdata/omap-cmp-native-provenance.json). The wrapper passes each
// assertion set as a native std::map, so native byte order is the reference for
// Go's sorting. Refusal shapes follow ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc:
// a failed write vector takes update_log_only and gets ACK|ONDISK, a read-only
// refusal through complete_read_ctx gets ACK|ONDISK, and the ENOENT vector is the
// OMAP_CMP handler's own missing-object check (the no-object-context
// reply_op_error path is not encoded). The synthetic peer verifies public
// submission, ONDISK acceptance, FAILOK and known-refusal conversion. It does not
// establish live OMAP comparison, execution, staging, durability or
// authentication.
func TestOSDOmapComparePublicResultsMatchFreshNativePayloads(t *testing.T) {
	// Deliberately unsorted; the native request received a std::map.
	compare := Operation{Code: CompareOmap, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{
		{Key: "b\x80", Value: []byte("\x00\xffA\n"), Comparison: cephosd.OmapGreater},
		{Key: "z", Value: []byte("Z"), Comparison: cephosd.OmapEqual},
		{Key: "\x00", Value: []byte{0x80}, Comparison: cephosd.OmapLess},
		{Key: "", Comparison: cephosd.OmapEqual},
	}}}
	set := Operation{Code: SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "k", Value: []byte("v")}}}}
	failOKCompare := Operation{Code: CompareOmap, Flags: FailOK, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "k", Value: []byte("x"), Comparison: cephosd.OmapEqual}}}}
	missing := Operation{Code: CompareOmap, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "k", Comparison: cephosd.OmapEqual}}}}
	read, write := uint64(osdproto.FlagRead), uint64(osdproto.FlagWrite)
	returnVec := uint64(osdproto.FlagReturnVec)
	for _, tc := range []struct {
		fixture            string
		ops                []Operation
		flags              uint64
		code               int32
		results            []int32
		lengths            []uint64
		matchNativeRequest bool
	}{
		{fixture: "omap-cmp-native-reply-v6-success", matchNativeRequest: true, ops: []Operation{compare, set},
			flags: cephosd.FlagOnDisk | read | write | returnVec, results: []int32{0, 0}, lengths: []uint64{62, 14}},
		{fixture: "omap-cmp-native-reply-v6-canceled", ops: []Operation{compare, set},
			flags: cephosd.FlagAck | cephosd.FlagOnDisk | read | write | returnVec, code: -125, results: []int32{-125, 0}, lengths: []uint64{62, 14}},
		{fixture: "omap-cmp-native-reply-v6-failok", ops: []Operation{failOKCompare, set},
			flags: cephosd.FlagOnDisk | read | write | returnVec, results: []int32{-125, 0}, lengths: []uint64{18, 14}},
		{fixture: "omap-cmp-native-reply-v6-enoent", ops: []Operation{missing},
			flags: cephosd.FlagAck | cephosd.FlagOnDisk | read | returnVec, code: -2, results: []int32{-2}, lengths: []uint64{17}},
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
				t.Fatal("native OMAP comparison reply unexpectedly carries data")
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
				Object: Object{Pool: 7, Name: "omap-cmp-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344}, Operations: tc.ops}
			if tc.flags&write != 0 {
				input.ModificationTime = Time{Seconds: 1700000000, Nanoseconds: 5}
			}
			type response struct {
				reply Reply
				err   error
			}
			finished := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); finished <- response{reply, err} }()
			request := peer.next(t)
			if tc.matchNativeRequest {
				if !bytes.Equal(request.Front, readFixture("omap-cmp-native-request-v6-all", "front")) || !bytes.Equal(request.Data, readFixture("omap-cmp-native-request-v6-all", "data")) {
					t.Fatal("public OMAP comparison request differs from fresh native front/data")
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
					t.Fatal("native known OMAP comparison refusal did not remain a server result", got.err)
				}
			} else if got.err != nil {
				t.Fatal("native OMAP comparison reply rejected", got.err)
			}
			want := Submission{Transaction: request.Transaction, GlobalID: 42, ClientIncarnation: 1, MapEpoch: 11}
			if got.reply.Submission != want || got.reply.Transaction != request.Transaction || got.reply.GlobalID != 42 || got.reply.Code != tc.code || got.reply.Object != input.Object.Name ||
				got.reply.PG != (PG{Pool: 7, Seed: 0x11223344}) || got.reply.Flags != tc.flags || got.reply.MapEpoch != 11 || got.reply.UserVersion != 19 ||
				!bytes.Equal(got.reply.RawFront, front) || len(got.reply.RawData) != 0 || len(got.reply.Operations) != len(tc.ops) {
				t.Fatal("native OMAP comparison identity, completion flags or raw payload changed", got.reply)
			}
			for i, result := range got.reply.Operations {
				if result.Code != tc.ops[i].Code || result.Flags != uint32(tc.ops[i].Flags) || result.Result != tc.results[i] || result.Offset != 0 || result.Length != tc.lengths[i] ||
					result.TruncateSize != 0 || result.TruncateSequence != 0 || result.Xattr != (cephosd.XattrResult{}) || result.PayloadLength != 0 || len(result.Data) != 0 {
					t.Fatal("native per-op result or echoed comparison input union changed", i, result)
				}
			}
			if o.session.Err() != nil {
				t.Fatal("native OMAP comparison reply invalidated the session", o.session.Err())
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
				t.Fatal("native OMAP comparison reply automatically reconnected", dials.Load())
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("client replayed a native OMAP comparison request", replay.Transaction)
			default:
			}
		})
	}
}
