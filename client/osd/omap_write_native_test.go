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
// omap-write-native-* vectors (GETHEADER plus SETVALS, SETHEADER, RMKEYS and a
// FAILOK CLEAR; regenerate with `encode-osd-omap-writes`, see runNativeEncoder in
// integration/fixture; provenance in
// internal/proto/osd/testdata/omap-write-native-provenance.json). The SETVALS map and
// RMKEYS set are native std::map/std::set members, so native byte order is the
// reference for Go's sorting. The synthetic peer verifies public submission,
// ONDISK acceptance, FAILOK and known-refusal conversion with raw outputs. It
// does not establish live OMAP execution, staging, durability, header storage or
// authentication.
func TestOSDOmapWritePublicResultsMatchFreshNativePayloads(t *testing.T) {
	header := Operation{Code: GetOmapHeader, Omap: cephosd.OmapInput{MaxOutputBytes: 5}}
	set := Operation{Code: SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{
		{Key: "z", Value: []byte("Z")}, {Key: "b\x80", Value: []byte("\x00\xffA\n")},
		{Key: ""}, {Key: "\x00", Value: []byte("\xff\x80")},
	}}}
	setHeader := Operation{Code: SetOmapHeader, Omap: cephosd.OmapInput{Header: []byte("\x00\xffH\n\x80")}}
	remove := Operation{Code: RemoveOmapKeys, Omap: cephosd.OmapInput{Keys: []string{"b", "", "\x00"}}}
	failOKClear := Operation{Code: ClearOmap, Flags: FailOK}
	read, write := uint64(osdproto.FlagRead), uint64(osdproto.FlagWrite)
	returnVec := uint64(osdproto.FlagReturnVec)
	for _, tc := range []struct {
		fixture            string
		ops                []Operation
		flags              uint64
		code               int32
		results            []int32
		lengths            []uint64
		outputs            []string
		matchNativeRequest bool
	}{
		{fixture: "omap-write-native-reply-v6-all-success", matchNativeRequest: true,
			ops:   []Operation{header, set, setHeader, remove, failOKClear},
			flags: cephosd.FlagOnDisk | read | write | returnVec, results: []int32{0, 0, 0, 0, 0},
			lengths: []uint64{0, 47, 5, 18, 0}, outputs: []string{"00ff480a80", "", "", "", ""}},
		{fixture: "omap-write-native-reply-v6-header-empty", ops: []Operation{{Code: GetOmapHeader, Omap: cephosd.OmapInput{MaxOutputBytes: 1}}},
			flags: cephosd.FlagAck | read | returnVec, results: []int32{0}, lengths: []uint64{0}, outputs: []string{""}},
		{fixture: "omap-write-native-reply-v6-rmkeys-enoent", ops: []Operation{{Code: RemoveOmapKeys, Omap: cephosd.OmapInput{Keys: []string{"k"}}}},
			flags: write | returnVec, code: -2, results: []int32{-2}, lengths: []uint64{9}, outputs: []string{""}},
		{fixture: "omap-write-native-reply-v6-failok-clear", ops: []Operation{failOKClear,
			{Code: SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "k", Value: []byte("v")}}}}},
			flags: cephosd.FlagOnDisk | write | returnVec, results: []int32{-2, 0}, lengths: []uint64{0, 14}, outputs: []string{"", ""}},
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
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := Request{ClientIncarnation: 1, MapEpoch: 11,
				Object: Object{Pool: 7, Name: "omap-write-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344}, Operations: tc.ops}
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
				if !bytes.Equal(request.Front, readFixture("omap-write-native-request-v6-all", "front")) || !bytes.Equal(request.Data, readFixture("omap-write-native-request-v6-all", "data")) {
					t.Fatal("public OMAP header/write request differs from fresh native front/data")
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
				if !errors.As(got.err, &server) || server.Code != tc.code || errors.As(got.err, &unknown) {
					t.Fatal("native known OMAP refusal did not remain a server result", got.err)
				}
			} else if got.err != nil {
				t.Fatal("native OMAP header/write reply rejected", got.err)
			}
			want := Submission{Transaction: request.Transaction, GlobalID: 42, ClientIncarnation: 1, MapEpoch: 11}
			if got.reply.Submission != want || got.reply.Transaction != request.Transaction || got.reply.GlobalID != 42 || got.reply.Code != tc.code || got.reply.Object != input.Object.Name ||
				got.reply.PG != (PG{Pool: 7, Seed: 0x11223344}) || got.reply.Flags != tc.flags || got.reply.MapEpoch != 11 || got.reply.UserVersion != 19 ||
				!bytes.Equal(got.reply.RawFront, front) || !bytes.Equal(got.reply.RawData, data) || len(got.reply.Operations) != len(tc.ops) {
				t.Fatal("native OMAP header/write identity, completion flags or raw payload changed", got.reply)
			}
			var joined []byte
			for i, result := range got.reply.Operations {
				output := osdOmapLiteral(t, tc.outputs[i])
				if result.Code != tc.ops[i].Code || result.Flags != uint32(tc.ops[i].Flags) || result.Result != tc.results[i] || result.Offset != 0 || result.Length != tc.lengths[i] ||
					result.TruncateSize != 0 || result.TruncateSequence != 0 || result.Xattr != (cephosd.XattrResult{}) || result.PayloadLength != uint32(len(output)) || !bytes.Equal(result.Data, output) {
					t.Fatal("native raw header, per-op result or echoed input union changed", i, result)
				}
				joined = append(joined, output...)
			}
			if !bytes.Equal(joined, data) || o.session.Err() != nil {
				t.Fatal("native ordered output boundary or valid session lost", o.session.Err())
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
				t.Fatal("native OMAP header/write reply automatically reconnected", dials.Load())
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("client replayed a native OMAP header/write request", replay.Transaction)
			default:
			}
		})
	}
}
