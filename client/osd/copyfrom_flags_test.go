package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// The public source-read flags become the copy union's flag byte on both
// opcodes, beside TRUNCATE_SEQ, and the reply must echo that byte. The cache
// flags need EnableOSDCachePools and a clone id needs a snapshot; both
// refusals happen before submission and consume no TID.
func TestOSDCopyFromSourceReadFlags(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     Opcode
		edit     func(*CopyFromInput)
		cache    bool
		want     uint8
		badEcho  bool
		refusal  error
		snapshot uint64
	}{
		{name: "clone id copy-from", code: CopyFrom, edit: func(in *CopyFromInput) { in.SourceCloneID = true }, snapshot: 6, want: osdproto.CopyFromMapSnapClone},
		{name: "clone id copy-from2 truncate", code: CopyFrom2, edit: func(in *CopyFromInput) {
			in.SourceCloneID, in.TruncateSequence, in.TruncateSize = true, 5, 9
		}, snapshot: 6, want: osdproto.CopyFromMapSnapClone | osdproto.CopyFromTruncateSequence},
		{name: "ignore overlay", code: CopyFrom2, edit: func(in *CopyFromInput) { in.SourceIgnoreOverlay = true }, cache: true, want: osdproto.CopyFromIgnoreOverlay},
		{name: "ignore cache", code: CopyFrom, edit: func(in *CopyFromInput) { in.SourceIgnoreCache = true }, cache: true, want: osdproto.CopyFromIgnoreCache},
		{name: "every read flag", code: CopyFrom2, edit: func(in *CopyFromInput) {
			in.SourceCloneID, in.SourceIgnoreOverlay, in.SourceIgnoreCache = true, true, true
		}, cache: true, snapshot: 9, want: osdproto.CopyFromMapSnapClone | osdproto.CopyFromIgnoreOverlay | osdproto.CopyFromIgnoreCache},
		{name: "changed flag echo", code: CopyFrom, edit: func(in *CopyFromInput) { in.SourceCloneID = true }, snapshot: 6, want: osdproto.CopyFromMapSnapClone, badEcho: true},
		{name: "ignore cache without opt-in", code: CopyFrom2, edit: func(in *CopyFromInput) { in.SourceIgnoreCache = true }, refusal: ceph.ErrFeatures},
		{name: "ignore overlay without opt-in", code: CopyFrom, edit: func(in *CopyFromInput) { in.SourceIgnoreOverlay = true }, refusal: ceph.ErrFeatures},
		{name: "clone id at the head", code: CopyFrom2, edit: func(in *CopyFromInput) { in.SourceCloneID = true }, refusal: osdproto.ErrRequest},
		{name: "clone id at nosnap", code: CopyFrom, edit: func(in *CopyFromInput) { in.SourceCloneID = true }, snapshot: cephosd.NoSnap, refusal: osdproto.ErrRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			o.client.options.EnableOSDCachePools = tc.cache
			peer := nextOSDPeer(t, peers)
			input := osdValidationRequest()
			input.Operations = []Operation{copyFromRequest(tc.code)}
			input.Operations[0].CopyFrom.SourceSnapshot = tc.snapshot
			tc.edit(&input.Operations[0].CopyFrom)
			if tc.refusal != nil {
				r, err := o.Request(ctx, input)
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, tc.refusal) || errors.As(err, &unknown) || r.Transaction != 0 || r.Submission != (Submission{}) {
					t.Fatal("refused copy flag was submitted", r, err)
				}
				select {
				case m := <-peer.requests:
					t.Fatal("refused copy flag reached the OSD", m.Transaction)
				default:
				}
				return
			}
			type result struct {
				r Reply
				e error
			}
			done := make(chan result, 1)
			go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
			sent := peer.next(t)
			// The packed op: code, op flags, snapid, source version, copy flags.
			var packed [22]byte
			binary.LittleEndian.PutUint16(packed[:], uint16(tc.code))
			snap := tc.snapshot
			if snap == 0 {
				snap = cephosd.NoSnap
			}
			binary.LittleEndian.PutUint64(packed[6:], snap)
			binary.LittleEndian.PutUint64(packed[14:], input.Operations[0].CopyFrom.SourceVersion)
			at := bytes.Index(sent.Front, packed[:])
			if at < 0 || bytes.Count(sent.Front, packed[:]) != 1 || sent.Front[at+22] != tc.want {
				t.Fatalf("copy flag byte at %d of %x, want %02x", at, sent.Front, tc.want)
			}
			start := replyOpsOffset(input.Object.Name)
			reply := copyFromSyntheticReply(t, input, []int32{0}, 0, cephosd.FlagOnDisk, false)
			reply.Transaction = sent.Transaction
			if tc.badEcho {
				reply.Front[start+replyOpHeaderBytes+16] ^= osdproto.CopyFromIgnoreCache
			}
			if err := peer.writeMessage(reply); err != nil {
				t.Fatal(err)
			}
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			if tc.badEcho {
				if !errors.As(got.e, &unknown) {
					t.Fatal("a changed flag echo was accepted", got.e)
				}
				return
			}
			if got.e != nil || got.r.Operations[0].CopyFromSnapshot != snap {
				t.Fatal("flagged copy reply", got.r, got.e)
			}
			peer.requireNoRequest(t, o)
		})
	}
}
