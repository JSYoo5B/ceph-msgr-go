package osd

import (
	"errors"
	"slices"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func wholeChecksumRequest(o *Connection) Request {
	r := osdValidationRequest()
	r.ClientIncarnation = 51
	r.Operations = []Operation{{Code: Checksum, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, WholeObject: true}}}
	r.Placement = &Placement{PG: PG{Pool: uint64(r.Object.Pool), Seed: 3}, Primary: o.target.ID}
	return r
}

func TestOSDWholeObjectChecksumRefusedBeforeSubmission(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*Request)
		want error
	}{
		"chunk size":             {func(r *Request) { r.Operations[0].Checksum.ChunkSize = 4 }, osdproto.ErrRequest},
		"length":                 {func(r *Request) { r.Operations[0].Length = 8 }, osdproto.ErrRequest},
		"zero length, no opt-in": {func(r *Request) { r.Operations[0].Checksum.WholeObject = false }, osdproto.ErrRequest},
		"compound":               {func(r *Request) { r.Operations = append(r.Operations, Operation{Code: Stat}) }, cephosd.ErrOperation},
	} {
		t.Run(name, func(t *testing.T) {
			o := cachePreflightConnection(control.OSDProfileReplicatedPG)
			o.client.options.MaxFrameSize = 16384
			requirePreflightRefusal(t, o, wholeChecksumRequest(o), tc.edit, tc.want)
		})
	}
}

// A caller tells an empty object (success without a value) from a missing one
// (a server error), and an inconsistent count ends the session.
func TestOSDWholeObjectChecksumResults(t *testing.T) {
	for name, tc := range map[string]struct {
		size      uint64
		output    []byte
		aggregate int32
		values    []uint64
		malformed bool
	}{
		"object with data": {size: 12, output: checksumCompoundPayload(11), values: []uint64{11}},
		"proxied object":   {output: checksumCompoundPayload(11), values: []uint64{11}},
		"empty object":     {output: checksumCompoundPayload()},
		"missing object":   {aggregate: -2},
		"two digests":      {size: 12, output: checksumCompoundPayload(11, 22), malformed: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, o, peer, ctx, _ := replyV8ProfileOpen(t)
			r := wholeChecksumRequest(o)
			m := readReplyMessage(r, control.OSDProfileReplicatedPGReplyV8, [][]byte{tc.output}, []int32{0}, tc.aggregate, false)
			setReplyLength(m, r.Object.Name, 0, tc.size)
			_, got, err := exchangeRead(t, ctx, o, peer, r, m)
			var unknown *messenger.OutcomeUnknownError
			if tc.malformed {
				if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || len(got.Operations) != 0 && len(got.Operations[0].Checksum.Values) != 0 {
					t.Fatal("inconsistent count accepted", got, err)
				}
				return
			}
			var server *Error
			if tc.aggregate < 0 {
				if !errors.As(err, &server) || server.Code != tc.aggregate || errors.As(err, &unknown) {
					t.Fatal("server error lost", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if op := got.Operations[0]; op.Length != tc.size || !slices.Equal(op.Checksum.Values, tc.values) {
				t.Fatal("whole-object result differs", op)
			}
			peer.requireNoRequest(t, o)
		})
	}
}
