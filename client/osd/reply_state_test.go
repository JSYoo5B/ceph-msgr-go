package osd

import (
	"bytes"
	"errors"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// These synthetic replies reproduce states that v20.2.4 sends on purpose: the
// outcome is known, earlier output is kept and the session stays usable.
func TestOSDReplyStatesKeepKnownOutcomeAndSession(t *testing.T) {
	stat := make([]byte, 16)
	stat[0] = 3
	for _, tc := range []struct {
		name    string
		full    bool
		ops     []Operation
		outputs [][]byte
		results []int32
		code    int32
	}{
		{"quota refusal", true, []Operation{{Code: Stat}, {Code: Append, Length: 1, Data: []byte{255}}}, [][]byte{stat, nil}, []int32{0, 0}, -122},
		{"space refusal", true, []Operation{{Code: Read, Length: 16}, {Code: Append, Length: 1, Data: []byte{255}}}, [][]byte{{1, 2, 3}, nil}, []int32{0, 0}, -28},
		{"proxied sparse compound", false, []Operation{{Code: SparseRead, Length: 16, SparseRead: SparseReadInput{MaxOutputBytes: 64}}, {Code: Read, Length: 16}}, [][]byte{sparseReadCompoundPayload(0, []byte{1, 2, 3}), {1, 2, 3}}, []int32{0, 0}, 0},
		{"READ after a failed READ", false, []Operation{{Code: Read, Length: 4}, {Code: Read, Length: 4}}, [][]byte{{9, 9}, {1, 2}}, []int32{-5, 0}, -5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, o, peer, ctx, _ := replicatedReplyV8ProfileOpen(t, control.OSDProfileReplicatedPGReplyV8)
			input := backoffTransportRequest()
			input.Object.Name, input.Operations, input.FullTry = "object", tc.ops, tc.full
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { r, e := o.Request(ctx, input); done <- response{r, e} }()
			sent := peer.next(t)
			// replyV8ProfileMessage echoes every requested length.
			m := replyV8ProfileMessage(input, tc.outputs, tc.results, tc.code, cephosd.FlagAck|cephosd.FlagOnDisk, false)
			m.Transaction = sent.Transaction
			if err := osdMapsWrite(peer, m); err != nil {
				t.Fatal(err)
			}
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			if errors.As(got.err, &unknown) || tc.code == 0 && got.err != nil || tc.code != 0 && (!errors.As(got.err, &server) || server.Code != tc.code) {
				t.Fatal("known outcome lost", got.err)
			}
			for i, output := range tc.outputs {
				if !bytes.Equal(got.reply.Operations[i].Data, output) {
					t.Fatal("operation output lost", i, got.reply.Operations[i])
				}
			}
			if tc.ops[0].Code == SparseRead && !bytes.Equal(got.reply.Operations[0].SparseRead.Data, []byte{1, 2, 3}) {
				t.Fatal("sparse output not decoded", got.reply.Operations[0].SparseRead)
			}
			if err := o.session.Err(); err != nil {
				t.Fatal("valid reply ended the session", err)
			}
		})
	}
}
