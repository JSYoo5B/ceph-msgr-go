package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"reflect"
	"strings"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func sparseReadCompoundInput() Request {
	r := osdValidationRequest()
	r.ClientIncarnation = 52
	r.Operations = []Operation{
		{Code: SparseRead, Length: 64, SparseRead: SparseReadInput{MaxOutputBytes: 4096}},
		{Code: Read, Offset: 64, Length: 4},
		{Code: SparseRead, Offset: 128, Length: 64, Flags: OperationFlags(osdproto.OpFadviseSequential), SparseRead: SparseReadInput{MaxOutputBytes: 4096}},
	}
	return r
}

func sparseReadCompoundPayload(offset uint64, data []byte) []byte {
	e := wire.Encoder{}
	if len(data) == 0 {
		e.U32(0)
	} else {
		e.U32(1)
		e.U64(offset)
		e.U64(uint64(len(data)))
	}
	e.U32(uint32(len(data)))
	return append(e.Data, data...)
}

// Authenticated synthetic transcript, deliberately not a native byte oracle.
// lengths overrides each reply union's extent length (the returned bytes).
func sparseReadCompoundMessage(input Request, profile control.OSDProfile, outputs [][]byte, lengths []uint64, results []int32, aggregate int32) message.Message {
	m := checksumCompoundMessage(input, profile, outputs, results, aggregate, false)
	first := 4 + len(input.Object.Name) + 17 + 8 + 4 + 12 + 4 + 4
	for i := range input.Operations {
		binary.LittleEndian.PutUint64(m.Front[first+i*38+6+8:], lengths[i])
	}
	return m
}

func TestOSDSparseReadCompoundRefusesScopeBeforeSharedAdmission(t *testing.T) {
	for name, edit := range map[string]func(*Request){
		"snapdir": func(r *Request) { r.ReadSnapshot = osdproto.SnapDir },
		"snapcontext": func(r *Request) {
			r.ReadSnapshot, r.SnapContext = 3, SnapContext{Sequence: 3, Snapshots: []uint64{3}}
		},
		"cache":         func(r *Request) { r.IgnoreCache = true },
		"resubmit":      func(r *Request) { r.Resubmit = &Submission{} },
		"retry":         func(r *Request) { r.RetryAttempt = 1 },
		"balance-retry": func(r *Request) { r.BalanceReads, r.RetryAttempt = true, 1 },
		"localize-resubmit": func(r *Request) {
			r.LocalizeReads, r.Resubmit = true, &Submission{}
		},
		"balance-snapdir": func(r *Request) { r.BalanceReads, r.ReadSnapshot = true, osdproto.SnapDir },
		"balance-FAILOK":  func(r *Request) { r.BalanceReads, r.Operations[0].Flags = true, FailOK },
		"localize-mapext": func(r *Request) {
			r.LocalizeReads = true
			r.Operations[1] = Operation{Code: MapExt, Length: 8, MapExt: MapExtInput{MaxOutputBytes: 64}}
		},
		"balance-isdirty": func(r *Request) { r.BalanceReads, r.Operations[1] = true, Operation{Code: Isdirty} },
		"FAILOK-sparse":   func(r *Request) { r.Operations[0].Flags = FailOK },
		"FAILOK-read":     func(r *Request) { r.Operations[1].Flags = FailOK },
		"truncate":        func(r *Request) { r.Operations[1].TruncateSize, r.Operations[1].TruncateSequence = 4, 2 },
		"stat":            func(r *Request) { r.Operations[1] = Operation{Code: Stat} },
		"write":           func(r *Request) { r.Operations[1] = Operation{Code: WriteFull, Length: 1, Data: []byte{1}} },
		"mapext": func(r *Request) {
			r.Operations[1] = Operation{Code: MapExt, Length: 8, MapExt: MapExtInput{MaxOutputBytes: 64}}
		},
		"isdirty":          func(r *Request) { r.Operations[1] = Operation{Code: Isdirty} },
		"isdirty-snapshot": func(r *Request) { r.ReadSnapshot, r.Operations[1] = 3, Operation{Code: Isdirty} },
		"undirty":          func(r *Request) { r.Operations[1] = Operation{Code: Undirty} },
	} {
		t.Run(name, func(t *testing.T) {
			o := backoffUnitConnection()
			o.client.core.Calls = make(chan struct{}, 1)
			o.client.core.Calls <- struct{}{}
			r := sparseReadCompoundInput()
			edit(&r)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			got, err := o.Request(ctx, r)
			var unknown *messenger.OutcomeUnknownError
			if err == nil || errors.As(err, &unknown) || got.Submission != (Submission{}) || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
				t.Fatal("invalid compound consumed shared admission/identity", got, err)
			}
		})
	}
	o := preflightConnection()
	o.client.options.MaxFrameSize = 16384
	r := sparseReadCompoundInput()
	r.Placement = &Placement{Erasure: true}
	if err := o.checkOptions(r); !errors.Is(err, osdproto.ErrRequest) {
		t.Fatal("erasure compound admitted", err)
	}
	r.Operations = r.Operations[:1]
	if err := o.checkOptions(r); err != nil {
		t.Fatal("standalone preflight changed", err)
	}
}

// The head and a read snapshot share one reply contract; at a snapshot the
// early error is the -ENOENT of an object absent at that snap id. A replica
// read targets a connection that is not the PG's primary and carries its
// flag on the wire; its early error is a replica's -EAGAIN bounce, which is
// reported as the server's code and not resent.
func TestOSDSparseReadCompoundPublicPrefixAllProfiles(t *testing.T) {
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for _, kind := range []string{"success", "terminal", "early-error", "snapshot-success", "snapshot-terminal", "snapshot-early-error", "balance-success", "balance-early-error", "localize-snapshot-success", "localize-snapshot-early-error"} {
			t.Run(profileNameForCacheTest(profile)+"/"+kind, func(t *testing.T) {
				c, o, peer, ctx := enforceSnapProfileOpen(t, profile)
				r := sparseReadCompoundInput()
				replica := uint64(0)
				if rest, found := strings.CutPrefix(kind, "balance-"); found {
					kind, r.BalanceReads, replica = rest, true, osdproto.FlagBalanceReads
				}
				if rest, found := strings.CutPrefix(kind, "localize-"); found {
					kind, r.LocalizeReads, replica = rest, true, osdproto.FlagLocalizeReads
				}
				if snapshot, found := strings.CutPrefix(kind, "snapshot-"); found {
					kind, r.ReadSnapshot = snapshot, 3
				}
				if profile.ReplicatedPG() {
					r.Placement = &Placement{PG: PG{Pool: uint64(r.Object.Pool), Seed: 3}, Primary: o.target.ID}
					if replica != 0 {
						// The PG's primary is another OSD: only the replica
						// flag lets this connection serve the read.
						r.Placement.Primary = o.target.ID + 1
					}
				}
				first := sparseReadCompoundPayload(0, []byte{0, 255, 'A', '\n'})
				read := []byte{1, 2, 3, 4}
				last := sparseReadCompoundPayload(132, []byte{9, 8})
				outputs := [][]byte{first, read, last}
				lengths := []uint64{4, 4, 2}
				codes, aggregate := []int32{0, 0, 0}, int32(0)
				switch kind {
				case "terminal":
					outputs[2], lengths[2], codes[2], aggregate = nil, 64, -5, -5
				case "early-error":
					outputs, lengths, aggregate = [][]byte{nil, nil, nil}, []uint64{64, 4, 64}, -2
					if replica != 0 {
						aggregate = -11
					}
				}
				done := make(chan struct {
					reply Reply
					err   error
				}, 1)
				go func() {
					got, err := o.Request(ctx, r)
					done <- struct {
						reply Reply
						err   error
					}{got, err}
				}()
				sent := peer.next(t)
				at := 32
				if sent.Version == 6 {
					at = 8
				}
				if flags := binary.LittleEndian.Uint32(sent.Front[at:]); flags&uint32(osdproto.FlagBalanceReads|osdproto.FlagLocalizeReads) != uint32(replica) || flags&uint32(osdproto.FlagRead) == 0 {
					t.Fatalf("sent request flags %#x, want replica flag %#x beside READ", flags, replica)
				}
				m := sparseReadCompoundMessage(r, profile, outputs, lengths, codes, aggregate)
				m.Transaction = sent.Transaction
				if err := osdMapsWrite(peer, m); err != nil {
					t.Fatal(err)
				}
				var got Reply
				var err error
				select {
				case result := <-done:
					got, err = result.reply, result.err
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if got.Submission.Transaction != sent.Transaction || got.Submission.ClientIncarnation != 52 || !reflect.DeepEqual(got.Submission.Placement, r.Placement) {
					t.Fatal("compound submission identity lost", got)
				}
				var server *Error
				var unknown *messenger.OutcomeUnknownError
				if errors.As(err, &unknown) || aggregate < 0 && (!errors.As(err, &server) || server.Code != aggregate) || aggregate == 0 && err != nil {
					t.Fatal("valid compound outcome misreported", got, err)
				}
				if !bytes.Equal(got.RawData, bytes.Join(outputs, nil)) {
					t.Fatal("compound raw data lost")
				}
				wantFirst := cephosd.SparseReadResult{Extents: []cephosd.Extent{{Offset: 0, Length: 4}}, Data: []byte{0, 255, 'A', '\n'}}
				switch kind {
				case "success":
					if !reflect.DeepEqual(got.Operations[0].SparseRead, wantFirst) || !bytes.Equal(got.Operations[1].Data, read) || !reflect.DeepEqual(got.Operations[2].SparseRead, cephosd.SparseReadResult{Extents: []cephosd.Extent{{Offset: 132, Length: 2}}, Data: []byte{9, 8}}) {
						t.Fatal("validated compound outputs not decoded", got.Operations)
					}
				case "terminal":
					if !reflect.DeepEqual(got.Operations[0].SparseRead, wantFirst) || !bytes.Equal(got.Operations[1].Data, read) || got.Operations[2].SparseRead.Extents != nil || got.Operations[2].Result != -5 {
						t.Fatal("completed prefix before signed error lost or failed op decoded", got.Operations)
					}
				case "early-error":
					for i, op := range got.Operations {
						if op.SparseRead.Extents != nil || op.Data != nil || op.Result != 0 || op.Length != r.Operations[i].Length {
							t.Fatal("ambiguous early error claimed executed output", op)
						}
					}
				}
				select {
				case extra := <-peer.requests:
					t.Fatal("automatic replay", extra.Transaction)
				default:
				}
				if refOf(c).osdConns().next.Load() != 1 {
					t.Fatal("unexpected transaction allocation")
				}
			})
		}
	}
}

func TestOSDSparseReadCompoundMalformedFailsSession(t *testing.T) {
	for _, kind := range []string{"aggregate", "positive-aggregate-negative-op", "suffix-data", "terminal-data", "budget", "length"} {
		t.Run(kind, func(t *testing.T) {
			_, o, peer, ctx, _ := replyV8ProfileOpen(t)
			r := sparseReadCompoundInput()
			r.Placement = &Placement{PG: PG{Pool: uint64(r.Object.Pool), Seed: 3}, Primary: o.target.ID}
			if kind == "budget" {
				r.Operations[0].SparseRead.MaxOutputBytes = 8
			}
			done := make(chan struct {
				reply Reply
				err   error
			}, 1)
			go func() {
				got, err := o.Request(ctx, r)
				done <- struct {
					reply Reply
					err   error
				}{got, err}
			}()
			sent := peer.next(t)
			outputs := [][]byte{sparseReadCompoundPayload(0, []byte{1, 2, 3, 4}), {5, 6, 7, 8}, nil}
			lengths, codes, aggregate := []uint64{4, 4, 64}, []int32{0, 0, -5}, int32(-5)
			switch kind {
			case "aggregate":
				aggregate = -22
			case "positive-aggregate-negative-op":
				aggregate = 0
			case "suffix-data":
				outputs[2], codes[1], aggregate = []byte{1}, -5, -5
				lengths[1] = 4
			case "terminal-data":
				outputs[2] = sparseReadCompoundPayload(128, nil)
			case "length":
				lengths[0] = 63
			}
			m := sparseReadCompoundMessage(r, control.OSDProfileReplicatedPGReplyV8, outputs, lengths, codes, aggregate)
			m.Transaction = sent.Transaction
			_ = osdMapsWrite(peer, m)
			select {
			case got := <-done:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) {
					t.Fatal("malformed compound accepted", got.err)
				}
				if !bytes.Equal(got.reply.RawFront, m.Front) || !bytes.Equal(got.reply.RawData, m.Data) {
					t.Fatal("malformed compound lost its raw reply")
				}
				for _, op := range got.reply.Operations {
					if op.SparseRead.Extents != nil || op.SparseRead.Data != nil {
						t.Fatal("malformed compound exposed unvalidated sparse-read output", op)
					}
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case extra := <-peer.requests:
				t.Fatal("malformed reply triggered replay", extra.Transaction)
			default:
			}
		})
	}
}
