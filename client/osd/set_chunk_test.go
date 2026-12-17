package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"sync/atomic"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func setChunkTestOperation() Operation {
	return Operation{Code: SetChunk, Flags: WithReference, Chunk: ChunkInput{SourceLength: 8, TargetPool: 9, TargetName: "chunk-target", TargetNamespace: "tenant", TargetOffset: 4096}}
}

func TestOSDSetChunkPreflight(t *testing.T) {

	o := preflightConnection()
	good := Request{MapEpoch: 17, Object: Object{Pool: 7, Name: "object"}, Operations: []Operation{setChunkTestOperation()}}
	// SET_CHUNK on a plain pool needs neither EnableOSDCachePools nor bit 35.
	if err := o.checkOptions(good); err != nil {
		t.Fatal("native SET_CHUNK shape refused", err)
	}
	o.client.options.EnableOSDCachePools = true
	o.features |= osdproto.FeatureCachePool
	for _, r := range []Request{{Operations: []Operation{{Code: Read, Length: 1}}}, {IgnoreCache: true, IgnoreOverlay: true, Operations: []Operation{{Code: CacheFlush}}}} {
		if err := o.checkOptions(r); err != nil {
			t.Fatal("request without SET_CHUNK changed", err)
		}
	}
	if err := o.checkOptions(Request{Operations: []Operation{{Code: Read, Length: 1, Chunk: ChunkInput{SourceLength: 1}}}}); !errors.Is(err, osdproto.ErrRequest) {
		t.Fatal("chunk input admitted outside OSDSetChunk", err)
	}
}

func TestOSDSetChunkRefusesBeforeSlotMonitorAndIdentity(t *testing.T) {
	op := func(r *Request) *Operation { return &r.Operations[0] }
	edits := map[string]func(*Request){
		"without-reference": func(r *Request) { op(r).Flags = 0 },
		"failok":            func(r *Request) { op(r).Flags |= FailOK },
		"nonzero-offset":    func(r *Request) { op(r).Chunk.SourceOffset = 16 },
		"zero-length":       func(r *Request) { op(r).Chunk.SourceLength = 0 },
		"no-target":         func(r *Request) { op(r).Chunk.TargetName = "" },
		"negative-pool":     func(r *Request) { op(r).Chunk.TargetPool = -1 },
		"self-target": func(r *Request) {
			op(r).Chunk = ChunkInput{SourceLength: 8, TargetPool: r.Object.Pool, TargetName: r.Object.Name}
		},
		"extent":    func(r *Request) { op(r).Length = 1 },
		"input":     func(r *Request) { op(r).Data = []byte{1} },
		"redirect":  func(r *Request) { op(r).Redirect.TargetName = "x" },
		"compound":  func(r *Request) { r.Operations = append(r.Operations, Operation{Code: Stat}) },
		"mtime":     func(r *Request) { r.ModificationTime.Seconds = 1 },
		"resubmit":  func(r *Request) { r.Resubmit = &Submission{Transaction: 1} },
		"retry":     func(r *Request) { r.RetryAttempt = 1 },
		"snapshot":  func(r *Request) { r.ReadSnapshot = 1 },
		"snapc":     func(r *Request) { r.SnapContext.Sequence = 1 },
		"rwordered": func(r *Request) { r.OrderReadsWrites = true },
		"skiplocks": func(r *Request) { r.SkipRWLocks = true },
		"ignore":    func(r *Request) { r.IgnoreCache = true },
		"overlay":   func(r *Request) { r.IgnoreOverlay = true },
		"balance":   func(r *Request) { r.BalanceReads = true },
		"fulltry":   func(r *Request) { r.FullTry = true },
		"erasure": func(r *Request) {
			if r.Placement != nil {
				r.Placement.Erasure, r.Placement.Shard = true, 0
			} else {
				r.Resubmit = &Submission{Transaction: 1}
			}
		},
	}
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPG, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for name, edit := range edits {
			t.Run(profileNameForCacheTest(profile)+"/"+name, func(t *testing.T) {
				o := backoffUnitConnection()
				o.client.options.OSDProfile = profile
				// A foreign owner occupies the sole slot; MON and writer are unstarted.
				o.client.core.Calls = make(chan struct{}, 1)
				o.client.core.Calls <- struct{}{}
				r := Request{MapEpoch: 17, Object: Object{Pool: 7, Name: "object"}, Operations: []Operation{setChunkTestOperation()}}
				if profile.ReplicatedPG() {
					r.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
				}
				edit(&r)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				result, err := o.Request(ctx, r)
				if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || result.Submission.Transaction != 0 || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
					t.Fatal("invalid SET_CHUNK passed local preflight", err, result.Submission.Transaction, o.client.osdConns().next.Load(), len(o.client.core.Calls))
				}
			})
		}
	}
}

// TestOSDSetChunkPublicTransportAndUnknownOutcome sends one SET_CHUNK per
// profile, checks its request and per-operation flags and indata, keeps a
// signed server refusal, and leaves a sent request whose connection is lost
// unknown with its transaction: no redial and no resend.
func TestOSDSetChunkPublicTransportAndUnknownOutcome(t *testing.T) {
	type result struct {
		r Reply
		e error
	}
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		t.Run(profileNameForCacheTest(profile), func(t *testing.T) {
			var o *Connection
			var peer *osdTestPeer
			var dials *atomic.Uint32
			ctx := context.Background()
			input := osdValidationRequest()
			input.ClientIncarnation = 23
			input.Operations = []Operation{setChunkTestOperation()}
			offset := 8
			if profile == control.OSDProfileObjectHash {
				c, peers, d := osdTestClient(t)
				var err error
				if o, err = Open(ctx, c, Target{Address: "192.0.2.1:6804"}); err != nil {
					t.Fatal(err)
				}
				peer, dials = <-peers, d
			} else {
				_, o, peer, ctx, dials = replicatedReplyV8ProfileOpen(t, profile)
				input.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
				offset = 32
			}
			done := make(chan result, 1)
			go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
			sent := peer.next(t)
			want := uint32(osdproto.FlagRead | cephosd.FlagOnDisk | osdproto.FlagReturnVec)
			if binary.LittleEndian.Uint32(sent.Front[offset:]) != want {
				t.Fatalf("SET_CHUNK request flags %#x, want %#x", binary.LittleEndian.Uint32(sent.Front[offset:]), want)
			}
			packed := binary.LittleEndian.AppendUint16(nil, ceph.OSDOpSetChunk)
			packed = binary.LittleEndian.AppendUint32(packed, osdproto.OpWithReference)
			if !bytes.Contains(sent.Front, append(packed, make([]byte, 28)...)) || !bytes.Contains(sent.Data, []byte("chunk-target")) || binary.LittleEndian.Uint64(sent.Data[8:]) != 8 {
				t.Fatal("SET_CHUNK operation or indata not transmitted", sent.Data)
			}
			// A failed target reference is answered with the increment's code as
			// the aggregate while the per-op result keeps -EINPROGRESS (observed
			// live); both pass through unchanged.
			var reply message.Message
			if profile == control.OSDProfileObjectHash {
				reply = osdXattrSyntheticReply(t, input.Operations, make([][]byte, 1), []int32{-115}, -2, cephosd.FlagOnDisk)
			} else {
				reply = replyV8ProfileMessage(input, make([][]byte, 1), []int32{-115}, -2, cephosd.FlagOnDisk, false)
			}
			reply.Transaction = sent.Transaction
			if err := osdMapsWrite(peer, reply); err != nil {
				t.Fatal(err)
			}
			got := <-done
			var server *Error
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(got.e, &server) || server.Code != -2 || errors.As(got.e, &unknown) || got.r.Operations[0].Result != -115 || got.r.Submission.Transaction != sent.Transaction {
				t.Fatal("signed SET_CHUNK refusal lost", got.r, got.e)
			}
			// A sent SET_CHUNK whose connection is lost stays unknown.
			go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
			lost := peer.next(t)
			_ = peer.conn.Close()
			select {
			case got = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("lost SET_CHUNK did not complete locally")
			}
			if !errors.As(got.e, &unknown) || got.r.Submission.Transaction != lost.Transaction || lost.Transaction == sent.Transaction || dials.Load() != 1 {
				t.Fatal("uncertain SET_CHUNK lost identity or redialed", got.r.Submission, got.e, dials.Load())
			}
			select {
			case extra := <-peer.requests:
				t.Fatal("SET_CHUNK was resent", extra.Transaction)
			default:
			}
		})
	}
}

// TestOSDSetChunkSuccessRequiresOnDisk keeps the native READ request mode but
// requires OSD ONDISK before a successful SET_CHUNK completes: it changes the
// source manifest and the target's references. ACK-only and ONNVRAM-only
// successes leave the outcome unknown (see the internal/proto/osd package doc) on v6, v8/v8 and v9/v8.
func TestOSDSetChunkSuccessRequiresOnDisk(t *testing.T) {
	type result struct {
		r Reply
		e error
	}
	for _, profile := range []control.OSDProfile{control.OSDProfileObjectHash, control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for _, tc := range []struct {
			name  string
			flags uint64
			ok    bool
		}{{"ack-only", cephosd.FlagAck, false}, {"onnvram-only", cephosd.FlagOnNVRAM, false}, {"ack-onnvram", cephosd.FlagAck | cephosd.FlagOnNVRAM, false}, {"ondisk", cephosd.FlagOnDisk, true}, {"ack-ondisk", cephosd.FlagAck | cephosd.FlagOnDisk, true}} {
			t.Run(profileNameForCacheTest(profile)+"/"+tc.name, func(t *testing.T) {
				var o *Connection
				var peer *osdTestPeer
				ctx := context.Background()
				input := osdValidationRequest()
				input.Operations = []Operation{setChunkTestOperation()}
				if profile == control.OSDProfileObjectHash {
					c, peers, _ := osdTestClient(t)
					var err error
					if o, err = Open(ctx, c, Target{Address: "192.0.2.1:6804"}); err != nil {
						t.Fatal(err)
					}
					peer = <-peers
				} else {
					_, o, peer, ctx, _ = replicatedReplyV8ProfileOpen(t, profile)
					input.Placement = &Placement{PG: PG{Pool: 7, Seed: 3}, Primary: o.target.ID}
				}
				done := make(chan result, 1)
				go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
				sent := peer.next(t)
				var reply message.Message
				if profile == control.OSDProfileObjectHash {
					reply = osdXattrSyntheticReply(t, input.Operations, make([][]byte, 1), []int32{0}, 0, tc.flags)
				} else {
					reply = replyV8ProfileMessage(input, make([][]byte, 1), []int32{0}, 0, tc.flags, false)
				}
				reply.Transaction = sent.Transaction
				if err := osdMapsWrite(peer, reply); err != nil {
					t.Fatal(err)
				}
				var got result
				select {
				case got = <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("SET_CHUNK reply did not complete locally")
				}
				var unknown *messenger.OutcomeUnknownError
				if tc.ok {
					if got.e != nil || got.r.Code != 0 || got.r.Flags&cephosd.FlagOnDisk == 0 {
						t.Fatal("ONDISK SET_CHUNK success refused", got.r.Flags, got.e)
					}
					return
				}
				if !errors.As(got.e, &unknown) || got.r.Submission.Transaction != sent.Transaction {
					t.Fatal("SET_CHUNK success without ONDISK was accepted", got.r.Flags, got.e)
				}
				select {
				case extra := <-peer.requests:
					t.Fatal("SET_CHUNK was resent", extra.Transaction)
				default:
				}
			})
		}
	}
}
