package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestOSDRequestV9WatchReconnectPreflightPreservesOwnerAndSendsV9(t *testing.T) {
	c, peers, dials := reconnectProfileTestClient(t, control.OSDProfileReplicatedPGRequestV9ReplyV8)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, oldPeer := reconnectOpen(t, c, peers, 0)
	next, nextPeer := reconnectOpen(t, c, peers, 1)
	route := backoffTransportRequest()
	route.Operations = nil
	type registered struct {
		w   *Watch
		err error
	}
	initial := make(chan registered, 1)
	go func() {
		w, _, err := old.WatchObject(ctx, route, WatchOptions{RegistrationGeneration: 7})
		initial <- registered{w, err}
	}()
	sent := oldPeer.next(t)
	assertReplicatedRequestProfile(t, refOf(c).options.OSDProfile, sent)
	client.Of(c).Mu.Lock()
	var cookie uint64
	for cookie = range old.watchState.streams {
	}
	client.Of(c).Mu.Unlock()
	replyWatch := func(peer *osdTestPeer, req message.Message, input Request, action uint8, generation uint32) {
		t.Helper()
		input.Operations = []Operation{{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: cookie, Action: action, Generation: generation}}}
		reply := replyV8ProfileMessage(input, [][]byte{nil}, []int32{0}, 0, cephosd.FlagAck|cephosd.FlagOnDisk, false)
		reply.Transaction = req.Transaction
		if err := osdMapsWrite(peer, reply); err != nil {
			t.Fatal(err)
		}
	}
	replyWatch(oldPeer, sent, route, cephosd.WatchRegister, 7)
	watch := <-initial
	if watch.err != nil {
		t.Fatal(watch.err)
	}
	nextRoute := route
	nextRoute.Placement = cloneOSDPlacement(route.Placement)
	nextRoute.Placement.Primary = next.target.ID
	if err := next.preflightWatchReconnect(nextRoute, cookie); err != nil {
		t.Fatal("v9 preflight refused", err)
	}
	for name, edit := range map[string]func(*Request){
		"epoch":   func(r *Request) { r.MapEpoch = 0 },
		"time":    func(r *Request) { r.ModificationTime.Nanoseconds = 1_000_000_000 },
		"pool":    func(r *Request) { r.Placement.PG.Pool++ },
		"primary": func(r *Request) { r.Placement.Primary++ },
	} {
		bad := nextRoute
		bad.Placement = cloneOSDPlacement(nextRoute.Placement)
		edit(&bad)
		before := refOf(c).osdConns().next.Load()
		w, result, err := next.ReconnectWatch(ctx, watch.w, bad)
		if w != nil || !errors.Is(err, cephosd.ErrRequest) || result.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatal(name, "failed preflight submitted or returned wrong cause", result, err)
		}
		if (name == "pool" || name == "primary") && !strings.Contains(err.Error(), "explicit PG and connection primary") {
			t.Fatal(name, err)
		}
		client.Of(c).Mu.Lock()
		unchanged := watch.w.registration.owner == watch.w.WatchStream && watch.w.registration.generation == 7 && watch.w.terminal == nil && (next.watchState == nil || len(next.watchState.streams) == 0)
		client.Of(c).Mu.Unlock()
		if !unchanged {
			t.Fatal("failed preflight consumed old authority")
		}
		nextPeer.requireNoRequest(t, next)
	}
	// Verify the retained owner can still send a control after all refusals.
	pinged := make(chan error, 1)
	go func() { _, err := watch.w.Ping(ctx, route.MapEpoch); pinged <- err }()
	ping := oldPeer.next(t)
	assertReplicatedRequestProfile(t, refOf(c).options.OSDProfile, ping)
	replyWatch(oldPeer, ping, route, cephosd.WatchPing, 7)
	if err := <-pinged; err != nil {
		t.Fatal("old owner lost Ping", err)
	}
	done := startReconnect(ctx, next, watch.w, nextRoute)
	reconnect := nextPeer.next(t)
	assertReplicatedRequestProfile(t, refOf(c).options.OSDProfile, reconnect)
	decoded, err := osdproto.DecodeRequestV9AdmissionTarget(reconnect, refOf(c).options.MaxFrameSize)
	if err != nil || decoded.PG.Seed != nextRoute.Placement.PG.Seed {
		t.Fatal("reconnect lost explicit PG", decoded, err)
	}
	replyWatch(nextPeer, reconnect, nextRoute, cephosd.WatchReconnect, 8)
	got := <-done
	if got.err != nil || got.watch == nil || got.watch.options.RegistrationGeneration != 8 || got.reply.Submission.Transaction != reconnect.Transaction || dials.Load() != 2 {
		t.Fatal("explicit reconnect failed", got, dials.Load())
	}
	if _, err := watch.w.Ping(ctx, route.MapEpoch); !errors.Is(err, ErrWatchSuperseded) {
		t.Fatal("old owner still sends after transfer", err)
	}
	oldPeer.requireNoRequest(t, old)
	nextPeer.requireNoRequest(t, next)
}

func TestOSDRequestV9StartedMutationCancellationAndCloseNeverReplay(t *testing.T) {
	for _, closeConnection := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "close"}[closeConnection], func(t *testing.T) {
			_, o, peer, base, dials := replicatedReplyV8ProfileOpen(t, control.OSDProfileReplicatedPGRequestV9ReplyV8)
			ctx, cancel := context.WithCancel(base)
			defer cancel()
			input := backoffTransportRequest()
			input.Operations = []Operation{{Code: Append, Length: 2, Data: []byte{0, 255}}}
			type result struct {
				reply Reply
				err   error
			}
			done := make(chan result, 1)
			go func() { r, err := o.Request(ctx, input); done <- result{r, err} }()
			sent := peer.next(t)
			assertReplicatedRequestProfile(t, o.client.options.OSDProfile, sent)
			if closeConnection {
				_ = o.Close()
			} else {
				cancel()
			}
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			want := error(context.Canceled)
			if closeConnection {
				want = messenger.ErrClosed
			}
			if !errors.As(got.err, &unknown) || !errors.Is(got.err, want) || got.reply.Submission.Transaction != sent.Transaction || got.reply.Submission.GlobalID != o.globalID || got.reply.Submission.ClientIncarnation != input.ClientIncarnation || got.reply.Submission.MapEpoch != input.MapEpoch || got.reply.Transaction != 0 || len(got.reply.RawFront) != 0 {
				t.Fatal("started outcome/identity lost", got)
			}
			if dials.Load() != 1 {
				t.Fatal("mutation reconnected")
			}
			peer.requireNoRequest(t, o)
		})
	}
}

func assertReplicatedRequestProfile(t *testing.T, profile control.OSDProfile, m message.Message) {
	t.Helper()
	want := uint16(8)
	if profile.RequestV9() {
		want = 9
	}
	if m.Type != ceph.OSDOpMessage || m.Version != want || m.CompatVersion != 3 || m.Transaction == 0 {
		t.Fatal("profile selected another request envelope", profile, m)
	}
	if profile.RequestV9() {
		if len(m.Front) < 94 || !bytes.Equal(m.Front[87:94], []byte{1, 1, 1, 0, 0, 0, 0}) {
			t.Fatal("public v9 did not emit canonical empty OTEL")
		}
		if binary.LittleEndian.Uint64(m.Front[len(m.Front)-8:])&(1<<49|1<<57|1<<58) != (1<<49 | 1<<57 | 1<<58) {
			t.Fatal("v9 fixed features lost")
		}
	}
}

func TestOSDRequestV9ProfileRequestResultsAndNoReplay(t *testing.T) {
	// Same authenticated synthetic transport and signed-result/completion cases
	// as v8; only the explicit request profile differs. Native proof is separate.
	testReplicatedReplyV8RequestResults(t, control.OSDProfileReplicatedPGRequestV9ReplyV8)
}

func TestOSDRequestV9ProfileListPGStrictReplyAndNoFallback(t *testing.T) {
	testReplicatedReplyV8PGListResults(t, control.OSDProfileReplicatedPGRequestV9ReplyV8)
}

func TestOSDRequestV9ProfileAdmissionAndStrictReplySelection(t *testing.T) {
	p := control.OSDProfileReplicatedPGRequestV9ReplyV8
	if p != 3 || !p.Valid() || !p.ReplicatedPG() || !p.ReplyV8() || !p.RequestV9() {
		t.Fatal("fixed v9 enum/capability changed")
	}
	if err := profileRefusal(control.Options{OSDProfile: p}); !errors.Is(err, control.ErrOSDDisabled) {
		t.Fatal(err)
	}
	if err := profileRefusal(control.Options{EnableOSD: true, OSDProfile: p}); err != nil {
		t.Fatal(err)
	}
	o := backoffUnitConnection()
	o.client.options.OSDProfile = p
	r := backoffTransportRequest()
	r.Placement.Primary = o.target.ID
	if err := o.validatePlacement(r); err != nil {
		t.Fatal(err)
	}
	r.Placement = nil
	if err := o.validatePlacement(r); err == nil {
		t.Fatal("v9 accepted missing actual PG")
	}
	o.features = 1<<49 | 1<<57
	m := nativeReplyV8Message(t, "reply-v8-native-success")
	if _, err := o.decodeReply(m); !errors.Is(err, osdproto.ErrFeatures) {
		t.Fatal("v9 request feature substituted reply-v8 capability", err)
	}
	o.features |= 1 << 58
	if _, err := o.decodeReply(m); err != nil {
		t.Fatal("strict v8 native reply refused", err)
	}
	m.Version = 6
	if _, err := o.decodeReply(m); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("v9 profile downgraded reply", err)
	}
}

func TestOSDRequestV9BackoffPGNLSUsesEmptyOIDAndExplicitHash(t *testing.T) {
	o := backoffUnitConnection()
	o.client.options.OSDProfile = control.OSDProfileReplicatedPGRequestV9ReplyV8
	o.backoffState.gateInstalled = true
	point := cephosd.PGCursor{Pool: 7, Hash: 3, Namespace: "tenant", Snap: cephosd.NoSnap}
	block := osdproto.Backoff{PG: osdproto.PG{Pool: 7, Seed: 3}, Shard: -1, MapEpoch: 15, ID: 101, Op: cephosd.BackoffBlock, Begin: point, End: point}
	m, err := osdproto.EncodeBackoff(block, 4096)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := osdproto.DecodeBackoff(m, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.backoffState.accept(o, decoded, o.generation, o.globalID); err != nil {
		t.Fatal(err)
	}
	input := osdproto.PGListRequest{PG: osdproto.PG{Pool: 7, Seed: 3}, ClientInc: 9, MapEpoch: 11, Count: 1, Namespace: "tenant", MaxOutputBytes: osdproto.MinPGListBytes}
	features := uint64(1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<49 | 1<<56 | 1<<57 | 1<<58)
	m, err = osdproto.EncodePGListRequestV9(input, features, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(m); !errors.Is(err, ErrBackoff) {
		t.Fatal("PGNLS point escaped exact head-object range", err)
	}
	for _, edit := range []func(*osdproto.PGListRequest){func(r *osdproto.PGListRequest) { r.Namespace = "unrelated" }, func(r *osdproto.PGListRequest) { r.PG.Seed++ }} {
		r := input
		edit(&r)
		unrelated, err := osdproto.EncodePGListRequestV9(r, features, 4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := o.beforeWriteBackoff(unrelated); err != nil {
			t.Fatal("unrelated PGNLS was blocked or failed to decode", err)
		}
	}
	old, err := osdproto.EncodePGListRequestV8(input, features&^(1<<49), 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.beforeWriteBackoff(old); !errors.Is(err, message.ErrFrame) {
		t.Fatal("v9 backoff fell back to v8 parser", err)
	}
	m.Front = bytes.Clone(m.Front)
	m.Front[93] = 1
	if err := o.beforeWriteBackoff(m); !errors.Is(err, message.ErrFrame) {
		t.Fatal("nonempty trace escaped installed v9 writer gate", err)
	}
}

// An erasure-coded placement is not a request-v9 shape (the v9 codec sends
// only NO_SHARD). The refusal is local and public: it happens before the call
// slot, the MON and the transaction counter, while the reply-v8 profile admits
// the same placements. Synthetic transport only; no native v9 EC request is
// claimed.
func TestOSDRequestV9ProfileRefusesErasurePlacementBeforeSubmission(t *testing.T) {
	placements := map[string]func(*Placement){
		"shard 0":          func(p *Placement) { p.Erasure, p.Shard = true, 0 },
		"nonprimary shard": func(p *Placement) { p.Erasure, p.Shard = true, 2 },
		"primary-first pg_temp": func(p *Placement) {
			p.Erasure, p.Shard, p.PrimaryFirst = true, 2, &PrimaryFirst{PoolSize: 4, NonprimaryShards: 1}
		},
	}
	for name, edit := range placements {
		t.Run(name, func(t *testing.T) {
			o := backoffUnitConnection()
			o.client.options.OSDProfile = control.OSDProfileReplicatedPGRequestV9ReplyV8
			// A foreign owner holds the sole slot and the MON is unstarted, so
			// a refusal that reached either would time out instead.
			o.client.core.Calls = make(chan struct{}, 1)
			o.client.core.Calls <- struct{}{}
			r := backoffTransportRequest()
			r.Placement.Primary = o.target.ID
			edit(r.Placement)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result, err := o.Request(ctx, r)
			if !errors.Is(err, cephosd.ErrOperation) || result.Submission.Transaction != 0 || o.client.osdConns().next.Load() != 0 || len(o.client.core.Calls) != 1 {
				t.Fatal("v9 erasure placement passed local preflight", err, result.Submission.Transaction, o.client.osdConns().next.Load(), len(o.client.core.Calls))
			}
			o.client.options.OSDProfile = control.OSDProfileReplicatedPGReplyV8
			if err := o.validatePlacement(r); err != nil {
				t.Fatal("reply-v8 profile refused its erasure placement", err)
			}
		})
	}

	// On a live v9 session the refused request sends nothing, and the next
	// replicated request is the first frame and takes the first TID.
	_, o, peer, ctx, _ := replicatedReplyV8ProfileOpen(t, control.OSDProfileReplicatedPGRequestV9ReplyV8)
	r := backoffTransportRequest()
	r.Placement.Primary = o.target.ID
	r.Operations = []Operation{{Code: Stat}}
	erasure := r
	erasure.Placement = &Placement{PG: r.Placement.PG, Primary: r.Placement.Primary, Erasure: true, Shard: 0}
	if result, err := o.Request(ctx, erasure); !errors.Is(err, cephosd.ErrOperation) || result.Submission.Transaction != 0 {
		t.Fatal("live v9 session sent an erasure placement", err, result.Submission)
	}
	pending, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _, _ = o.Request(pending, r) }()
	m := peer.next(t)
	if m.Type != 42 || m.Version != 9 || m.Transaction != 1 || int8(m.Front[23]) != -1 {
		t.Fatal("first frame after the refusal is not the replicated v9 request", m.Type, m.Version, m.Transaction, m.Front[23])
	}
}
