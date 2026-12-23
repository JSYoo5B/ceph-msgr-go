package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCephManifestSetChunkLostReplyIntegration withholds the reply of one
// Go SET_CHUNK between two owned plain replicated pools (slot 1 source, slot 2
// chunk target). The CRC gate recognizes the source name in outgoing MOSDOp
// frames and withholds the whole reply frame for that connection and TID; the
// cancelled wait must be an OutcomeUnknownError with the original submission
// and no resubmission, and the marked-request count covers subject
// transmissions in the observation window.
//
// At the pinned handler the target reference is taken through cls_cas before
// the source transaction, and the reply follows the source commit
// (ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc), so a withheld reply
// already stands for an applied mutation. Independent native reads must find
// the source's bytes, user version and mtime unchanged (SET_CHUNK is not a
// user modification) and the target holding exactly this source's by_object
// reference, before and after the cancellation. The target reference alone
// would also pass if only the increment ran, so teardown deletes the source
// once and requires the target to disappear: only a committed chunk manifest
// releases the last reference on DELETE, while a plain source would leave the
// target referenced and the poll would expire.
//
// Not verified live: lost replies of SET_REDIRECT and UNSET_MANIFEST (the
// synthetic transport tests cover the client path), other profiles, multiple
// OSDs and crash durability.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-manifestsetchunklostreply key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6
//scenario:covers CLIENT to OSD
//fixture:shareable only owned pools change; checked cleanup removes them and restores mon_allow_pool_delete
func TestCephManifestSetChunkLostReplyIntegration(t *testing.T) {
	const source, target = "set-chunk-lost-reply", "set-chunk-lost-target"
	const length = 8
	setupClient, _, base, _ := osdFixture(t)
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Minute)
	defer stop()
	opts := integrationOptions(t)
	if opts.ConnectionMode != messenger.CRCMode {
		t.Fatal("exact transaction observation requires the CRC fixture")
	}
	pools := createOwnedPools(t, ctx, base, 1, 2)
	seeded := poolSeed(t, ctx, 1, source, "", setChunkGoSourceData, nil)
	seededTarget := poolSeed(t, ctx, 2, target, "", setChunkGoTargetData, nil)
	route := poolPlace(t, ctx, 1, source, "")
	if route.Pool != pools.ids[1] {
		t.Fatal("native placement pool differs", route.Pool)
	}
	if _, ok := setChunkGoRefsAttr(seededTarget); ok || seeded.Code != 0 || seededTarget.Code != 0 {
		t.Fatal("seeded source or unreferenced target missing")
	}
	setup := mutationConnection(t, setupClient, ctx, route)
	defer cleanuptest.Close(setup)
	want := setChunkGoRefs(pools.ids[1], setChunkGoRef{source, route.Hash})

	// Only the subject uses this gate. Its only OSD request addresses source;
	// its object name in the request front marks the transfer, including any
	// later attempt on another OSD connection opened by this client.
	gate := testcluster.NewOSDReplyGate(true, 4096)
	record := map[string]any{"source_commit": testcluster.FixtureRelease(t).Commit, "profile": "legacy-v6", "opcode": osd.SetChunk,
		"pool_ids": pools.ids, "source_before": seeded, "target_before": seededTarget}
	defer func() {
		record["gate"] = gate.State()
		data, err := json.Marshal(record)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-set-chunk-lost-reply.json"), data)
		}
		if err != nil {
			t.Error("write set-chunk lost-reply receipt", err)
		}
	}()
	dial := opts.DialContext
	opts.EnableOSD = true
	opts.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		_, kind, _ := testcluster.SplitPeer(addr)
		if err == nil && strings.HasPrefix(kind, "osd.") {
			conn = gate.Wrap(conn)
		}
		return conn, err
	}
	client, err := control.Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(client)
	handle := mutationConnection(t, client, ctx, route)
	defer cleanuptest.Close(handle)
	if err := gate.Arm([]byte(source)); err != nil {
		t.Fatal(err)
	}
	request := pools.request(route, osd.Operation{Code: osd.SetChunk, Flags: osd.WithReference,
		Chunk: osd.ChunkInput{SourceLength: length, TargetPool: pools.ids[2], TargetName: target}})
	request.ClientIncarnation = 73
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type callResult struct {
		reply osd.Reply
		err   error
	}
	done := make(chan callResult, 1)
	go func() {
		reply, err := handle.Request(callCtx, request)
		done <- callResult{reply, err}
	}()
	select {
	case <-gate.Held():
	case got := <-done:
		t.Fatal("set-chunk returned before its reply was withheld", got.err)
	case <-ctx.Done():
		t.Fatal("set-chunk reply was never withheld", ctx.Err())
	}
	var held nativeXattrSnapshot
	checkState := func(label string) {
		t.Helper()
		local, chunk := poolObserve(t, ctx, 1, source, "", ""), poolObserve(t, ctx, 2, target, "", "")
		refs, _ := setChunkGoRefsAttr(chunk)
		record[label] = map[string]any{"source": local, "target": chunk, "chunk_refs": refs}
		if !setChunkGoSame(local, seeded) || !setChunkGoTargetHolds(chunk, want, seededTarget.Version) {
			t.Fatalf("%s: source v%d->v%d or target v%d->v%d refs %x (want %x) differ", label, seeded.Version, local.Version, seededTarget.Version, chunk.Version, refs, want)
		}
		if held.Code == 0 && held.Version != 0 && !setChunkGoSame(chunk, held) {
			t.Fatal("target changed after the withheld reply", label, held.Version, chunk.Version)
		}
		held = chunk
	}
	checkState("while_reply_held")
	cancel()
	var got callResult
	select {
	case got = <-done:
	case <-ctx.Done():
		t.Fatal("set-chunk caller did not return after cancellation")
	}
	s := got.reply.Submission
	var unknown *messenger.OutcomeUnknownError
	record["submission"], record["outcome_unknown"], record["canceled"] = s, errors.As(got.err, &unknown), errors.Is(got.err, context.Canceled)
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || s.Transaction == 0 ||
		s.GlobalID == 0 || s.GlobalID != client.Snapshot().GlobalID || s.ClientIncarnation != request.ClientIncarnation ||
		s.MapEpoch != route.Epoch || s.Attempt != 0 || got.reply.Transaction != 0 || len(got.reply.Operations) != 0 {
		t.Fatal("uncertain set-chunk lost its submission identity or exposed a reply", s, got.err)
	}
	if err := gate.CloseHeld(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	time.Sleep(500 * time.Millisecond)
	checkState("after_cancellation")
	record["post_cancel_observation_ns"] = time.Since(start).Nanoseconds()
	state := gate.State()
	if state.Error != "" || !state.Decoded || !state.Bound || state.Transaction == nil || *state.Transaction != s.Transaction ||
		state.Held == nil || state.Held.Connection != state.BoundConnection || state.Held.Transaction != s.Transaction ||
		state.MarkedRequests == nil || *state.MarkedRequests != 1 || len(state.MarkedConnections) != 1 || state.MarkedConnections[0] != state.BoundConnection {
		t.Fatal("withheld set-chunk reply or marked request count differs", state)
	}

	// Teardown, sent once from the setup client: a committed chunk manifest
	// drops its reference after the source DELETE commits, and cls_cas
	// removes the target with its last reference.
	remove := pools.request(route, osd.Operation{Code: osd.Delete})
	remove.ModificationTime = osd.Time{Seconds: setChunkGoUnsetSeconds}
	if r, err := setup.Request(ctx, remove); err != nil || r.Code != 0 || len(r.Operations) != 1 || r.Operations[0].Result != 0 || r.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatalf("owned source deletion failed: %v, code %d", err, r.Code)
	}
	if after := poolObserve(t, ctx, 1, source, "", ""); after.Code != -2 {
		t.Fatal("deleted manifest source still present", after.Code)
	}
	var last nativeXattrSnapshot
	for i := 1; i <= setChunkGoReleasePolls; i++ {
		if last = poolObserve(t, ctx, 2, target, "", ""); last.Code == -2 {
			record["source_absent"], record["last_reference_released"], record["release_polls"] = true, true, i
			t.Logf("set-chunk tid=%d held connection=%d marked=%d; target v%d -> v%d; released after %d observations",
				s.Transaction, state.BoundConnection, *state.MarkedRequests, seededTarget.Version, held.Version, i)
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	refs, _ := setChunkGoRefsAttr(last)
	record["last_target_observation"] = map[string]any{"code": last.Code, "version": last.Version, "chunk_refs": refs}
	t.Fatalf("deleting the source did not release the target's last reference: code %d version %d refs %x", last.Code, last.Version, refs)
}
