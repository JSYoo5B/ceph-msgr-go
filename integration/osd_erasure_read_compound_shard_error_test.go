package integration_test

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"
)

// TestCephOSDErasureOptimizedK2M2ReadCompoundShardErrorIntegration sends
// read-only compounds to the primary of an optimized isa k=2,m=2 PG, on the
// four-OSD BlueStore topology, while shard reads fail with -EIO (Ceph
// v20.2.4). Each failure is the pinned test hook injectdataerr for one shard
// of the head on the OSD that holds it, which BlueStore honours only with
// bluestore_debug_inject_read_err set on that OSD (src/osd/OSD.cc
// TestOpsSocketHook::test_ops, src/os/bluestore/BlueStore.cc read). The
// option is set on the four OSDs for the test, and removed and read back
// before the closing reads. The failing shard answers its sub-read with the
// error (ECBackend::handle_sub_read), after the primary sent it.
//
// The pinned EC read inject (injectecreaderr type 0) is not used: on
// v20.2.4 its first failed sub-read reply aborted the primary in
// ECBackend::handle_sub_read_reply with std::out_of_range, on two runs.
//
// Recoverable: data shard 1 fails. The primary reads the remaining shards
// (ECCommon::ReadPipeline::send_all_remaining_reads, src/osd/ECBackend.cc
// handle_sub_read_reply) and decodes, so READ with READ over both data chunks
// equals one native C read op and the seed. Positive control: neither parity
// OSD's op history holds a sub-read of the head before, and one of them does
// after the Go read; a clean read asks only the data shards, and the
// remaining read asks as few shards as the decode needs
// (ECCommon::ReadPipeline::get_remaining_shards).
//
// Unrecoverable: shards 0, 1 and 2 fail, which leaves one shard, fewer than
// k. The failed async read is kept in the operation, the vector runs again
// (OpContext::finish_read) and the READ's ReadFinisher returns -EIO there
// (src/osd/PrimaryLogPG.cc). ASSERT_VER, READ and READ answer the aggregate
// -EIO with ASSERT_VER's result 0, the first READ's -EIO and no output, and
// every per-op result equals the native C read op's under the same errors:
// a mid-vector error the client keeps as the server's code. With the option
// removed the same connection reads the head with the next transaction ID,
// a fresh session reads it, and the native head is unchanged.
//
// Not verified: errors on parity shards only, other widths, a non-optimized
// pool, and osd_read_ec_check_for_errors, which turns a recovered error into
// a failed read.
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8.t-osderasureoptimizedk2m2readcompoundsharderror key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
//fixture:isolated sets bluestore_debug_inject_read_err on the OSDs and injects shard data errors; config rm restores
func TestCephOSDErasureOptimizedK2M2ReadCompoundShardErrorIntegration(t *testing.T) {
	r := startECEpochRun(t, erasureK2M2, 6*time.Minute)
	ctx := r.ctx
	chunk := r.facts.chunk
	size := 2 * 2 * chunk
	if size > 64<<10 || chunk < 16 {
		t.Fatalf("a two-stripe head of %d-byte chunks does not fit the native read-op bound", chunk)
	}
	const object = "ec-shard-error-subject"
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*37 + 11)
	}
	model := seedReadCompound(t, ctx, 1, object, data, map[string][]byte{"a": []byte("alpha")}, nil)
	route, _ := r.healthy(object)
	if route.Shard != 0 || len(route.Acting) != 4 {
		t.Fatal("the subject's primary is not on data shard 0 of four", route)
	}
	var disable []func()
	for _, osdID := range route.Acting {
		disable = append(disable, enableReadErrors(t, ctx, osdID))
	}
	parity := route.Acting[2:]
	o := mutationConnection(t, r.c, ctx, route)
	defer cleanuptest.Close(o)

	t.Run("data-shard-eio-decoded", func(t *testing.T) {
		for _, osdID := range parity {
			if n := ecSubreads(t, ctx, osdID, object); n != 0 {
				t.Fatalf("parity osd.%d already holds %d sub-reads of the head", osdID, n)
			}
		}
		injectDataError(t, ctx, route.Acting[1], object, 1)
		ops := []readCompoundOp{rcRead(0, uint64(size/2)), rcRead(uint64(size/2), uint64(size/2))}
		reply, err := o.Request(ctx, r.request(route, opsOf(ops)...))
		// The OSD publishes completed sub-reads asynchronously. Observe
		// only the original Go request until at least one parity read
		// appears, before the native comparison can add its own reads.
		deadline := time.Now().Add(historicPublish)
		for {
			asked := 0
			for _, osdID := range parity {
				n := ecSubreads(t, ctx, osdID, object)
				t.Logf("parity osd.%d holds %d sub-reads of the head after the Go read", osdID, n)
				asked += n
			}
			if asked > 0 {
				break
			}
			if !pollAgainOrFail(t, ctx, deadline, 500*time.Millisecond, "parity shard request") {
				t.Fatal("no parity shard was asked for the head; the data shard's error was not seen")
			}
		}
		native := nativeReadCompoundRun(t, ctx, 1, object, ops)
		t.Logf("Go %s; native aggregate %d", rcSummary(ops, reply), native.Native.Aggregate)
		checkReadCompound(t, "data-shard-eio", ops, 0, -1, model, reply, err, native)
	})
	var failed osd.Reply
	t.Run("three-shard-eio-mid-vector", func(t *testing.T) {
		injectDataError(t, ctx, route.Acting[0], object, 0)
		injectDataError(t, ctx, route.Acting[2], object, 2)
		ops := []readCompoundOp{rcAssert(model.version), rcRead(0, uint64(size)), rcRead(uint64(chunk), 16)}
		reply, err := o.Request(ctx, r.request(route, opsOf(ops)...))
		native := nativeReadCompoundRun(t, ctx, 1, object, ops)
		failed = reply
		t.Logf("Go %s; native aggregate %d", rcSummary(ops, reply), native.Native.Aggregate)
		var server *osd.Error
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -5 || reply.Code != -5 || native.Native.Aggregate != -5 {
			t.Fatalf("want a known aggregate -EIO in Go and natively, got Go %d (%v), native %d", reply.Code, err, native.Native.Aggregate)
		}
		if len(reply.Operations) != len(ops) || reply.RetryAttempt != 0 || reply.Submission.Transaction == 0 || reply.Transaction != reply.Submission.Transaction || reply.Object != object || len(reply.RawData) != 0 {
			t.Fatal("the failed vector's identity or raw data differs", reply.RetryAttempt, reply.Transaction, reply.Submission.Transaction, len(reply.RawData))
		}
		for i, op := range ops {
			got, n := reply.Operations[i], native.Native.Operations[i]
			if got.Code != op.op.Code || got.PayloadLength != 0 || len(got.Data) != 0 || len(n.Data) != 0 {
				t.Fatalf("op %d reports output after the failure: Go %d bytes, native %d", i, got.PayloadLength, len(n.Data))
			}
			if n.PrvalAvailable && (n.Prval == nil || *n.Prval != got.Result) {
				t.Fatalf("op %d: Go result %d, native %v", i, got.Result, n.Prval)
			}
		}
		if reply.Operations[0].Result != 0 || reply.Operations[1].Result != -5 {
			t.Fatalf("ASSERT_VER %d and the first READ %d; want 0 and -5", reply.Operations[0].Result, reply.Operations[1].Result)
		}
	})
	if t.Failed() {
		return
	}
	for _, off := range disable {
		off()
	}
	next, err := o.Request(ctx, r.request(route, rcRead(0, uint64(size)).op))
	if err != nil || next.Code != 0 || !bytes.Equal(next.Operations[0].Data, data) || next.Transaction != failed.Transaction+1 {
		t.Fatal("without the option the connection does not read the head with the next TID", next.Code, next.Transaction, failed.Transaction, err)
	}
	if err := o.Close(); err != nil {
		t.Fatal("close original OSD connection", err)
	}
	fresh := mutationConnection(t, r.c, ctx, route)
	if fresh == o {
		t.Fatal("reopened the original OSD connection")
	}
	reply, err := fresh.Request(ctx, r.request(route, rcRead(0, uint64(size)).op))
	_ = fresh.Close()
	if err != nil || reply.Code != 0 || !bytes.Equal(reply.Operations[0].Data, data) {
		t.Fatal("a fresh session does not read the seeded head", reply.Code, err)
	}
	if after := poolObserve(t, ctx, 1, object, "", ""); after.Code != 0 || after.Version != model.version || !bytes.Equal(after.Data, data) || after.Seconds != model.seconds || after.Nanos != model.nanos ||
		!sameXattrMaps(rcNativeAttrs(after.Attributes), model.attrs) {
		t.Fatal("the reads changed the native head")
	}
}
