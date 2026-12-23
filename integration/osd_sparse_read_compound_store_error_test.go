package integration_test

import (
	"bytes"
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"reflect"
	"testing"
	"time"
)

// TestCephOSDSparseReadCompoundPrimaryStoreErrorIntegration sends the
// SPARSE_READ and READ compound librbd sends for an object read to the
// primary of a clean three-replica BlueStore PG whose own copy of the object
// returns -EIO (Ceph v20.2.4). The error comes from the pinned test hook
// injectdataerr on the primary, which BlueStore honours only with
// bluestore_debug_inject_read_err set on that OSD (src/osd/OSD.cc
// TestOpsSocketHook::test_ops, src/os/bluestore/BlueStore.cc read and readv);
// the option is set for the test and removed and read back afterwards.
//
// On a replicated primary do_sparse_read and do_read turn -EIO into
// rep_repair_primary_object, which parks the request after it started,
// marks the primary's copy missing, repairs it from a replica and runs the
// vector again once the object is readable (src/osd/PrimaryLogPG.cc). The
// client therefore gets one attempt-0 reply to the request's transaction ID,
// with every per-op union, result, extent map and byte equal to the pinned
// rados mapext map and the native bytes read before the inject, and no
// per-op error. Positive controls: the request's own entry in the primary's
// op history shows "started", then "waiting for missing object", then a new
// start, and the PG's num_objects_repaired rises by exactly one. The repair
// replaces the primary's copy, which drops the injected error, so the next
// compound on the same connection is not parked and gets the next
// transaction ID. Afterwards the PG is active+clean, a fresh session reads
// the same compound, and the native map and bytes are unchanged.
//
// Not verified: a store error with no other copy (the request stays parked
// until the object is found or marked lost), an error on a replica, and
// metadata errors (injectmdataerr), whose effect depends on the OSD's object
// context cache.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdsparsereadcompoundprimarystoreerror key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8
//scenario:row osd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdsparsereadcompoundprimarystoreerror key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to OSD
//fixture:isolated sets bluestore_debug_inject_read_err on one OSD and injects a repaired data error; config rm restores it
func TestCephOSDSparseReadCompoundPrimaryStoreErrorIntegration(t *testing.T) {
	if !nativeProfile().blueStore("3") || !isReplicatedPGFixtureProfile() {
		t.Skip("requires three BlueStore replicas and a replicated-PG profile")
	}
	c, _, base, _ := replicatedPGFixture(t)
	if base.PoolType == 3 {
		t.Skip("the SPARSE_READ compound and the repair path are replicated only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1)
	const subject = "store-error-subject"
	route := poolPlace(t, ctx, 1, subject, "")
	if route.PoolType != 1 || route.ID != route.PrimaryID || len(route.Acting) != 3 {
		t.Fatal("store-error target is not a healthy three-replica placement", route)
	}
	o := mutationConnection(t, c, ctx, route)
	defer cleanuptest.Close(o)
	for i, offset := range []uint64{0, 0x10000, 0x24000} {
		write := osd.Operation{Code: osd.Write, Offset: offset, Length: 64, Data: bytes.Repeat([]byte{'e', byte(i), 0, 255}, 16)}
		q := pools.request(route, write)
		q.ModificationTime = osd.Time{Seconds: 1700013000 + uint32(i)}
		if reply, err := o.Request(ctx, q); err != nil || reply.Code != 0 {
			t.Fatal("owned subject write", offset, reply.Code, err)
		}
	}
	waitOSDFixtureClean(t, ctx, base)
	model := poolSparseMapAt(t, ctx, subject, "")
	if model.SparseMap.Code != 0 || len(model.SparseMap.Full) == 0 {
		t.Fatal("native subject map is empty", model.SparseMap.Code, model.SparseMap.Full)
	}
	stats := func() readFault {
		return readFaultRun(t, ctx, map[string]any{"action": "pgstats", "osd": route.ID, "pgid": route.PGID})
	}
	before := stats()
	if before.State != "active+clean" {
		t.Fatalf("the subject's PG is %q before the inject; the repair path needs a clean PG", before.State)
	}
	sr := func(offset, length uint64) osd.Operation {
		return osd.Operation{Code: osd.SparseRead, Offset: offset, Length: length, SparseRead: osd.SparseReadInput{MaxOutputBytes: uint32(length) + 4096}}
	}
	librbd := []osd.Operation{sr(0, 0x10000), {Code: osd.Read, Offset: 0x10000, Length: 0x1000}, sr(0x11000, 0x20000)}
	served := func(t *testing.T, conn *osd.Connection, label string) osd.Reply {
		t.Helper()
		call, stop := context.WithTimeout(ctx, 90*time.Second)
		defer stop()
		reply, err := conn.Request(call, pools.request(route, librbd...))
		m := model.SparseMap
		if err != nil || reply.Code != 0 || len(reply.Operations) != len(librbd) || reply.RetryAttempt != 0 || reply.Object != subject ||
			reply.Submission.Transaction == 0 || reply.Transaction != reply.Submission.Transaction || reply.UserVersion != m.State.Version {
			t.Fatal(label, "compound not served once with the native version", reply.Code, reply.RetryAttempt, reply.UserVersion, m.State.Version, err)
		}
		var raw []byte
		for i, op := range librbd {
			got := reply.Operations[i]
			length, extents, want := sparseReadCompoundExpect(op, m.Full, m.State.Data)
			if got.Code != op.Code || got.Result != 0 || got.Offset != op.Offset || got.Length != length || got.PayloadLength != uint32(len(got.Data)) {
				t.Fatal(label, "per-op union/result differs from the native model", i, got.Length, length, got.Result)
			}
			if op.Code == osd.Read && !bytes.Equal(got.Data, want) ||
				op.Code == osd.SparseRead && (!reflect.DeepEqual(got.SparseRead.Extents, extents) || !bytes.Equal(got.SparseRead.Data, want)) {
				t.Fatal(label, "per-op map or bytes differ from the native map and bytes", i)
			}
			raw = append(raw, got.Data...)
		}
		if !bytes.Equal(reply.RawData, raw) {
			t.Fatal(label, "per-op payloads do not partition the raw reply data")
		}
		return reply
	}

	enableReadErrors(t, ctx, route.ID)
	injectDataError(t, ctx, route.ID, subject, -1)
	repaired := served(t, o, "repaired")
	op := historicOp(t, ctx, route.ID, subject, repaired.Submission)
	if err := parkedThenRun(op.Events, true); err != nil {
		t.Fatalf("osd.%d %s: %v", route.ID, op.Description, err)
	}
	waitOSDFixtureClean(t, ctx, base)
	after := stats()
	if after.State != "active+clean" || after.Repaired != before.Repaired+1 {
		t.Fatalf("the PG is %q with %d repaired objects; want active+clean with %d", after.State, after.Repaired, before.Repaired+1)
	}
	t.Logf("osd.%d parked %s (%q) and repaired its copy: num_objects_repaired %d -> %d", route.ID, op.Reqid, op.Events, before.Repaired, after.Repaired)
	next := served(t, o, "after the repair")
	if next.Transaction != repaired.Transaction+1 {
		t.Fatal("the next compound did not get the next transaction ID", repaired.Transaction, next.Transaction)
	}
	if err := notParked(historicOp(t, ctx, route.ID, subject, next.Submission).Events); err != nil {
		t.Fatal("the compound after the repair:", err)
	}
	if err := o.Close(); err != nil {
		t.Fatal("close original OSD connection", err)
	}
	fresh := mutationConnection(t, c, ctx, route)
	if fresh == o {
		t.Fatal("reopened the original OSD connection")
	}
	served(t, fresh, "fresh session")
	_ = fresh.Close()
	if now := poolSparseMapAt(t, ctx, subject, ""); !reflect.DeepEqual(now.SparseMap.State, model.SparseMap.State) || !reflect.DeepEqual(now.SparseMap.Full, model.SparseMap.Full) {
		t.Fatal("the repair or the reads changed the native head")
	}
}
