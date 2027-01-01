package integration_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// erasureOptimizedAccepts reports whether the cluster's optimized erasure-coded
// pools accept what Tentacle refuses there with -EOPNOTSUPP: OMAP writes, a copy
// of an object with OMAP, and class methods that read object data. Umbrella
// does (determined from Ceph v21.2.2 src/osd/osd_types.h supports_omap,
// src/mon/OSDMonitor.cc and src/osd/PrimaryLogPG.cc). A pool without
// optimizations refuses all of them on every release.
func erasureOptimizedAccepts() bool { return testcluster.RunsCeph(21) }

// An erasure-coded pool (k=2, m=1, OSD failure domain, overwrites enabled)
// makes MON and OSDs require CRUSH_V2 from every client. Object I/O to it goes
// to the PG primary with that primary's shard in spg_t (replicated-PG
// profiles) or with the raw hash the OSD maps itself (object-hash profile).
// The independent native client observes every result. OMAP SETVALS is
// refused with -EOPNOTSUPP, except by an optimized pool of Umbrella, where the
// entries and the header must equal those of a native write. A request with
// NO_SHARD or another shard is never answered, so it ends as an unknown outcome. A watch receives a NOTIFY
// from a second client and its ACK completes the notify. Not verified: pools
// on MSR rules, partial or direct shard reads, and replica (shard) reads. A
// balanced read routed to a non-primary shard asserts the OSD's EC read
// pipeline in the pinned release, so the client refuses BalanceReads and
// LocalizeReads for an erasure-coded placement before submission
// (TestCephOSDErasureOptimizedK2M2UnsupportedOperationsIntegration); the
// object-hash profile names no placement, so nothing is refused there.
//
//scenario:covers CLIENT to OSD
func TestCephOSDErasureIntegration(t *testing.T) { erasureScenario(t, erasureK2M1, false, "") }

// Tentacle's optimized EC (allow_ec_optimizations) changes the OSD write and
// read paths, makes the non-first data shards ineligible as primary and stores
// pg_temp primary-first. None of that is on this client's wire: the caller's
// placement still names the primary and its shard, so the same cases apply.
//
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 20) // earlier releases have no optimized pools
	erasureScenario(t, erasureK2M1, true, "")
}

// The same cases on a pool whose k=2,m=1 profile names the jerasure plugin
// instead of Tentacle's default isa: the encoding is inside the OSDs, so the
// client's requests and the native observations are the same.
//
//scenario:covers CLIENT to OSD
func TestCephOSDErasureJerasureIntegration(t *testing.T) {
	erasureScenario(t, erasureK2M1, false, "jerasure")
}

// The first wider width: an isa k=2,m=2 pool on the four-OSD topology, with
// no optimizations and no faults. Size, min_size, acting set, primary shard
// and control shard all come from the native pool and map, not from k=2,m=1.
// min_size 3 is k + min(1, m-1) (OSDMonitor::prepare_pool_size, v20.2.4).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to OSD
func TestCephOSDErasureK2M2Integration(t *testing.T) { erasureScenario(t, erasureK2M2, false, "isa") }

// The optimized isa k=2,m=2 pool on the four-OSD topology, without faults:
// the native map must report nonprimary shard {1} for size 4, and the native
// primary must hold a primary-eligible shard before any Go I/O.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2Integration(t *testing.T) {
	erasureScenario(t, erasureK2M2, true, "isa")
}

// The optimized k=2,m=2 pool with the jerasure plugin (technique
// reed_sol_van, the jerasure technique pinned
// ErasureCodeJerasure::ErasureCodeJerasure marks optimization-capable)
// instead of the cluster default isa. Encoding stays inside the OSDs: the
// native profile must name jerasure, and the requests and observations are
// those of the isa pool.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2JerasureIntegration(t *testing.T) {
	erasureScenario(t, erasureK2M2, true, "jerasure")
}

// An optimized isa k=3,m=1 pool on the four-OSD topology: size 4, min_size
// 3 and nonprimary shards {1,2}, the first width with more than one shard
// that may not lead, all read back from the native map before any Go I/O.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1Integration(t *testing.T) {
	erasureScenario(t, erasureK3M1, true, "isa")
}

// The default baseline of the six-OSD topology: an optimized isa k=4,m=2
// pool, size 6, min_size 5 (k + min(1, m-1)) and nonprimary shards
// {1,2,3}, all read back from the native map before any Go I/O.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2Integration(t *testing.T) {
	erasureScenario(t, erasureK4M2, true, "isa")
}

func erasureScenario(t *testing.T, width erasureWidth, optimized bool, plugin string) {
	if !nativeProfile().blueStore(width.topology) {
		t.Skipf("%s with overwrites needs the BlueStore OSD topology %q", width, width.topology)
	}
	fixture, request, hash := osdFixture, osdObjectRequest, false
	if isReplicatedPGFixtureProfile() {
		fixture, request, hash = replicatedPGFixture, replicatedPGRequest, true
	}
	c, _, base, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		r := nativePool(t, cleanup, "cleanup", nil)
		if !r.PoolsRemoved {
			t.Error("owned erasure-coded pool was not removed")
		}
		if slices.Contains(r.ECProfilesRemaining, width.profile) {
			t.Error("owned erasure-code profile was not removed", width.profile)
		}
	})
	pg := 1
	if hash {
		pg = 8
	}
	created := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": pg, "hashpspool": hash, "erasure": true, "width": width.name, "optimized": optimized, "plugin": plugin})
	if created.PoolType != 3 || created.Size != width.size() || created.ECOptimized != optimized || created.Width != width.name || created.ErasureCodeProfile != width.profile {
		t.Fatal("native pool is not the requested erasure-coded shape", width, created.PoolType, created.Size, created.ECOptimized, created.Width, created.ErasureCodeProfile)
	}
	facts := erasurePoolMapFacts(t, ctx, c, created, width, optimized)
	profiles := map[string]string{}
	for _, name := range []string{width.profile, "default"} {
		got, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd erasure-code-profile get","name":"` + name + `","format":"json"}`)})
		var profile struct {
			Plugin string `json:"plugin"`
		}
		if err != nil || json.Unmarshal(got.Data, &profile) != nil {
			t.Fatal("native erasure-code profile", name, err)
		}
		profiles[name] = profile.Plugin
	}
	if want := cmp.Or(plugin, profiles["default"]); profiles[width.profile] != want {
		t.Fatalf("owned profile plugin %q, expected %q", profiles[width.profile], want)
	}
	t.Logf("EC pool %d %s plugin=%s (cluster default %s) optimized=%v size=%d min_size=%d nonprimary shards %s rule %s owned OSDs %v",
		created.PoolID, width, profiles[width.profile], profiles["default"], optimized, facts.size, facts.minSize, created.NonprimaryShards, created.CrushRule, facts.owned)

	t.Run("admission with an erasure-code rule present", func(t *testing.T) {
		options := integrationOptions(t)
		options.EnableOSD = true
		if hash {
			options.OSDProfile = replicatedPGFixtureOSDProfile(t)
		}
		fresh, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal("MON admission refused the client", err)
		}
		defer cleanuptest.Close(fresh)
		o := mutationConnection(t, fresh, ctx, base)
		defer cleanuptest.Close(o)
		if _, err := o.Request(ctx, request(base, osd.Operation{Code: osd.Stat})); err != nil {
			t.Fatal("replicated-pool I/O after the EC rule appeared", err)
		}
	})

	const object = "erasure-object"
	route := poolPlace(t, ctx, 1, object, "")
	if route.PoolType != 3 || route.Shard < 0 || len(route.Acting) != facts.size || route.Acting[route.Shard] != route.ID {
		t.Fatalf("native EC placement differs: %+v", route)
	}
	controlShard := facts.checkPlacement(t, route)
	t.Logf("native placement epoch %d pg %s acting %v up %v primary osd.%d shard %d (control shard %d)",
		route.Epoch, route.PGID, route.Acting, route.Up, route.ID, route.Shard, controlShard)
	o := mutationConnection(t, c, ctx, route)
	defer cleanuptest.Close(o)
	send := func(timeout time.Duration, edit func(*osd.Request), ops ...osd.Operation) (osd.Reply, error) {
		r := request(route, ops...)
		if ops[0].Code != osd.Read && ops[0].Code != osd.Stat && ops[0].Code != osd.GetXattr && ops[0].Code != osd.Checksum {
			r.ModificationTime = osd.Time{Seconds: 1700002000}
		}
		if edit != nil {
			edit(&r)
		}
		callCtx, stop := context.WithTimeout(ctx, timeout)
		defer stop()
		return o.Request(callCtx, r)
	}
	must := func(t *testing.T, name string, ops ...osd.Operation) osd.Reply {
		t.Helper()
		reply, err := send(30*time.Second, nil, ops...)
		if err != nil {
			t.Fatal(name, err)
		}
		return reply
	}
	native := func() nativeXattrSnapshot { return poolObserve(t, ctx, 1, object, "", "") }
	payload := make([]byte, 10000)
	for i := range payload {
		payload[i] = byte(i*7 + i/251)
	}
	want := bytes.Clone(payload)

	t.Run("object I/O matches the native client", func(t *testing.T) {
		reply := must(t, "writefull", osd.Operation{Code: osd.WriteFull, Length: uint64(len(payload)), Data: payload})
		if reply.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatal("writefull lacks ONDISK")
		}
		if n := native(); !bytes.Equal(n.Data, want) || n.Version != reply.UserVersion {
			t.Fatal("native bytes/version after writefull differ", n.Version, reply.UserVersion)
		}
		read := must(t, "read", osd.Operation{Code: osd.Read, Offset: 100, Length: 5000})
		if !bytes.Equal(read.Operations[0].Data, want[100:5100]) {
			t.Fatal("partial read differs")
		}
		patch := bytes.Repeat([]byte{0xee, 0x11}, 50)
		must(t, "partial overwrite", osd.Operation{Code: osd.Write, Offset: 3000, Length: uint64(len(patch)), Data: patch})
		copy(want[3000:], patch)
		tail := []byte("erasure tail\x00\xff")
		must(t, "append", osd.Operation{Code: osd.Append, Length: uint64(len(tail)), Data: tail})
		want = append(want, tail...)
		must(t, "setxattr", osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: "ec-attr"}, Data: []byte{0, 0xff, 'E'}})
		got := must(t, "getxattr", osd.Operation{Code: osd.GetXattr, Xattr: osd.XattrInput{Name: "ec-attr", MaxOutputBytes: 64}})
		if !bytes.Equal(got.Operations[0].Data, []byte{0, 0xff, 'E'}) {
			t.Fatal("getxattr differs", got.Operations[0].Data)
		}
		n := native()
		if !bytes.Equal(n.Data, want) || xattrInventory(n)["ec-attr"] != string([]byte{0, 0xff, 'E'}) {
			t.Fatal("native state after overwrite, append and xattr differs")
		}
		stat := must(t, "stat", osd.Operation{Code: osd.Stat})
		if len(stat.Operations[0].Data) < 8 || uint64(stat.Operations[0].Data[0])|uint64(stat.Operations[0].Data[1])<<8 != uint64(len(want)) {
			t.Fatal("stat size differs", stat.Operations[0].Data)
		}
		must(t, "truncate", osd.Operation{Code: osd.Truncate, Offset: 4000})
		if n := native(); !bytes.Equal(n.Data, want[:4000]) {
			t.Fatal("native bytes after truncate differ", len(n.Data))
		}
		// The EC primary answers a checksum after an asynchronous read.
		checksum := func(length uint64) osd.OperationResult {
			return must(t, "checksum", osd.Operation{Code: osd.Checksum, Length: length, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, Seed: 0xffffffff, WholeObject: length == 0}}).Operations[0]
		}
		if whole, bounded := checksum(0), checksum(4000); whole.Length != 4000 || len(whole.Checksum.Values) != 1 || !slices.Equal(whole.Checksum.Values, bounded.Checksum.Values) {
			t.Fatal("whole-object checksum differs from the checksum of its extent", whole, bounded)
		}
	})

	if optimized && erasureOptimizedAccepts() {
		t.Run("OMAP matches the native client", func(t *testing.T) {
			const mirror, header = object + "-native", "echeader"
			set := ecOmapSet("k", []byte{0, 0xff, 'v'})
			before := poolOmapState(t, ctx, 1, object)
			reply := must(t, "OMAP write", ecOmapHeader(header).op, set.op)
			if n := nativeOpWrite(t, ctx, mirror, []ecOp{ecWriteFull(before.Data), set}); *n.NativeOp.Aggregate != 0 {
				t.Fatal("the native OMAP write was refused", *n.NativeOp.Aggregate)
			}
			nativeOmapHeader(t, ctx, mirror, header)
			after, native := poolOmapState(t, ctx, 1, object), poolOmapState(t, ctx, 1, mirror)
			want := ecHead{data: before.Data, attrs: callXattrs(before), omap: map[string][]byte{"k": {0, 0xff, 'v'}}, header: []byte(header)}
			checkECHead(t, "Go", after, want)
			if after.Version != reply.UserVersion || !sameOmap(t, after, native) {
				t.Fatalf("user version %d (reply %d), or the entries and header differ from the native write", after.Version, reply.UserVersion)
			}
		})
	} else {
		t.Run("OMAP is refused by an erasure-coded pool", func(t *testing.T) {
			_, err := send(30*time.Second, nil, osd.Operation{Code: osd.SetOmapValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "k", Value: []byte("v")}}}})
			var server *osd.Error
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -95 {
				t.Fatal("OMAP write on an EC pool was not the known refusal -EOPNOTSUPP", err)
			}
		})
	}

	if hash {
		t.Run("the OSD requires the primary's shard", func(t *testing.T) {
			for name, edit := range map[string]func(*osd.Request){
				"NO_SHARD":    func(r *osd.Request) { r.Placement.Erasure, r.Placement.Shard = false, 0 },
				"other shard": func(r *osd.Request) { r.Placement.Shard = controlShard },
			} {
				reply, err := send(5*time.Second, edit, osd.Operation{Code: osd.Read, Length: 16})
				t.Logf("%s: code=%d err=%v", name, reply.Code, err)
				if err == nil {
					t.Fatal("a read with the wrong shard succeeded", name)
				}
			}
			// An OSD silently discards a request older than its PG's
			// interval, so the refusals count only if the interval in which
			// the placement was read held around them.
			if err := erasurePGState(t, ctx, object).heldSince(route); err != nil {
				t.Fatal("the interval of the placement did not hold around the wrong-shard reads, so their refusals are unattributed:", err)
			}
		})
	}

	t.Run("watch and notify across clients on an EC object", func(t *testing.T) {
		watchRequest := request(route)
		w, _, err := o.WatchObject(ctx, watchRequest, osd.WatchOptions{TimeoutSeconds: 30})
		if err != nil {
			t.Fatal("watch", err)
		}
		defer cleanuptest.Close(w)
		// The notifier is a second client with its own session to the primary.
		options := integrationOptions(t)
		options.EnableOSD = true
		if hash {
			options.OSDProfile = replicatedPGFixtureOSDProfile(t)
		}
		notifier, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(notifier)
		no := mutationConnection(t, notifier, ctx, route)
		defer cleanuptest.Close(no)
		payload := []byte{0, 0xff, 'e', 'c'}
		n, _, err := no.NotifyObject(ctx, request(route), payload, osd.WatchOptions{TimeoutSeconds: 10})
		if err != nil {
			t.Fatal("notify", err)
		}
		defer cleanuptest.Close(n)
		event, err := w.Next(ctx)
		if err != nil || !bytes.Equal(event.Payload, payload) || event.Cookie != w.Cookie() || event.NotifierGlobalID != notifier.Snapshot().GlobalID {
			t.Fatal("notification from the other client", event, err)
		}
		if _, err := w.Acknowledge(ctx, route.Epoch, event, []byte("ack")); err != nil {
			t.Fatal("acknowledge", err)
		}
		done, err := n.Next(ctx)
		if err != nil || done.ReturnCode != 0 || len(done.Replies) != 1 || !bytes.Equal(done.Replies[0].Data, []byte("ack")) || len(done.Missed) != 0 {
			t.Fatal("notify completion", done, err)
		}
	})

	t.Run("delete", func(t *testing.T) {
		must(t, "delete", osd.Operation{Code: osd.Delete})
		if n := native(); n.Code != -2 {
			t.Fatal("object survived the delete", n.Code)
		}
	})
}
