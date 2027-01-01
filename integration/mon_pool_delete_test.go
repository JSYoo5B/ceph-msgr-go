package integration_test

import (
	"context"
	"errors"
	"maps"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestCephMonPoolDeleteIntegration deletes pools by their numeric ID and reads
// the OSD maps through librados. A pool that the MON may not delete stays, with
// a negative code. A pool named delete, the name that the native Objecter puts
// into its own request, does not suppress the deletion. The map of the returned
// epoch is the first one without the pool. An old ID never affects the pool that
// took over the name, and an ID without a pool is answered with 0. A deletion
// whose reply is lost has an unknown outcome although the MON executed it.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore
//scenario:covers CLIENT to MON/MGR
func TestCephMonPoolDeleteIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	type poolNames struct {
		Epoch uint32           `json:"epoch"`
		Names map[int64]string `json:"pool_names"`
	}
	nativePools := func(epoch uint32) poolNames { // 0 is the current map
		t.Helper()
		input := map[string]any{}
		if epoch != 0 {
			input["epoch"] = epoch
		}
		var found poolNames
		nativePoolResult(t, ctx, "poolids", input, &found)
		if found.Epoch == 0 || len(found.Names) == 0 {
			t.Fatal("native pool list", found)
		}
		return found
	}
	unchanged := func(before map[int64]string) {
		t.Helper()
		if after := nativePools(0).Names; !maps.Equal(before, after) {
			t.Fatalf("native pools changed: %v -> %v", before, after)
		}
	}
	deletePool := func(id int64) (control.PoolOpResult, error) {
		return c.PoolOp(ctx, control.PoolOpRequest{Pool: uint32(id), Op: control.PoolDelete})
	}
	refused := func(what string, id int64) {
		t.Helper()
		before := nativePools(0).Names
		result, err := deletePool(id)
		var server *control.PoolOpError
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -cephEPERM || result.Code != -cephEPERM || result.Epoch == 0 {
			t.Fatal(what, "expected EPERM", result, err)
		}
		unchanged(before)
	}

	pools := createOwnedPools(t, ctx, base, 1, 2)
	first, second := pools.ids[1], pools.ids[2]
	name := nativePools(0).Names[first]
	refused("deletion without mon_allow_pool_delete", first)
	restore := osdRoleConfig(t, ctx, c, "mon", "mon_allow_pool_delete", "true")
	t.Cleanup(restore)
	adminCommand(t, ctx, c, map[string]any{"prefix": "osd pool set", "pool": name, "var": "nodelete", "val": "true"})
	refused("deletion of a nodelete pool", first)
	adminCommand(t, ctx, c, map[string]any{"prefix": "osd pool set", "pool": name, "var": "nodelete", "val": "false"})

	const objecterName = "delete"
	adminCommand(t, ctx, c, map[string]any{"prefix": "osd pool create", "pool": objecterName, "pg_num": 1, "pgp_num": 1})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, c, map[string]any{"prefix": "osd pool rm", "pool": objecterName, "pool2": objecterName, "yes_i_really_really_mean_it": true})
	})
	want := nativePools(0).Names
	if len(want) < 4 {
		t.Fatal("native pools before the deletion", want)
	}
	deleted, err := deletePool(first)
	if err != nil || deleted.Code != 0 || len(deleted.Data) != 0 {
		t.Fatal("deletion while a pool is named delete", deleted, err)
	}
	if previous := nativePools(deleted.Epoch - 1).Names; !maps.Equal(previous, want) {
		t.Fatalf("map before epoch %d: %v, want %v", deleted.Epoch, previous, want)
	}
	delete(want, first)
	if at := nativePools(deleted.Epoch).Names; !maps.Equal(at, want) {
		t.Fatalf("map of epoch %d: %v, want %v", deleted.Epoch, at, want)
	}

	replacement := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 1, "size": base.Replicas, "min_size": base.MinSize, "hashpspool": isReplicatedPGFixtureProfile()})
	if replacement.Pool != name || replacement.PoolID == first {
		t.Fatalf("pool %q with ID %d does not reuse the name %q of ID %d", replacement.Pool, replacement.PoolID, name, first)
	}
	want[replacement.PoolID] = name
	for what, id := range map[string]int64{"the old ID of a reused name": first, "an ID that never existed": 99999} {
		if result, err := deletePool(id); err != nil || result.Code != 0 || result.Epoch < deleted.Epoch {
			t.Fatal(what, result, err)
		}
		unchanged(want)
	}

	options := integrationOptions(t)
	options.EnableOSD = true
	options.KeepaliveInterval, options.KeepaliveTimeout = 200*time.Millisecond, 2*time.Second
	var armed atomic.Bool
	dial := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		// Only the armed connection loses its replies. The next one reads freely.
		return &testcluster.LostReplyConn{Conn: conn, Armed: &armed, Closed: make(chan struct{}), SignalBlocked: func() { armed.Store(false) }}, nil
	}
	losing, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(losing)
	armed.Store(true)
	result, err := losing.PoolOp(ctx, control.PoolOpRequest{Pool: uint32(second), Op: control.PoolDelete})
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal("a deletion with a lost reply is not an unknown outcome", result, err)
	}
	delete(want, second)
	deadline := time.Now().Add(60 * time.Second)
	for !maps.Equal(nativePools(0).Names, want) {
		if !pollAgain(deadline, time.Second) {
			t.Fatalf("native pools after the lost reply: %v, want %v", nativePools(0).Names, want)
		}
	}
	// The caller may ask again by itself on the recovered session.
	again, err := losing.PoolOp(ctx, control.PoolOpRequest{Pool: uint32(second), Op: control.PoolDelete})
	if err != nil || again.Code != 0 {
		t.Fatal("deletion on the recovered session", again, err)
	}
	unchanged(want)
	t.Logf("pool %d deleted in epoch %d beside a pool named %q; its name moved to pool %d; pool %d deleted with a lost reply",
		first, deleted.Epoch, objecterName, replacement.PoolID, second)
}
