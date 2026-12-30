package integration_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestCephMonPoolStatsIntegration compares the MON's object count with
// rados_ioctx_pool_stat after three verified writes. Allow the MGR to report
// them, check the unscaled byte sum and require an unknown name to be absent.
// Every counter and store field must equal the pool's entry in the MGR's PG
// dump, which BlueStore OSDs fill with per-pool store reports.
// A client granted only the fsid command gets no reply and can still use it.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore
//scenario:covers CLIENT to MON/MGR
func TestCephMonPoolStatsIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	createOwnedPools(t, ctx, base, 1)
	payload := []byte("pool statistics")
	for _, object := range []string{"stats-a", "stats-b", "stats-c"} {
		poolSeed(t, ctx, 1, object, "", payload, nil)
	}
	deadline := time.Now().Add(120 * time.Second)
	var name string
	for {
		var dump struct {
			Pool *struct {
				Sum           map[string]int64 `json:"stat_sum"`
				Store         map[string]int64 `json:"store_stats"`
				NumStoreStats int32            `json:"num_store_stats"`
			} `json:"pool_stats"`
		}
		native := nativePoolResult(t, ctx, "poolstats", nil, &dump)
		name = native.Pool
		const absent = "ceph-msgr-absent-pool"
		got, err := c.PoolStats(ctx, []string{absent, name})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := got.Pools[absent]; ok {
			t.Fatal("unknown pool returned")
		}
		stat, ok := got.Pools[name]
		if ok && (len(stat.Raw) < 2 || stat.Raw[0] != 7 || stat.Raw[1] != 5) {
			t.Fatal("expected OSDENC pool_stat_t 7/5")
		}
		if ok && stat.Store == nil {
			t.Fatal("version 7 record without store statistics")
		}
		// The two reads can straddle a report, so differing figures are read again.
		same := ok && dump.Pool != nil && maps.Equal(prototest.ObjectStatSum(stat.Sum), dump.Pool.Sum) &&
			maps.Equal(prototest.StoreStatfs(*stat.Store), dump.Pool.Store) && stat.NumStoreStats == dump.Pool.NumStoreStats
		if same && native.NumObjects == 3 && stat.Objects == 3 && stat.Bytes == int64(3*len(payload)) && got.Version != 0 &&
			stat.Sum.NumWrite >= 3 && stat.NumStoreStats > 0 && stat.Store.Allocated > 0 {
			t.Logf("version=%d per_pool=%t pool_stat_t=%d objects=%d librados=%d bytes=%d writes=%d allocated=%d stores=%d", got.Version, got.PerPool, stat.Raw[0],
				stat.Objects, native.NumObjects, stat.Bytes, stat.Sum.NumWrite, stat.Store.Allocated, stat.NumStoreStats)
			break
		}
		if !pollAgain(deadline, 2*time.Second) {
			t.Fatalf("pool present=%t version=%d librados=%d\n got    %+v store %+v\n native %+v", ok, got.Version, native.NumObjects, stat, stat.Store, dump.Pool)
		}
	}
	options := integrationOptions(t)
	key, err := os.ReadFile(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "configwatch.key"))
	if err != nil {
		t.Fatal(err)
	}
	options.Key, err = ceph.ParseKey(strings.TrimSpace(string(key)))
	if err != nil {
		t.Fatal(err)
	}
	options.Identity = "client.configwatch"
	options.EnableOSD = true
	restricted, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(restricted)
	wait, stop := context.WithTimeout(ctx, 4*time.Second)
	_, err = restricted.PoolStats(wait, []string{name})
	stop()
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected silence without pg read", err)
	}
	result, err := restricted.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"fsid","format":"json"}`)})
	if err != nil || result.Code != 0 {
		t.Fatal("restricted command after timeout", result.Code, err)
	}
}
