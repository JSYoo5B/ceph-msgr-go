package integration_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"
)

func TestErasureShardContents(t *testing.T) {
	if gfMul(0x80, 2) != 0x1d || gfMul(2, 2) != 4 || gfMul(1, 0xa7) != 0xa7 || gfMul(0, 0x53) != 0 {
		t.Fatal("GF(2^8)/0x11d multiplication")
	}
	// Every nonzero element has exactly one inverse.
	for a := 1; a < 256; a++ {
		n := 0
		for b := 1; b < 256; b++ {
			if gfMul(byte(a), byte(b)) == 1 {
				n++
			}
		}
		if n != 1 {
			t.Fatal("element without one inverse", a, n)
		}
	}
	if rows := erasureParityRows(4, 2); !reflect.DeepEqual(rows, [][]byte{{1, 1, 1, 1}, {1, 2, 4, 8}}) {
		t.Fatal("Vandermonde rows", rows)
	}
	// The same vector as the oracle's test: k=2, m=2, two stripes of 4 bytes.
	shards, err := erasureShardContents([]byte{1, 2, 3, 4, 0x80, 6, 7, 0x80}, 2, 2, 4)
	if err != nil || !reflect.DeepEqual(shards, [][]byte{{1, 2, 0x80, 6}, {3, 4, 7, 0x80}, {1 ^ 3, 2 ^ 4, 0x80 ^ 7, 6 ^ 0x80}, {1 ^ 6, 2 ^ 8, 0x80 ^ 14, 6 ^ 0x1d}}) {
		t.Fatal("shard contents", shards, err)
	}
	if xor, err := erasureShardContents([]byte{0, 1, 2, 3, 4, 5}, 3, 1, 6); err != nil || !bytes.Equal(xor[3], []byte{0 ^ 2 ^ 4, 1 ^ 3 ^ 5}) {
		t.Fatal("k=3 m=1 parity", xor, err)
	}
	for _, c := range []struct{ n, k, width int }{{n: 6, k: 2, width: 4}, {n: 0, k: 2, width: 4}, {n: 8, k: 3, width: 8}} {
		if _, err := erasureShardContents(make([]byte, c.n), c.k, 2, c.width); err == nil {
			t.Error("unmodelled layout accepted", c)
		}
	}
	for _, w := range []erasureWidth{erasureK2M2, erasureK3M1, erasureK4M2} {
		for seed := byte(1); seed < 3; seed++ {
			a, b := stripedContent(seed, 2, w.k, 4096), stripedContent(seed+1, 2, w.k, 4096)
			if err := distinctChunks(a, b, w, w.k*4096); err != nil {
				t.Fatal(w, seed, err)
			}
		}
	}
	a := stripedContent(1, 2, 4, 4096)
	if err := distinctChunks(a, a, erasureK4M2, 4*4096); err == nil {
		t.Fatal("identical contents accepted as distinct")
	}
}

func TestCheckShardBytes(t *testing.T) {
	route := osdFixtureOracle{PGID: "4.2", Up: []int32{1, 3, 2, 0}, Acting: []int32{1, 3, 2, 0}, ID: 1, PrimaryID: 1, Epoch: 30, PoolType: 3}
	data, other := stripedContent(1, 2, 2, 8), stripedContent(2, 2, 2, 8)
	contents := map[string][]byte{"native": data, "first": other}
	want := positions(4, "native", nil)
	if err := checkShardBytes(shardBytesReceipt(route, data, erasureK2M2, 16), route, erasureK2M2, 16, contents, want); err != nil {
		t.Fatal(err)
	}
	holed := route
	holed.Up, holed.Acting = []int32{1, crushItemNone, 2, 0}, []int32{1, crushItemNone, 2, 0}
	if err := checkShardBytes(shardBytesReceipt(holed, data, erasureK2M2, 16), holed, erasureK2M2, 16, contents, positions(4, "native", map[int]string{1: ""})); err != nil {
		t.Fatal("an empty position:", err)
	}
	stale := shardBytesReceipt(route, data, erasureK2M2, 16)
	staleShards, _ := erasureShardContents(other, 2, 2, 16)
	stale.Shards[1].Raw, stale.Shards[1].Matches = base64.StdEncoding.EncodeToString(staleShards[1]), []string{"first"}
	digest := sha256.Sum256(staleShards[1])
	stale.Shards[1].SHA256, stale.Shards[1].Length = hex.EncodeToString(digest[:]), len(staleShards[1])
	if err := checkShardBytes(stale, route, erasureK2M2, 16, contents, positions(4, "native", map[int]string{1: "first"})); err != nil {
		t.Fatal("a stale shard:", err)
	}
	for name, c := range map[string]struct {
		change func(*shardBytesSnapshot)
		want   []string
	}{
		"incomplete":           {change: func(s *shardBytesSnapshot) { s.Complete = false }, want: want},
		"overclaim":            {change: func(s *shardBytesSnapshot) { s.ChunksUsedByReads = "established" }, want: want},
		"moved bracket":        {change: func(s *shardBytesSnapshot) { s.After.Epoch = 31 }, want: want},
		"another placement":    {change: func(s *shardBytesSnapshot) { s.Before.Up = []int32{1, 3, 0, 2}; s.After = s.Before }, want: want},
		"another width":        {change: func(s *shardBytesSnapshot) { s.K = 3 }, want: want},
		"another OSD's copy":   {change: func(s *shardBytesSnapshot) { s.Shards[2].Whoami = "3" }, want: want},
		"listed as another":    {change: func(s *shardBytesSnapshot) { id := 0; s.Shards[2].ShardID = &id }, want: want},
		"swapped positions":    {change: func(s *shardBytesSnapshot) { s.Shards[2], s.Shards[3] = s.Shards[3], s.Shards[2] }, want: want},
		"stale bytes":          {change: func(s *shardBytesSnapshot) { *s = stale }, want: want},
		"a disagreeing oracle": {change: func(s *shardBytesSnapshot) { s.Shards[0].Matches = []string{"native", "first"} }, want: want},
		"an absent wanted":     {change: func(s *shardBytesSnapshot) {}, want: positions(4, "native", map[int]string{1: ""})},
		"damaged raw":          {change: func(s *shardBytesSnapshot) { s.Shards[0].Raw = s.Shards[1].Raw }, want: want},
	} {
		s := shardBytesReceipt(route, data, erasureK2M2, 16)
		c.change(&s)
		if err := checkShardBytes(s, route, erasureK2M2, 16, contents, c.want); err == nil {
			t.Error("accepted", name)
		}
	}
	if err := checkShardBytes(shardBytesReceipt(route, data, erasureK2M2, 16), route, erasureK2M2, 16, contents, positions(4, "second", nil)); err == nil {
		t.Error("an unknown content accepted")
	}
}

// A repeer starts a new interval on the same placement. The capture's own
// brackets and the placement comparison before it cannot see that; the
// observation after the capture must.
func TestShardBytesAttributedToTheJudgedInterval(t *testing.T) {
	receipt, route := pgIntervalChange()
	s := shardBytesReceipt(route, stripedContent(1, 2, 2, 8), erasureK2M2, 16)
	s.Before.Epoch, s.After.Epoch = 28, 28
	// What the capture alone checked: the same placement at a newer epoch.
	if !samePlacement(s.Before, route) || s.Before.Epoch < route.Epoch {
		t.Fatal("the synthetic capture is not on the judged placement")
	}
	if err := shardBytesAttributed(s, heldAt(receipt.OriginObservation, 28, 24), route); err != nil {
		t.Fatal("a capture in the judged interval refused:", err)
	}
	repeered := heldAt(receipt.OriginObservation, 28, 27)
	if !samePlacement(*repeered.Before, route) {
		t.Fatal("the repeered observation does not keep the placement")
	}
	if err := shardBytesAttributed(s, repeered, route); !errors.Is(err, errIntervalChanged) {
		t.Fatal("a capture after a repeer into a new interval was attributed to the judged one:", err)
	}
	if err := shardBytesAttributed(s, heldAt(receipt.OriginObservation, 27, 24), route); err == nil {
		t.Fatal("an observation before the capture's second bracket was accepted")
	}
}
