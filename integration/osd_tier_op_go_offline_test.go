package integration_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestTierGoObservationGates(t *testing.T) {
	yes, no := true, false
	local := func(data []byte, dirty *bool, version uint64) tierGoLocal {
		l := tierGoLocal{Version: version, Size: uint64(len(data)), Data: data, Seconds: 1700000500, Nanos: 7}
		l.Dirty.Dirty = dirty
		return l
	}
	seed := []byte("0123456789abcdef-tail")
	clean := local(seed, &no, 4)
	if !tierGoHolds(clean, seed, false, 4) || !tierGoHolds(clean, seed, false, 0) || !tierGoSame(clean, clean) {
		t.Fatal("matching observation refused")
	}
	for name, l := range map[string]tierGoLocal{
		"dirty":           local(seed, &yes, 4),
		"no dirty answer": local(seed, nil, 4),
		"other bytes":     local([]byte("0123456789abcdef-TAIL"), &no, 4),
		"short":           local(seed[:4], &no, 4),
		"other version":   local(seed, &no, 5),
		"absent":          {Code: -2},
	} {
		if tierGoHolds(l, seed, false, 4) {
			t.Error("contradictory observation accepted:", name)
		}
	}
	failed := clean
	failed.Dirty.Prval = -5
	missing := local(seed, nil, 4)
	if tierGoSame(failed, failed) || tierGoSame(missing, missing) {
		t.Error("paired invalid dirty observations accepted as unchanged")
	}
	if tierGoHolds(failed, seed, false, 4) {
		t.Error("failed is_dirty accepted")
	}
	for name, mutate := range map[string]func(*tierGoLocal){
		"seconds": func(l *tierGoLocal) { l.Seconds++ },
		"nanos":   func(l *tierGoLocal) { l.Nanos++ },
		"version": func(l *tierGoLocal) { l.Version++ },
		"bytes":   func(l *tierGoLocal) { l.Data = []byte("x") },
		"dirty":   func(l *tierGoLocal) { l.Dirty.Dirty = &yes },
	} {
		changed := clean
		mutate(&changed)
		if tierGoSame(clean, changed) {
			t.Error("changed object accepted as unchanged:", name)
		}
	}
	if got := tierGoEvicted(seed, 16); !bytes.Equal(got[:16], make([]byte, 16)) || !bytes.Equal(got[16:], seed[16:]) || bytes.Equal(seed[:16], got[:16]) {
		t.Fatal("evicted view differs", got)
	}
	proxied := clean
	if tierGoProxied(proxied, seed[:16]) {
		t.Fatal("missing proxied read accepted")
	}
	proxied.Proxied = &struct {
		Extent []uint64 `json:"extent"`
		Code   int32    `json:"code"`
		Prval  int32    `json:"read_prval"`
		Data   []byte   `json:"data"`
	}{Extent: []uint64{0, 16}, Data: seed[:16]}
	if !tierGoProxied(proxied, seed[:16]) || tierGoProxied(proxied, make([]byte, 16)) {
		t.Fatal("proxied read gate differs")
	}
	proxied.Proxied.Code = -2
	if tierGoProxied(proxied, seed[:16]) {
		t.Fatal("failed proxied read accepted")
	}
	names, chunks := tierGoFingerprints(tierGoDedup[0].seed)
	if len(names) != 3 || len(chunks[2]) != 8 || names[0] == names[1] {
		t.Fatal("fixed 16-byte chunking differs", names)
	}
	// sha256("go-dedup-chunk-0"), as get_fpoid_from_chunk names it.
	sum := sha256.Sum256([]byte("go-dedup-chunk-0"))
	if names[0] != hex.EncodeToString(sum[:]) || len(names[0]) != 64 {
		t.Fatal("fingerprint name differs", names[0])
	}
	all := map[string]bool{}
	for _, twin := range tierGoDedup {
		if len(twin.seed) != 40 {
			t.Fatal("dedup seed is not three fixed chunks", twin.name)
		}
		n, _ := tierGoFingerprints(twin.seed)
		for _, name := range n {
			if all[name] {
				t.Fatal("dedup chunks are shared between twins", name)
			}
			all[name] = true
		}
	}
	for _, set := range [][2]tierGoTwin{tierGoChunk} {
		for _, twin := range set {
			if len(twin.seed) < 17 || len(twin.data) < 16 || bytes.Equal(twin.seed[:16], twin.data[:16]) {
				t.Fatal("chunk target bytes must differ from the source range they replace", twin.name)
			}
		}
	}
}
