package integration_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMgrPerfMetricProjection(t *testing.T) {
	// Calibrate the projection against the independently native-produced report
	// (one OPS descriptor, client.4242=17), then refuse every truncated prefix.
	raw, err := os.ReadFile("../internal/proto/mgr/testdata/mgr-messages-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		Fixtures map[string]struct {
			Decoded map[string]json.RawMessage `json:"decoded"`
		} `json:"fixtures"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	decode := func(key string) []byte {
		var s string
		if err := json.Unmarshal(p.Fixtures["report-populated"].Decoded[key], &s); err != nil {
			t.Fatal(err)
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	queryEntry := mgrPerfQuery(t)
	for field, want := range map[string][]byte{"query_hex": queryEntry.Key, "limits_hex": queryEntry.Value} {
		var value string
		if err := json.Unmarshal(p.Fixtures["configure-osd-queries"].Decoded[field], &value); err != nil {
			t.Fatal(err)
		}
		if value != hex.EncodeToString(want) {
			t.Fatal("query differs from native provenance", field)
		}
	}
	query := queryEntry.Key
	var body, envelope wire.Encoder
	body.U32(1)
	body.Raw(query)
	body.Raw(decode("report_hex"))
	envelope.Struct(1, 1, body.Data)
	values, err := mgrPerfProjection(envelope.Data, query, []uint8{0})
	if err != nil || len(values) != 1 || values["client.4242"].Ops != 17 {
		t.Fatalf("native report projection: %+v %v", values, err)
	}
	for i := 0; i < len(envelope.Data); i++ {
		if _, err := mgrPerfProjection(envelope.Data[:i], query, []uint8{0}); err == nil {
			t.Fatalf("accepted prefix %d", i)
		}
	}
	if _, err := mgrPerfProjection(append(envelope.Data, 0), query, []uint8{0}); err == nil {
		t.Fatal("accepted trailing byte")
	}
	if _, err := mgrPerfProjection(envelope.Data, query, []uint8{0, 3}); err == nil {
		t.Fatal("accepted different descriptors")
	}
	wrong := bytes.Clone(query)
	wrong[len(wrong)-1] ^= 1
	if _, err := mgrPerfProjection(envelope.Data, wrong, []uint8{0}); err == nil {
		t.Fatal("accepted different query")
	}
}

func TestMgrPerfMetricProjectionBounds(t *testing.T) {
	query := mgrPerfQuery(t).Key
	makePayload := func(groups uint32, keys []string, packedBytes int) []byte {
		var report, body, envelope wire.Encoder
		report.U8(2)
		report.Struct(1, 1, []byte{0})
		report.Struct(1, 1, []byte{3})
		report.U32(groups)
		for _, key := range keys {
			report.U32(1)
			report.U32(1)
			report.String(key)
			report.Bytes(make([]byte, packedBytes))
		}
		body.U32(1)
		body.Raw(query)
		body.Struct(1, 1, report.Data)
		envelope.Struct(1, 1, body.Data)
		return envelope.Data
	}
	for name, payload := range map[string][]byte{
		"duplicate":     makePayload(2, []string{"client.1", "client.1"}, 16),
		"excess-groups": makePayload(11, nil, 16),
		"oversized-key": makePayload(1, []string{string(bytes.Repeat([]byte{'a'}, 129))}, 16),
		"short-counter": makePayload(1, []string{"client.1"}, 8),
		"long-counter":  makePayload(1, []string{"client.1"}, 24),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := mgrPerfProjection(payload, query, []uint8{0, 3}); err == nil {
				t.Fatal("accepted invalid report")
			}
		})
	}
}
