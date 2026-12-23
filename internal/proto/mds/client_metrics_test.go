package mds

import (
	"testing"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
)

func TestClientMetricAdmission(t *testing.T) {
	good := cephmds.ClientMetric{Type: 5, Version: 1, Compat: 1, Payload: make([]byte, 16)}
	for _, bad := range [][]cephmds.ClientMetric{
		nil, make([]cephmds.ClientMetric, 11), {good, good},
		{{Type: 10, Version: 1, Compat: 1, Payload: good.Payload}},
		{{Type: 5, Version: 2, Compat: 1, Payload: good.Payload}},
		{{Type: 5, Version: 1, Compat: 2, Payload: good.Payload}},
		{{Type: 5, Version: 1, Compat: 1, Payload: good.Payload[:15]}},
		{{Type: 1, Version: 2, Compat: 1, Payload: append([]byte{0, 0, 0, 0, 0, 0, 0, 255}, make([]byte, 24)...)}},
	} {
		if _, err := EncodeClientMetrics(cephmds.ClientMetrics{Updates: bad}, []byte{255, 255}); err == nil {
			t.Fatal("admitted", bad)
		}
	}
}
