package integration_test

import (
	"fmt"
	"testing"
	"time"
)

func TestLoadPercentilesNeedTenSamplesBeyond(t *testing.T) {
	for _, tc := range []struct {
		samples int
		want    map[string]int64
	}{
		{samples: 0, want: map[string]int64{"max": 0}},
		{samples: 19, want: map[string]int64{"max": 19}},
		{samples: 20, want: map[string]int64{"max": 20, "p50": 10}},
		{samples: 100, want: map[string]int64{"max": 100, "p50": 50, "p90": 90}},
		{samples: 999, want: map[string]int64{"max": 999, "p50": 500, "p90": 900}},
		{samples: 1000, want: map[string]int64{"max": 1000, "p50": 500, "p90": 900, "p99": 990}},
		{samples: 10000, want: map[string]int64{"max": 10000, "p50": 5000, "p90": 9000, "p99": 9900, "p999": 9990}},
	} {
		sorted := make([]time.Duration, tc.samples)
		for i := range sorted {
			sorted[i] = time.Duration(i + 1)
		}
		if got := loadPercentiles(sorted); fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%d samples: got %v, want %v", tc.samples, got, tc.want)
		}
	}
}
