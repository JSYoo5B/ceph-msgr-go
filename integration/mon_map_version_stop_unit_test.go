package integration_test

import (
	"testing"
)

func TestRecoveredOSDEpochBounds(t *testing.T) {
	for _, tc := range []struct {
		before, got, after uint64
		want               bool
	}{
		{7, 7, 7, true}, {7, 7, 8, true}, {7, 8, 9, true}, {7, 8, 8, true},
		{0, 7, 8, false}, {7, 6, 8, false}, {7, 9, 8, false}, {8, 8, 7, false},
	} {
		if bracketedOSDEpoch(tc.before, tc.got, tc.after) != tc.want {
			t.Errorf("unexpected epoch comparison %+v", tc)
		}
	}
}
