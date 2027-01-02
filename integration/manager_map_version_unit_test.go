package integration_test

import (
	"testing"
)

func TestManagerMapOfEarlierClientProbes(t *testing.T) {
	for patch, want := range map[string]uint8{"17.2.6": 11, "18.2.2": 12} {
		for version := uint8(10); version <= 14; version++ {
			for _, field := range []bool{true, false} {
				err := managerMapPolicyField(patch, version, field)
				if (err == nil) != (version == want && !field) {
					t.Errorf("%s version %d, field %t: %v", patch, version, field, err)
				}
			}
		}
	}
}

func TestManagerMapPolicyFieldFollowsTheMapVersion(t *testing.T) {
	for _, c := range []struct {
		version uint8
		field   bool
		ok      bool
	}{
		{13, false, true},
		{14, true, true},
		{13, true, false},
		{14, false, false},
		{12, false, false},
		{15, true, true},
	} {
		if err := managerMapPolicyField("17.2.8", c.version, c.field); (err == nil) != c.ok {
			t.Errorf("version %d, field %t: %v", c.version, c.field, err)
		}
	}
}
