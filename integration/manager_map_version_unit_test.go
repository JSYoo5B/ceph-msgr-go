package integration_test

import (
	"testing"
)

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
		if err := managerMapPolicyField(c.version, c.field); (err == nil) != c.ok {
			t.Errorf("version %d, field %t: %v", c.version, c.field, err)
		}
	}
}
