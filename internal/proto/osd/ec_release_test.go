package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestRefuseUmbrellaECReadLayouts(t *testing.T) {
	for _, tc := range []struct {
		versions        map[uint8]uint8
		version, compat uint8
	}{
		{ecSubReadVersions, 4, 2}, {ecSubReadVersions, 4, 4}, {ecSubReadReplyVersions, 3, 2},
	} {
		var e wire.Encoder
		e.Struct(tc.version, tc.compat, nil)
		d := wire.NewDecoder(e.Data)
		ecStructure(d, tc.versions)
		if !errors.Is(d.Err(), wire.ErrVersion) {
			t.Fatal(tc, d.Err())
		}
		if _, err := ecCompat(tc.versions, tc.version); err == nil {
			t.Fatal(tc)
		}
	}
}
