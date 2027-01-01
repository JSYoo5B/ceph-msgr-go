package integration_test

import (
	"encoding/json"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

func TestStockMonSessionInput(t *testing.T) {
	for _, tc := range []struct {
		mode, profile string
		want          uint16
	}{
		{"secure", "aes", cephx.AES},
		{"secure", "aes256k", cephx.AES256K},
		{"crc", "aes", cephx.AES},
	} {
		t.Run(tc.mode+"/"+tc.profile, func(t *testing.T) {
			t.Setenv("CEPH_MSGR_TEST_KEY_TYPE", tc.profile)
			t.Setenv("CEPH_MSGR_TEST_CONNECTION_MODE", tc.mode)
			self := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:21100")}
			key, data := stockMonSessionInput(t, "first", self, integrationConnectionMode(t))
			var request struct{ Key, Mode string }
			if json.Unmarshal(data, &request) != nil || request.Mode != tc.mode {
				t.Fatal("invalid stock MON session request")
			}
			parsed, err := ceph.ParseKey(request.Key)
			if err != nil || parsed.Type() != tc.want || key.Type() != tc.want {
				t.Fatal("MON peer keys do not match the fixture key type")
			}
		})
	}
}
