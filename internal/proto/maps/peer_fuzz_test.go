package maps

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func FuzzPeerMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "testdata/mgr-daemon-native-provenance.json", "../mon/testdata/mon-service-native-provenance.json")
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		switch m.Type {
		case ceph.MgrBeaconMessage:
			prototest.CheckRoundTrip(t, m, func(m message.Message, n uint32) (cephmaps.MgrBeacon, error) {
				b, _, err := DecodeMgrBeacon(m, n)
				return b, err
			}, EncodeMgrBeacon)
		case ceph.MonMapMessage:
			if v, err := DecodeDaemonMon(m.Front, prototest.PeerLimit); err == nil {
				prototest.CheckSize(t, v, len(m.Front))
			}
		}
	})
}
