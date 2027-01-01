package mds

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func FuzzControlMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "testdata/mds-role-native-provenance.json", "testdata/mds-server-native-provenance.json")
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		switch m.Type {
		case ceph.MDSBeaconMessage:
			prototest.CheckRoundTrip(t, m, DecodeBeacon, EncodeBeacon)
		case ceph.RemoveSnapsMessage:
			prototest.CheckRoundTrip(t, m, func(m message.Message, n uint32) (cephmds.RemoveSnaps, error) {
				s, _, err := DecodeRemoveSnaps(m, n)
				return s, err
			}, EncodeRemoveSnaps)
		case ceph.ClientRequestMessage:
			prototest.CheckPeer(t, m, DecodeClientRequest)
		case ceph.ClientRequestForwardMessage:
			prototest.CheckRoundTrip(t, m, DecodeRequestForward, func(v cephmds.RequestForward, n uint32) (message.Message, error) {
				return EncodeRequestForward(v, m.Transaction, n)
			})
		case ceph.ClientReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeClientReply, func(v cephmds.ClientReply, n uint32) (message.Message, error) {
				return EncodeClientReply(v, m.Transaction, n)
			})
		case ceph.MDSMapMessage:
			prototest.CheckPeer(t, m, DecodePeerMDSMapMessage)
		case ceph.ClientQuotaMessage:
			prototest.CheckPeer(t, m, DecodeQuota)
		default:
			if v, err := DecodeCreateExtra(m.Front); err == nil {
				prototest.CheckSize(t, v, len(m.Front))
			}
		}
	})
}
