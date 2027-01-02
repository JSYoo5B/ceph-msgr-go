package mgr

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func FuzzPeerMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "testdata/mgr-messages-native-provenance.json", "testdata/mgr-service-native-provenance.json", "testdata/mgr-report-native-provenance.json", "../mon/testdata/mon-service-native-provenance.json")
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		const limit = prototest.PeerLimit
		switch m.Type {
		case ceph.MgrConfigureMessage:
			prototest.CheckRoundTrip(t, m, DecodeMgrConfigure, func(v MgrConfigure, n uint32) (message.Message, error) {
				if len(v.Extension) != 0 {
					return message.Message{}, message.ErrFrame
				}
				return EncodeMgrConfigure(cephmgr.MgrConfigureData{StatsPeriod: v.StatsPeriod, StatsThreshold: v.StatsThreshold}, ^uint64(0), n)
			})
		case ceph.MgrOpenMessage:
			prototest.CheckRoundTrip(t, m, DecodeMgrDaemonOpen, func(v cephmgr.MgrDaemonOpen, n uint32) (message.Message, error) {
				if v.ServiceDaemon {
					return message.Message{}, message.ErrFrame
				}
				return EncodeMgrDaemonOpen(v.DaemonName, v.ServiceName, v.Config, v.ConfigDefaults, n)
			})
		case ceph.MgrUpdateMessage:
			prototest.CheckPeer(t, m, DecodeMgrDaemonUpdate)
		case ceph.MgrCloseMessage:
			if service, daemon, err := DecodeMgrClose(m, limit); err == nil {
				prototest.CheckSize(t, []string{service, daemon}, len(m.Front))
				// Locally registered names have a narrower profile than received names.
				if request, err := MgrClose(service, daemon); err == nil {
					s, d, err := DecodeMgrClose(request, limit)
					if err != nil || s != service || d != daemon {
						t.Fatal("close identity changed", err)
					}
				}
			} else if service != "" || daemon != "" {
				t.Fatal("partial close identity")
			}

			prototest.CheckRoundTrip(t, m, DecodeMgrDaemonClose, func(v MgrDaemonClose, _ uint32) (message.Message, error) { return MgrCloseEcho(v) })
		case ceph.MgrReportMessage:
			prototest.CheckRoundTrip(t, m, DecodeMgrDaemonReport, EncodeMgrDaemonReport)
			if r, err := DecodeMgrDaemonReport(m, limit); err == nil {
				var schema MgrCounterSchema
				if values, err := schema.Apply(r, 0); err == nil {
					prototest.CheckSize(t, values, len(m.Front))
				}
			}
		case ceph.MonMgrReportMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonMgrReport, EncodeMonMgrReport)
			if d, err := DecodePGMapDigest(m.Data, limit); err == nil {
				prototest.CheckSize(t, d, len(m.Data))
			}
		case ceph.PGStatsMessage:
			prototest.CheckPeer(t, m, DecodePGStats)
		case ceph.MgrDigestMessage:
			prototest.CheckRoundTrip(t, m, DecodeDigest, func(v Digest, n uint32) (message.Message, error) { return EncodeMonMgrDigest(v.MonStatus, v.Health, n) })
		default:
			d := wire.NewDecoder(m.Front)
			v := DecodePoolStat(d, m.Version == 1)
			if d.Err() == nil {
				prototest.CheckSize(t, v, len(m.Front))
			}
		}
	})
}
