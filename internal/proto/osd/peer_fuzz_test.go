package osd

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func FuzzPeerMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "testdata/osd-role-native-provenance.json", "testdata/osd-role-peer-native-provenance.json", "testdata/osd-role-peering-native-provenance.json", "testdata/osd-role-scrub-native-provenance.json", "testdata/osd-role-recovery-native-provenance.json", "testdata/osd-objecter-native-provenance.json")
	for _, name := range []string{"backoff-native-event-v1-block-range", "request-v8-native-read", "pg-list-native-reply-v6-populated", "snap-native-reply-v6-list", "checksum-native-reply-v6-success"} {
		path := "testdata/" + name
		m, err := message.Decode([][]byte{prototest.HexFile(f, path+".header.hex"), prototest.HexFile(f, path+".front.hex"), nil, prototest.HexFile(f, path+".data.hex")})
		if err != nil {
			f.Fatal(err)
		}
		seeds = append(seeds, m)
	}
	outputs := copyGetOutputs(f)
	for _, name := range []string{"complete", "missing", "partial"} {
		seeds = append(seeds, message.Message{Type: ceph.OSDOpReplyMessage, Data: outputs[name]})
	}
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		switch m.Type {
		case ceph.OSDOpReplyMessage:
			// Standalone operation outputs are not tagged on the wire. The
			// submitted request supplies the algorithm and page limit.
			data := m.Data
			count := uint64(len(data))
			if page, err := DecodePGList(data, count); err == nil {
				prototest.CheckSize(t, page, len(data))
			}
			if page, err := DecodeScrubList(data, count); err == nil {
				prototest.CheckSize(t, page, len(data))
			}
			if snaps, err := DecodeSnapList(data); err == nil {
				prototest.CheckSize(t, snaps, len(data))
			}
			if copyData, err := DecodeCopyData(data); err == nil {
				prototest.CheckSize(t, copyData, len(data))
			}
			if extents, err := DecodeMapExt(data); err == nil {
				prototest.CheckSize(t, extents, len(data))
			}
			for _, algorithm := range []uint8{cephosd.ChecksumCRC32C, cephosd.ChecksumXXHash32, cephosd.ChecksumXXHash64} {
				if sums, err := DecodeChecksum(algorithm, data); err == nil && len(sums) > len(data)/4 {
					t.Fatal("checksum count exceeds payload")
				}
			}
			if r, err := TakeReply(m, prototest.PeerLimit, m.Version); err == nil {
				prototest.CheckSize(t, r, int(m.FrameSize()))
			}

		case ceph.OSDBackoffMessage:
			prototest.CheckRoundTrip(t, m, DecodeBackoff, EncodeBackoff)
		case ceph.MonGetPurgedSnapsMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetPurgedSnaps, EncodeMonGetPurgedSnaps)
		case ceph.MonGetPurgedSnapsReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetPurgedSnapsReply, EncodeMonGetPurgedSnapsReply)
		case ceph.OSDAliveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDAlive, EncodeOSDAlive)
		case ceph.OSDBackfillReserveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDBackfillReserve, EncodeOSDBackfillReserve)
		case ceph.OSDBeaconMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDBeacon, EncodeOSDBeacon)
		case ceph.OSDBootMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDBoot, EncodeOSDBoot)
		case ceph.OSDECSubOpReadMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDECSubOpRead, EncodeOSDECSubOpRead)
		case ceph.OSDECSubOpReadReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDECSubOpReadReply, EncodeOSDECSubOpReadReply)
		case ceph.OSDECSubOpWriteMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDECSubOpWrite, EncodeOSDECSubOpWrite)
		case ceph.OSDECSubOpWriteReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDECSubOpWriteReply, EncodeOSDECSubOpWriteReply)
		case ceph.OSDFailureMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDFailure, EncodeOSDFailure)
		case ceph.OSDForceRecoveryMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDForceRecovery, EncodeOSDForceRecovery)
		case ceph.OSDFullMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDFull, EncodeOSDFull)
		case ceph.OSDMarkMeDeadMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDMarkMeDead, EncodeOSDMarkMeDead)
		case ceph.OSDMarkMeDownMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDMarkMeDown, EncodeOSDMarkMeDown)
			prototest.CheckRoundTrip(t, m, DecodeMonOSDMarkMeDown, EncodeOSDMarkMeDown)
		case ceph.OSDPGBackfillMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGBackfill, EncodeOSDPGBackfill)
		case ceph.OSDPGBackfillRemoveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGBackfillRemove, EncodeOSDPGBackfillRemove)
		case ceph.OSDPGCreate2Message:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGCreate2, EncodeOSDPGCreate2)
		case ceph.OSDPGCreatedMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGCreated, EncodeOSDPGCreated)
		case ceph.OSDPGInfo2Message:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGInfo2, EncodeOSDPGInfo2)
		case ceph.OSDPGLeaseMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGLease, EncodeOSDPGLease)
		case ceph.OSDPGLeaseAckMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGLeaseAck, EncodeOSDPGLeaseAck)
		case ceph.OSDPGLogMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGLog, EncodeOSDPGLog)
			if log, err := DecodeOSDPGLog(m, prototest.PeerLimit); err == nil {
				target, err := PGLogSPG(log)
				if err != nil && target != (cephosd.SPGID{}) || err == nil && target.Shard != log.To {
					t.Fatal("inconsistent PG log target", target, err)
				}
			}
		case ceph.OSDPGNotify2Message:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGNotify2, EncodeOSDPGNotify2)
		case ceph.OSDPGPCTMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGPCT, EncodeOSDPGPCT)
		case ceph.OSDPGPullMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGPull, EncodeOSDPGPull)
		case ceph.OSDPGPushMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGPush, EncodeOSDPGPush)
		case ceph.OSDPGPushReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGPushReply, EncodeOSDPGPushReply)
		case ceph.OSDPGQuery2Message:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGQuery2, EncodeOSDPGQuery2)
		case ceph.OSDPGReadyToMergeMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGReadyToMerge, EncodeOSDPGReadyToMerge)
		case ceph.OSDPGRecoveryDeleteMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGRecoveryDelete, EncodeOSDPGRecoveryDelete)
		case ceph.OSDPGRecoveryDeleteReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGRecoveryDeleteReply, EncodeOSDPGRecoveryDeleteReply)
		case ceph.OSDPGRemoveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGRemove, EncodeOSDPGRemove)
		case ceph.OSDPGScanMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGScan, EncodeOSDPGScan)
		case ceph.OSDPGTempMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGTemp, EncodeOSDPGTemp)
		case ceph.OSDPGTrimMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGTrim, EncodeOSDPGTrim)
		case ceph.OSDPGUpdateLogMissingMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGUpdateLogMissing, EncodeOSDPGUpdateLogMissing)
		case ceph.OSDPGUpdateLogMissingReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPGUpdateLogMissingReply, EncodeOSDPGUpdateLogMissingReply)
		case ceph.OSDPingMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDPing, EncodeOSDPing)
		case ceph.OSDRecoveryReserveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDRecoveryReserve, EncodeOSDRecoveryReserve)
		case ceph.OSDRepOpMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDRepOp, EncodeOSDRepOp)
		case ceph.OSDRepOpReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDRepOpReply, EncodeOSDRepOpReply)
		case ceph.OSDRepScrubMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDRepScrub, EncodeOSDRepScrub)
		case ceph.OSDRepScrubMapMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDRepScrubMap, EncodeOSDRepScrubMap)
		case ceph.OSDScrub2Message:
			prototest.CheckRoundTrip(t, m, DecodeOSDScrub2, EncodeOSDScrub2)
		case ceph.OSDScrubReserveMessage:
			prototest.CheckRoundTrip(t, m, DecodeOSDScrubReserve, EncodeOSDScrubReserve)
		case ceph.OSDOpMessage:
			prototest.CheckPeer(t, m, DecodeServerRequest)
			prototest.CheckPeer(t, m, DecodeRequestV8AdmissionTarget)
			prototest.CheckPeer(t, m, DecodeRequestV9AdmissionTarget)
		}
	})
}
