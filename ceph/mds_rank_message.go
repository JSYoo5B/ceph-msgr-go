// Message numbers determined from Ceph v20.2.4 src/msg/Message.h.
package ceph

const (
	// MDSPeerRequestMessage identifies MSG_MDS_PEER_REQUEST on a rank session.
	MDSPeerRequestMessage uint16 = 101
	// MDSLockMessage identifies MSG_MDS_LOCK on a rank session.
	MDSLockMessage uint16 = 0x300
	// MDSInodeFileCapsMessage identifies MSG_MDS_INODEFILECAPS on a rank session.
	MDSInodeFileCapsMessage uint16 = 0x301
	// MDSTableRequestMessage identifies MSG_MDS_TABLE_REQUEST on a rank session.
	MDSTableRequestMessage uint16 = 102
	// MDSHeartbeatMessage identifies MSG_MDS_HEARTBEAT on a rank session.
	MDSHeartbeatMessage uint16 = 0x500
	// MDSPingMessage identifies MSG_MDS_PING on a rank session.
	MDSPingMessage uint16 = 0x502
	// MDSMetricsMessage identifies MSG_MDS_METRICS on a rank session.
	MDSMetricsMessage uint16 = 0x501
	// MDSScrubMessage identifies MSG_MDS_SCRUB on a rank session.
	MDSScrubMessage uint16 = 135
	// MDSScrubStatsMessage identifies MSG_MDS_SCRUB_STATS on a rank session.
	MDSScrubStatsMessage uint16 = 0x503
	// MDSQuiesceListingMessage identifies MSG_MDS_QUIESCE_DB_LISTING on a rank session.
	MDSQuiesceListingMessage uint16 = 0x505
	// MDSQuiesceAckMessage identifies MSG_MDS_QUIESCE_DB_ACK on a rank session.
	MDSQuiesceAckMessage uint16 = 0x506
)
