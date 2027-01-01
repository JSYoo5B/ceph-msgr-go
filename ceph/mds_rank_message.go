package ceph

// Message numbers determined from Ceph v20.2.4 src/msg/Message.h.
const (
	// MDSPeerRequestMessage is sent and received between MDS ranks with header 1/1.
	MDSPeerRequestMessage uint16 = 101
	// MDSLockMessage is sent and received between MDS ranks with header 1/1.
	MDSLockMessage uint16 = 0x300
	// MDSInodeFileCapsMessage is sent and received between MDS ranks with header 1/1.
	MDSInodeFileCapsMessage uint16 = 0x301
	// MDSTableRequestMessage is sent and received between MDS ranks with header 1/1.
	MDSTableRequestMessage uint16 = 102
	// MDSHeartbeatMessage is sent and received between MDS ranks with header 1/1.
	MDSHeartbeatMessage uint16 = 0x500
	// MDSPingMessage is sent and received between MDS ranks with header 1/1.
	MDSPingMessage uint16 = 0x502
	// MDSMetricsMessage is sent and received between MDS ranks with header 1/1.
	MDSMetricsMessage uint16 = 0x501
	// MDSScrubMessage is sent and received between MDS ranks with header 1/1 or 2/2.
	MDSScrubMessage uint16 = 135
	// MDSScrubStatsMessage is sent and received between MDS ranks with header 2/1.
	MDSScrubStatsMessage uint16 = 0x503
	// MDSQuiesceListingMessage is sent and received between MDS ranks with header 1/1.
	MDSQuiesceListingMessage uint16 = 0x505
	// MDSQuiesceAckMessage is sent and received between MDS ranks with header 1/1.
	MDSQuiesceAckMessage uint16 = 0x506
)
