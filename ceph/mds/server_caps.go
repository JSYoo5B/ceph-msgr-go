package mds

// CapRelease is a decoded MClientCapRelease: the released capabilities and
// the client's OSD epoch barrier.
type CapRelease struct {
	Items           []CapItem
	OSDEpochBarrier uint32
}

// ClientMetric is one ClientMetricMessage: the metric type and its
// ENCODE_START envelope (version, compat, raw body), which the consumer
// interprets.
type ClientMetric struct {
	Type            uint32
	Version, Compat uint8
	Payload         []byte
}

// ClientMetrics is a decoded MClientMetrics.
type ClientMetrics struct {
	Updates []ClientMetric
}

// InboundReconnect is a decoded MClientReconnect. Version is the header
// version: 5 (compat 4) with realms and the "more" flag, or 3 (compat 3,
// the form a stock client lets an MDSENC session select when the MDS lacks
// MULTI_RECONNECT), which holds only the capabilities: the pinned v3 encoder
// writes no realms (its realm loop sits in the version-1 branch) and no
// "more" flag.
type InboundReconnect struct {
	Version uint16
	Caps    []CapReconnect
	Realms  []RealmReconnect
	More    bool
}

// Reclaim is a decoded MClientReclaim: the uuid of the session to reclaim
// and the flags (ReclaimReset, ReclaimFinish), whose meaning the consumer
// checks.
type Reclaim struct {
	UUID  string
	Flags uint32
}
