package ceph

// Message type numbers are Ceph's (ceph/ceph/blob/v20.2.4/src/msg/Message.h).
// Each constant states on its own declaration whether this library sends the
// type, receives it, does both or only defines it, and the header versions
// it emits or accepts, naming the side (client, or a daemon role) when only
// one side handles it. Every received message first requires compat at most
// its header version; further checks vary by decoder and are stated per
// type. Those statements bound acceptance only: they do not advertise
// support for, or promise a refusal of, every other header version a daemon
// may send. Types without a constant are not implemented.
const (
	// MonMapMessage is sent by the MON role with header 1/1. Receivers refuse
	// header compat above 1. The inner map envelope has its own version.
	MonMapMessage uint16 = 4
	// MonGetMapMessage is sent and received on MON sessions with header 1/1.
	MonGetMapMessage uint16 = 5
	// MonGetOSDMapMessage is sent and received on MON sessions with header 1/1.
	MonGetOSDMapMessage uint16 = 6
	// SubscribeMessage is sent and received on MON sessions with header 3/1.
	SubscribeMessage uint16 = 15
	// SubscribeAckMessage is sent by the MON role with header 1/1.
	SubscribeAckMessage uint16 = 16
	// AuthMessage is sent by MGR, MDS and OSD roles and received by the MON
	// role with header 1/1 for in-session CephX renewal or rotating-secret
	// requests. Client authentication uses msgr2 authentication frames.
	AuthMessage uint16 = 17
	// AuthReplyMessage is sent by the MON role with header 1/1. The MGR, MDS
	// and OSD roles receive it and refuse header compat above 1.
	AuthReplyMessage uint16 = 18
	// OSDMapMessage is sent by the MON and OSD roles with header 4/3.
	// The OSD role shares maps on both public and cluster sessions.
	// Receivers accept header 1/1 or 4/3 depending on the session.
	OSDMapMessage uint16 = 41
	// OSDOpMessage is sent with header 6/3 (base), 8/3 or 9/3 according to
	// the selected OSD profile. The OSD role accepts 8/3 and 9/3.
	OSDOpMessage uint16 = 42
	// OSDOpReplyMessage is sent by the OSD role with header 8/2 and received
	// with header 6/2 (base) or 8/2 and compatible extensions (reply-v8 profile).
	OSDOpReplyMessage uint16 = 43
	// MonCommandMessage is sent and received on MON sessions with header 1/1.
	MonCommandMessage uint16 = 50
	// MonCommandReplyMessage is sent by the MON role with header 1/1 and
	// received with compat at most 1. Clients match it by type and
	// transaction.
	MonCommandReplyMessage uint16 = 51
	// TellCommandMessage is sent with header 1/1. The MON role receives
	// exactly 1/1. The MGR, OSD and MDS roles accept header version at least
	// 1 and compat at most 1.
	TellCommandMessage uint16 = 97
	// TellCommandReplyMessage is sent by the MON, MGR, OSD and MDS roles with
	// header 1/1. Clients accept compat at most 1 and match the type and
	// transaction.
	TellCommandReplyMessage uint16 = 98
	// MgrBeaconMessage is sent at high priority by the MGR role and received
	// by the MON role with header 11/8.
	MgrBeaconMessage uint16 = 0x703
	// MgrMapMessage is sent by the MON role with header 1/1. Receivers refuse
	// header compat above 1.
	MgrMapMessage uint16 = 0x704
	// MgrCommandMessage is sent and received: sent with header 1/1; received
	// by the MGR daemon role with header version at least 1 and compat at most
	// 1.
	MgrCommandMessage uint16 = 0x709
	// MgrCommandReplyMessage is sent and received: received with header
	// compat at most 1 and matched by type and transaction; sent by the MGR
	// daemon role with header 1/1 and the request's TID.
	MgrCommandReplyMessage uint16 = 0x70a
)

// CephFS client and MDS daemon messages.
const (
	// ClientCapsMessage is sent as 12/1 or 13/1. Clients read versions 11
	// through 13 and compatible extensions.
	ClientCapsMessage uint16 = 0x310
	// ClientLeaseMessage is sent and received with header 1/1.
	ClientLeaseMessage uint16 = 0x311
	// ClientSnapMessage is sent by the MDS role and received by clients with
	// header 1/1.
	ClientSnapMessage uint16 = 0x312
	// ClientCapReleaseMessage is sent by clients and received by the MDS role
	// with header 2/1.
	ClientCapReleaseMessage uint16 = 0x313
	// ClientQuotaMessage is sent by the MDS role and received by clients with
	// header 1/1.
	ClientQuotaMessage uint16 = 0x314
	// MDSBeaconMessage is sent and received: the MDS role sends MMDSBeacon
	// with header 8/6, priority CEPH_MSG_PRIO_HIGH, and
	// receives the MON's MMDSBeacon reply, which the MON builds with the same
	// encoder, admitting only header 8/6.
	MDSBeaconMessage uint16 = 100
	// MDSLoadTargetsMessage is sent and received: MMDSLoadTargets
	// (messages/MMDSLoadTargets.h), header 1/1. The MDS role sends it
	// and the MON role receives it; a MON answers nothing.
	MDSLoadTargetsMessage uint16 = 0x20a
	// RemoveSnapsMessage is sent and received: MRemoveSnaps
	// (messages/MRemoveSnaps.h), header 1/1. The MDS role sends it to a MON
	// and receives the MON's answer. The MON role receives it from an MDS
	// and sends it to OSDs.
	RemoveSnapsMessage uint16 = 90
	// MDSResolveMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSResolveMessage uint16 = 0x200
	// MDSResolveAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSResolveAckMessage uint16 = 0x201
	// MDSCacheRejoinMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	MDSCacheRejoinMessage uint16 = 0x202
	// MDSDiscoverMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSDiscoverMessage uint16 = 0x203
	// MDSDiscoverReplyMessage is sent and received between MDS ranks; only header 2/2 is admitted.
	MDSDiscoverReplyMessage uint16 = 0x204
	// MDSDirUpdateMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSDirUpdateMessage uint16 = 0x206
	// MDSCacheExpireMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSCacheExpireMessage uint16 = 0x207
	// MDSDentryUnlinkMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSDentryUnlinkMessage uint16 = 0x208
	// MDSFragmentNotifyMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	MDSFragmentNotifyMessage uint16 = 0x209
	// MDSDentryLinkMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSDentryLinkMessage uint16 = 0x20c
	// MDSFindInoMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSFindInoMessage uint16 = 0x20d
	// MDSFindInoReplyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSFindInoReplyMessage uint16 = 0x20e
	// MDSOpenInoMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSOpenInoMessage uint16 = 0x20f
	// MDSOpenInoReplyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSOpenInoReplyMessage uint16 = 0x210
	// MDSSnapUpdateMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSSnapUpdateMessage uint16 = 0x211
	// MDSFragmentNotifyAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSFragmentNotifyAckMessage uint16 = 0x212
	// MDSExportDirDiscoverMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirDiscoverMessage uint16 = 0x449
	// MDSExportDirDiscoverAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirDiscoverAckMessage uint16 = 0x450
	// MDSExportDirCancelMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirCancelMessage uint16 = 0x451
	// MDSExportDirPrepMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirPrepMessage uint16 = 0x452
	// MDSExportDirPrepAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirPrepAckMessage uint16 = 0x453
	// MDSExportDirMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirMessage uint16 = 0x456
	// MDSExportDirAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirAckMessage uint16 = 0x457
	// MDSExportDirNotifyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirNotifyMessage uint16 = 0x458
	// MDSExportDirNotifyAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirNotifyAckMessage uint16 = 0x459
	// MDSExportDirFinishMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportDirFinishMessage uint16 = 0x460
	// MDSExportCapsMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	MDSExportCapsMessage uint16 = 0x470
	// MDSExportCapsAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSExportCapsAckMessage uint16 = 0x471
	// MDSGatherCapsMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	MDSGatherCapsMessage uint16 = 0x472
	// ClientReclaimMessage is sent by clients and received by the MDS role
	// with header 1/1.
	ClientReclaimMessage uint16 = 27
	// ClientReclaimReplyMessage is sent by the MDS role and received by
	// clients with header 1/1.
	ClientReclaimReplyMessage uint16 = 28
	// ClientReconnectMessage is sent by clients with header 5/4. The MDS role
	// accepts 5/4 and 3/3.
	ClientReconnectMessage uint16 = 23
	// ClientRequestMessage is sent by clients and received by the MDS role
	// with header 6/1.
	ClientRequestMessage uint16 = 24
	// ClientRequestForwardMessage is sent by the MDS role and received by
	// clients with header 1/1.
	ClientRequestForwardMessage uint16 = 25
	// ClientReplyMessage is sent by the MDS role and received by clients with
	// header 1/1.
	ClientReplyMessage uint16 = 26
	// ClientMetricsMessage is sent by clients and received by the MDS role
	// with header 1/1.
	ClientMetricsMessage uint16 = 29
	// ClientSessionMessage is sent as 1/1 or 7/1. Clients also read 5/1
	// and compatible extensions of 7/1.
	ClientSessionMessage uint16 = 22
	// FSMapUserMessage is sent and received: MFSMapUser
	// (messages/MFSMapUser.h). The MON role sends it with header 1/1; a client
	// session receives it in the exact current header form 1/1.
	FSMapUserMessage uint16 = 103
	// MDSMapMessage is sent and received: MMDSMap (messages/MMDSMap.h). The
	// MON role sends it with header 2/1 to MDS daemons and clients; an MDS or
	// client session receives it in the exact current header form 2/1.
	MDSMapMessage uint16 = 21
)

// MGR messages.
const (
	// MgrDigestMessage is sent by the MON role with header 1/1 and received
	// with version at least 1 and compat at most 1.
	MgrDigestMessage uint16 = 0x705
	// MonMgrReportMessage is sent by the MGR role and received by the MON
	// role with header 3/1. MMonMgrReport carries the Paxos service prefix
	// (version 0, deprecated session MON -1, its TID 0), a health_check_map_t,
	// the encoded ServiceMap bufferlist (empty when absent), a map of
	// string to ProgressEvent (v2+) and the reporting GID (v3+). The data
	// segment carries the PGMapDigest. Wire authority, pinned Ceph v20.2.4
	// 7f793731f1b39eb4f465e960113d2363c311b964:
	// ceph/ceph/blob/v20.2.4/src/messages/MMonMgrReport.h,
	// ceph/ceph/blob/v20.2.4/src/messages/PaxosServiceMessage.h,
	// ceph/ceph/blob/v20.2.4/src/mon/health_check.h (health_check_t 2/1,
	// health_check_map_t 1/1), ceph/ceph/blob/v20.2.4/src/include/health.h
	// (severity as one byte), ceph/ceph/blob/v20.2.4/src/mon/mon_types.h
	// (ProgressEvent 2/1) and ceph/ceph/blob/v20.2.4/src/mon/PGMap.cc
	// (PGMapDigest 5/1).
	//
	// The receiving MON (ceph/ceph/blob/v20.2.4/src/mon/MgrStatMonitor.cc,
	// preprocess_report and prepare_report) replies nothing, drops a report
	// whose nonzero GID is not the MgrMap's active GID, and otherwise decodes
	// the digest from the data segment, replaces its pending health checks
	// with the report's, replaces its pending ServiceMap only with a nonempty
	// one and replaces its progress events. That decode runs outside any
	// exception handler, so a digest the MON cannot decode, an empty one
	// included, can end the MON; PGMapDigest::decode also asserts a structure
	// version of at least 4. The sender therefore requires a fully decodable
	// PGMapDigest and, if present, a decodable ServiceMap (the MON decodes
	// the committed one only when it next loads its state, and a failure
	// there loses the progress events stored after it).
	//
	// The native sender re-encodes the digest only toward a MON without
	// SERVER_NAUTILUS and SERVER_MIMIC, which a Tentacle MON always has; this
	// library negotiates both on its MON sessions and sends the digest bytes
	// unchanged.
	MonMgrReportMessage uint16 = 0x706
	// MgrOpenMessage is sent and received: sent with header 3/1 by the opt-in
	// service daemon; received by the MGR daemon role with header versions 1
	// to 3 and compat at most 1.
	MgrOpenMessage uint16 = 0x700
	// MgrConfigureMessage is sent and received: received by the opt-in
	// service daemon with header versions 1 to 4 and compat exactly 1 (a
	// nonempty middle or data segment is refused and unimplemented extension
	// bytes are kept raw); sent by the MGR daemon role with header 4/1.
	MgrConfigureMessage uint16 = 0x701
	// MgrReportMessage is sent and received: sent with header 9/1 by the
	// opt-in service daemon; received by the MGR daemon role with header
	// versions 1 to 9 and compat at most 1.
	MgrReportMessage uint16 = 0x702
	// MgrCloseMessage is sent and received by the opt-in service daemon (the
	// echo must have header exactly 1/1 and empty middle and data segments)
	// and by the MGR daemon role, which receives it with the same header
	// check and sends the same message back.
	MgrCloseMessage uint16 = 0x708
	// MgrUpdateMessage is sent and received: sent with header 2/1 by the
	// opt-in service daemon; received by the MGR daemon role with header
	// versions 1 and 2 and compat at most 1.
	MgrUpdateMessage uint16 = 0x70b
	// PGStatsMessage is sent with header 2/1 by
	// daemon/osd.ManagerSession.SendPGStats. The MGR role accepts versions 1
	// and 2 with compat at most 1 and reads pool statistics from version 2.
	PGStatsMessage uint16 = 87
	// ServiceMapMessage is sent by the MON role with header 1/1 and received
	// without an additional header-version check. Middle and data must be
	// empty. The ServiceMap and service structs accept compat at most 1 and
	// the daemon struct at most 2.
	//
	// MServiceMap and ServiceMap are implemented independently in Go.
	// Wire format and semantics were determined from Ceph v20.2.4
	// commit 7f793731f1b39eb4f465e960113d2363c311b964: messages/MServiceMap.h,
	// mgr/ServiceMap.cc encode/decode, msg/Message.h MSG_SERVICE_MAP and
	// mon/MgrStatMonitor.cc check_sub (LGPL-2.1; no code copied).
	ServiceMapMessage uint16 = 0x707
)

// MON service, log, configuration and quorum messages.
const (
	// ConfigMessage is sent by the MON role with header 1/1 and received with
	// version at least 1 and compat at most 1.
	ConfigMessage uint16 = 62
	// GetConfigMessage is sent and received on MON sessions with header 1/1.
	GetConfigMessage uint16 = 63
	// LogMessage is sent by OSD, MDS and MGR to MON and by MON to log
	// subscribers. Receivers refuse header compat above 1.
	LogMessage uint16 = 52
	// MonProbeMessage is sent and received by the MON role: MMonProbe, header 8/5 (messages/MMonProbe.h); only 8
	// is admitted.
	MonProbeMessage uint16 = 67
	// MonSyncMessage is sent and received by the MON role: MMonSync, header 2/2 (messages/MMonSync.h).
	MonSyncMessage uint16 = 69
	// MonElectionMessage is sent and received by the MON role: MMonElection, header 9/5
	// (messages/MMonElection.h); only 9 is admitted.
	MonElectionMessage uint16 = 65
	// MonPingMessage is sent and received by the MON role: MMonPing, header 1/1 (messages/MMonPing.h).
	MonPingMessage uint16 = 140
	// MonPaxosMessage is sent and received by the MON role: MMonPaxos, header 4/3 (messages/MMonPaxos.h); only 4
	// is admitted.
	MonPaxosMessage uint16 = 66
	// MonJoinMessage is sent and received by the MON role: MMonJoin, header 3/2 (messages/MMonJoin.h); only 3 is
	// admitted (its pinned decoder asserts a version above 1).
	MonJoinMessage uint16 = 68
	// MonForwardMessage is sent and received by the MON role: MForward, header 4/4 (messages/MForward.h); the 3/3
	// form, written only to a peer without SERVER_NAUTILUS, is refused.
	MonForwardMessage uint16 = 46
	// MonRouteMessage is sent and received by the MON role: MRoute, header 3/3 (messages/MRoute.h).
	MonRouteMessage uint16 = 47
	// MonTimeCheck2Message is sent and received by the MON role: MTimeCheck2, header 1/1 (messages/MTimeCheck2.h).
	MonTimeCheck2Message uint16 = 0x609
	// MonScrubMessage is sent and received by the MON role: MMonScrub, header 2/2 (messages/MMonScrub.h).
	MonScrubMessage uint16 = 64
	// MonGlobalIDMessage is sent and received by the MON role: MMonGlobalID, header 1/1 on the wire (class 1/0,
	// compat replaced by Message::encode) (messages/MMonGlobalID.h).
	MonGlobalIDMessage uint16 = 60
	// MonUsedPendingKeysMessage is sent and received by the MON role: MMonUsedPendingKeys, header 1/1 on the
	// wire (class 1/0) (messages/MMonUsedPendingKeys.h).
	MonUsedPendingKeysMessage uint16 = 141
	// MonHealthChecksMessage is sent and received by the MON role: MMonHealthChecks, header 1/1 on the wire
	// (class 1/0: its constructor passes HEAD_VERSION as the Paxos
	// version, so the Paxos version field is 1)
	// (messages/MMonHealthChecks.h).
	MonHealthChecksMessage uint16 = 0x608
	// LogAckMessage is received by OSD, MDS and MGR and exchanged by MON: MLogAck, header 1/1 on the wire (class 1/0)
	// (messages/MLogAck.h); the MON sends it to a log sender and a MON peer
	// sends it back for the MON's own log.
	LogAckMessage uint16 = 53
	// KVDataMessage is sent by the MON role to key-value subscribers as MKVData, header 1/1 (messages/MKVData.h).
	KVDataMessage uint16 = 54
	// FSMapMessage is sent by MON and received by clients as MFSMap, header 1/1 (messages/MFSMap.h).
	FSMapMessage uint16 = 45
	// GetPoolStatsMessage is sent by clients and received by the MON role: MGetPoolStats, header 1/1
	// (messages/MGetPoolStats.h).
	GetPoolStatsMessage uint16 = 58
	// GetPoolStatsReplyMessage is received by clients and sent by the MON role: MGetPoolStatsReply, header 2/1
	// (messages/MGetPoolStatsReply.h).
	GetPoolStatsReplyMessage uint16 = 59
	// NVMeofGwBeaconMessage is received by the MON role: MNVMeofGwBeacon, header 1/1 or 2/2 by the
	// gateway's constructor argument (messages/MNVMeofGwBeacon.h);
	// delivered raw (see ceph/mon.NVMeofGwBeacon).
	NVMeofGwBeaconMessage uint16 = 0x801
	// NVMeofGwMapMessage is sent by the MON role: MNVMeofGwMap, header 1/1
	// (messages/MNVMeofGwMap.h).
	NVMeofGwMapMessage uint16 = 0x800
	// PingMessage is sent by clients and received by the MON role with
	// header 1/1. The MON sends and clients accept the reply with header
	// 1/0, empty middle and data segments and transaction 0.
	//
	// MPing is implemented independently in Go.
	// Wire format and semantics were determined from Ceph v20.2.4 commit
	// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MPing.h,
	// mon/Monitor.cc handle_ping and mon/MonClient.h MonClientPinger (LGPL-2.1;
	// no native code copied). Both directions use type 2 and TID zero.
	PingMessage uint16 = 2
	// PoolOpReplyMessage is sent by the MON role with header 1/1. Receivers
	// refuse header compat above 1.
	PoolOpReplyMessage uint16 = 48
	// PoolOpMessage is sent and received on MON sessions with header 4/2.
	PoolOpMessage uint16 = 49
	// StatfsMessage is sent and received on MON sessions with header 2/1.
	StatfsMessage uint16 = 13
	// StatfsReplyMessage is sent by the MON role with header 1/1. Clients
	// receive it without an additional header-version check and require a
	// 56-byte front and empty middle and data segments.
	StatfsReplyMessage uint16 = 14
	// MonGetVersionMessage is sent to and received by the MON role with
	// header 1/1.
	MonGetVersionMessage uint16 = 19
	// MonGetVersionReplyMessage is sent by the MON role with header 2/2.
	// Clients accept version 1 or 2 without an additional compat guard and
	// require empty middle and data segments.
	MonGetVersionReplyMessage uint16 = 20
)

// OSD daemon messages.
const (
	// OSDBackoffMessage is sent as 1/1. Clients also read compatible extensions.
	OSDBackoffMessage uint16 = 61
	// OSDPingMessage is sent and received: MOSDPing on heartbeat sessions,
	// header 5/4 both ways (messages/MOSDPing.h); any other header is refused.
	OSDPingMessage uint16 = 70
	// OSDBootMessage is sent by OSD and received by MON as MOSDBoot with header 7/7
	// (messages/MOSDBoot.h).
	OSDBootMessage uint16 = 71
	// OSDFailureMessage is sent by OSD and received by MON as MOSDFailure with
	// header 4/4 (messages/MOSDFailure.h).
	OSDFailureMessage uint16 = 72
	// OSDAliveMessage is sent by OSD and received by MON as MOSDAlive with header
	// 1/1, the class default 1/0 as Message::encode writes it.
	OSDAliveMessage uint16 = 73
	// OSDMarkMeDownMessage is sent and received: MOSDMarkMeDown with header 4/3
	// (messages/MOSDMarkMeDown.h); the MON's echo is received with exactly that
	// header.
	OSDMarkMeDownMessage uint16 = 74
	// OSDFullMessage is sent by OSD and received by MON as MOSDFull with header
	// 1/1, the class default 1/0 as Message::encode writes it.
	OSDFullMessage uint16 = 75
	// MonGetPurgedSnapsMessage is sent by OSD and received by MON as
	// MMonGetPurgedSnaps with header 1/1, the class default 1/0 as Message::encode
	// writes it.
	MonGetPurgedSnapsMessage uint16 = 76
	// MonGetPurgedSnapsReplyMessage is sent by MON and received by OSD as
	// MMonGetPurgedSnapsReply with header 1/1 exactly, the class default 1/0 as
	// Message::encode writes it.
	MonGetPurgedSnapsReplyMessage uint16 = 77
	// OSDPGTempMessage is sent by OSD and received by MON as MOSDPGTemp with header
	// 2/1 (messages/MOSDPGTemp.h).
	OSDPGTempMessage uint16 = 78
	// OSDBeaconMessage is sent by OSD and received by MON as MOSDBeacon with header
	// 3/1 (messages/MOSDBeacon.h).
	OSDBeaconMessage uint16 = 79
	// OSDPGCreatedMessage is sent by OSD and received by MON as MOSDPGCreated with
	// header 1/1, the class default 1/0 as Message::encode writes it.
	OSDPGCreatedMessage uint16 = 116
	// OSDPGCreate2Message is sent by MON and received by OSD as MOSDPGCreate2 with
	// header 2/1 exactly (messages/MOSDPGCreate2.h).
	OSDPGCreate2Message uint16 = 120
	// OSDScrub2Message is sent by MGR and received by OSD as MOSDScrub2
	// with header 1/1 exactly (messages/MOSDScrub2.h).
	OSDScrub2Message uint16 = 121
	// OSDPGReadyToMergeMessage is sent by OSD and received by MON as
	// MOSDPGReadyToMerge with header 1/1, the class default 1/0 as Message::encode
	// writes it.
	OSDPGReadyToMergeMessage uint16 = 122
	// OSDMarkMeDeadMessage is sent by OSD and received by MON as MOSDMarkMeDead
	// with header 1/1 (messages/MOSDMarkMeDead.h).
	OSDMarkMeDeadMessage uint16 = 123
	// OSDForceRecoveryMessage is sent by MGR and received by OSD as
	// MOSDForceRecovery with header 2/2 exactly. The 1/1 form a pinned
	// MON writes only to a session without SERVER_MIMIC is refused
	// (messages/MOSDForceRecovery.h).
	OSDForceRecoveryMessage uint16 = 151
	// OSDECSubOpWriteMessage is sent and received with header MOSDECSubOpWrite 2/1
	// (messages/MOSDECSubOpWrite.h).
	OSDECSubOpWriteMessage uint16 = 108
	// OSDECSubOpWriteReplyMessage is sent and received with header MOSDECSubOpWriteReply
	// 2/1 (messages/MOSDECSubOpWriteReply.h).
	OSDECSubOpWriteReplyMessage uint16 = 109
	// OSDECSubOpReadMessage is sent and received with header MOSDECSubOpRead 4/1
	// (messages/MOSDECSubOpRead.h).
	OSDECSubOpReadMessage uint16 = 110
	// OSDECSubOpReadReplyMessage is sent and received with header MOSDECSubOpReadReply
	// 2/1 (messages/MOSDECSubOpReadReply.h).
	OSDECSubOpReadReplyMessage uint16 = 111
	// OSDRepOpMessage is sent and received with header MOSDRepOp 3/1, only 3 admitted
	// (messages/MOSDRepOp.h).
	OSDRepOpMessage uint16 = 112
	// OSDRepOpReplyMessage is sent and received with header MOSDRepOpReply 2/1
	// (messages/MOSDRepOpReply.h).
	OSDRepOpReplyMessage uint16 = 113
	// OSDPGUpdateLogMissingMessage is sent and received with header
	// MOSDPGUpdateLogMissing 3/1 (messages/MOSDPGUpdateLogMissing.h).
	OSDPGUpdateLogMissingMessage uint16 = 114
	// OSDPGUpdateLogMissingReplyMessage is sent and received with header
	// MOSDPGUpdateLogMissingReply 3/1
	// (messages/MOSDPGUpdateLogMissingReply.h).
	OSDPGUpdateLogMissingReplyMessage uint16 = 115
	// OSDPGLogMessage is sent and received with header MOSDPGLog 6/6
	// (messages/MOSDPGLog.h).
	OSDPGLogMessage uint16 = 83
	// OSDPGRemoveMessage is sent and received with header MOSDPGRemove 3/3
	// (messages/MOSDPGRemove.h).
	OSDPGRemoveMessage uint16 = 84
	// OSDPGTrimMessage is sent and received with header MOSDPGTrim 2/2
	// (messages/MOSDPGTrim.h).
	OSDPGTrimMessage uint16 = 86
	// OSDScrubReserveMessage is sent and received with header MOSDScrubReserve 3/1
	// (messages/MOSDScrubReserve.h).
	OSDScrubReserveMessage uint16 = 92
	// OSDRecoveryReserveMessage is sent and received with header MRecoveryReserve 3/2
	// (messages/MRecoveryReserve.h).
	OSDRecoveryReserveMessage uint16 = 150
	// OSDBackfillReserveMessage is sent and received with header MBackfillReserve 5/4 or 3/3 without RECOVERY_RESERVATION_2
	// (messages/MBackfillReserve.h).
	OSDBackfillReserveMessage uint16 = 99
	// OSDPGScanMessage is sent and received with header MOSDPGScan 2/2
	// (messages/MOSDPGScan.h).
	OSDPGScanMessage uint16 = 94
	// OSDPGBackfillMessage is sent and received with header MOSDPGBackfill 3/3
	// (messages/MOSDPGBackfill.h).
	OSDPGBackfillMessage uint16 = 95
	// OSDPGBackfillRemoveMessage is sent and received with header MOSDPGBackfillRemove 1/1
	// (messages/MOSDPGBackfillRemove.h).
	OSDPGBackfillRemoveMessage uint16 = 96
	// OSDPGPushMessage is sent and received with header MOSDPGPush 4/2
	// (messages/MOSDPGPush.h).
	OSDPGPushMessage uint16 = 105
	// OSDPGPullMessage is sent and received with header MOSDPGPull 3/2
	// (messages/MOSDPGPull.h).
	OSDPGPullMessage uint16 = 106
	// OSDPGPushReplyMessage is sent and received with header MOSDPGPushReply 3/2
	// (messages/MOSDPGPushReply.h).
	OSDPGPushReplyMessage uint16 = 107
	// OSDPGRecoveryDeleteMessage is sent and received with header MOSDPGRecoveryDelete 2/1
	// (messages/MOSDPGRecoveryDelete.h).
	OSDPGRecoveryDeleteMessage uint16 = 118
	// OSDPGRecoveryDeleteReplyMessage is sent and received with header MOSDPGRecoveryDeleteReply 2/1
	// (messages/MOSDPGRecoveryDeleteReply.h).
	OSDPGRecoveryDeleteReplyMessage uint16 = 119
	// OSDRepScrubMessage is sent and received with header MOSDRepScrub 9/6
	// (messages/MOSDRepScrub.h).
	OSDRepScrubMessage uint16 = 93
	// OSDRepScrubMapMessage is sent and received with header MOSDRepScrubMap 2/1
	// (messages/MOSDRepScrubMap.h).
	OSDRepScrubMapMessage uint16 = 117
	// OSDPGNotify2Message is sent and received with header MOSDPGNotify2 1/1
	// (messages/MOSDPGNotify2.h).
	OSDPGNotify2Message uint16 = 130
	// OSDPGQuery2Message is sent and received with header MOSDPGQuery2 1/1
	// (messages/MOSDPGQuery2.h).
	OSDPGQuery2Message uint16 = 131
	// OSDPGInfo2Message is sent and received with header MOSDPGInfo2 1/1
	// (messages/MOSDPGInfo2.h).
	OSDPGInfo2Message uint16 = 132
	// OSDPGLeaseMessage is sent and received with header MOSDPGLease 1/1
	// (messages/MOSDPGLease.h).
	OSDPGLeaseMessage uint16 = 133
	// OSDPGLeaseAckMessage is sent and received with header MOSDPGLeaseAck 1/1
	// (messages/MOSDPGLeaseAck.h).
	OSDPGLeaseAckMessage uint16 = 134
	// OSDPGPCTMessage is sent and received with header MOSDPGPCT 1/1
	// (messages/MOSDPGPCT.h).
	OSDPGPCTMessage uint16 = 136
	// WatchNotifyMessage is sent by the OSD role and received by clients
	// with header 3/1 or a compatible extension and inner event version 1.
	WatchNotifyMessage uint16 = 44
)
