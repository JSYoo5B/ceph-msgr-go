// Package mds implements the bounded MDS wire codecs for clients,
// servers and peer ranks. It covers beacon, load target and snapshot removal
// controls, cache, migrator and rank service traffic, inbound requests,
// outbound replies, MClientMetrics, FSMap, FSMapUser, MDSMap, MClientSession,
// reclaim, MClientRequest/Reply/Forward, MClientReconnect and the capability,
// lease, snapshot and quota messages. It does not select a filesystem or
// rank, authenticate an MDS, or implement CephFS I/O.
//
// Client decoders cover Quincy through Umbrella. They read MMDSMap 2/1,
// MDSMap 5/4 with extensions 16 through 19, mds_info_t 10/4, FSMap 7 and 8,
// MClientSession 1, 5 and 7, MClientCaps 11 through 13, InodeStat 6 through
// 9 and SnapRealmInfoNew 1 and 2. Later compatible layouts can append
// fields inside their own bounds. Known layouts end exactly. The accepting role also
// reads MClientRequest 5/1 and 6/1 and writes extended MClientSession
// 5/1 or 7/1 and MClientCaps 11/1 through 13/1 for the client's format. Ranks require MMDSMap 2/1 with MDSMap extension 16, 18 or 19.
//
// FSMap and FSMapUser carry no cluster FSID. MMDSMap carries no FSCID.
// The caller supplies the FSCID because map_fs_name does not bind a
// filesystem. CompatSet masks and names are kept as encoded, without
// the native in-memory repairs. The required-client feature_bitset_t
// stays raw even when the client lacks a required feature.
// Collections are capped (MaxMapEntries, MaxFeatureNames, MaxClientFeatureBytes)
// and counts are checked against minimum wire size before allocation. The
// current MMDSMap encoding is selected by a peer with PGID64, MDSENC, MSG_ADDR2
// and SERVER_NAUTILUS (messages/MMDSMap.h encode_payload).
//
// The codecs are independently written from LGPL-2.1 Ceph sources;
// no code is copied. The full FSMap vectors preserve live MON fronts with
// documentation addresses. The FSMapUser and MDSMap vectors came from fresh
// native objects through canonical Message::encode, whose zero-compat
// normalization is why FSMapUser compat 0 is refused here.
package mds
