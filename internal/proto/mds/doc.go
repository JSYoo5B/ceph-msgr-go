// Package mds implements the bounded MDS wire codecs for clients,
// servers and peer ranks. It covers beacon, load target and snapshot removal
// controls, cache, migrator and rank service traffic, inbound requests and outbound replies,
// MClientMetrics, FSMap, FSMapUser
// and MDSMap, MClientSession and reclaim, MClientRequest/Reply/Forward,
// MClientReconnect and the capability, lease, snapshot and quota messages. It
// does not select a filesystem or rank, authenticate an MDS, or implement
// CephFS I/O.
//
// Client decoders cover Quincy through Umbrella. They read MMDSMap 2/1,
// MDSMap 5/4 with extensions 16 through 19, mds_info_t 10/4, FSMap 7 and 8,
// MClientSession 1, 5 and 7, MClientCaps 11 through 13, InodeStat 6 through
// 9 and SnapRealmInfoNew 1 and 2. Later compatible layouts can append
// fields inside their own bounds. Known layouts end exactly. Peer ranks
// and server requests retain their own admission rules.
//
// FSMap and
// FSMapUser carry no cluster FSID and MMDSMap no FSCID; its map_fs_name does
// not bind a filesystem, so callers supply the FSCID. CompatSet masks and names
// are kept as encoded, without the native in-memory repairs, and the required-client feature_bitset_t is kept as
// raw bytes: preserving a requirement does not mean the client implements it.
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
