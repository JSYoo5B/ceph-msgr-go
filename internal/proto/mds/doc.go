// Package mds implements the bounded MDS wire codecs for clients,
// servers and peer ranks. It covers beacon, load target and snapshot removal
// controls, cache, migrator and rank service traffic, inbound requests and outbound replies,
// MClientMetrics, FSMap, FSMapUser
// and MDSMap, MClientSession and reclaim, MClientRequest/Reply/Forward,
// MClientReconnect and the capability, lease, snapshot and quota messages. It
// does not select a filesystem or rank, authenticate an MDS, or implement
// CephFS I/O.
//
// Each codec accepts exactly its current pinned form (for example MMDSMap
// header 2/compat 1, inner MDSMap struct 5/compat 4, mds_info_t struct
// 10/compat 4); newer compatible structs and trailing bytes are refused rather
// than skipped as native DECODE_START would. A codec that also reads the form
// of another release says so, such as FSMap for versions 7 and 8. FSMap and
// FSMapUser carry no cluster FSID and MMDSMap no FSCID; its map_fs_name does
// not bind a filesystem, so callers supply the FSCID. CompatSet masks and names
// are kept as encoded, without the native in-memory repairs, and the required-client feature_bitset_t is kept as
// raw bytes: preserving a requirement does not mean the client implements it.
// Collections are capped (MaxMapEntries, MaxFeatureNames, MaxClientFeatureBytes)
// and counts are checked against minimum wire size before allocation. The
// current MMDSMap encoding is selected by a peer with PGID64, MDSENC, MSG_ADDR2
// and SERVER_NAUTILUS (messages/MMDSMap.h encode_payload).
//
// The codecs are independently written from LGPL-2.1 Ceph v20.2.4 sources;
// no code is copied. The full FSMap vectors preserve live MON fronts with
// documentation addresses. The FSMapUser and MDSMap vectors came from fresh
// native objects through canonical Message::encode, whose zero-compat
// normalization is why FSMapUser compat 0 is refused here.
package mds
