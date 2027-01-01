package policy

import (
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
)

// TestFeatureMasksByRole pins what each session role and opt-in profile
// advertises (supported) and requires of the peer (required) in ClientIdent,
// the MGR acceptor in ServerIdent and the MON-role endpoint in both,
// against the bit names of Ceph v20.2.4 include/ceph_features.h. A bit is
// advertised only when the codec or admission rule it promises is
// implemented; a Messenger feature bit does not establish a release family,
// and the full CEPH_FEATURES_ALL mask is never used. Rows marked "adds" are
// additions to the selected role or profile, made to both masks only when
// the caller selects that profile. The meaning of each advertised bit is in
// tentacleFeatureBits.
//
//spec:unit Messenger/CephX
func TestFeatureMasksByRole(t *testing.T) {
	delta := func(role uint8, selection Profile) [2]uint64 {
		baseS, baseR := handshakeFeatures(role, Profile{})
		gotS, gotR := handshakeFeatures(role, selection)
		return [2]uint64{gotS &^ baseS, gotR &^ baseR}
	}
	full := func(role uint8) [2]uint64 {
		s, r := handshakeFeatures(role, Profile{})
		return [2]uint64{s, r}
	}
	mgrS, mgrR := handshakeFeatures(1, Profile{MonMgr: true})
	for _, row := range []struct {
		profile string
		got     [2]uint64
		want    [2]uint64 // supported, required
	}{
		// MGR and any role without a row below: NOSRCADDR (1),
		// SERVER_NAUTILUS (2), SUBSCRIBE2 (4), MONNAMES (5), MONENC (15),
		// MSG_AUTH (23), SERVER_MIMIC (28), MSGR_KEEPALIVE2 (42),
		// SERVER_JEWEL/MON_STATEFUL_SUB (57), MSG_ADDR2 (59), CEPHX_V2 (61).
		{"base", full(16), [2]uint64{0x2a00040010808036, 0x0800000000000000}},
		// MON and OSD add SERVER_REEF. MON adds map admission, PGID64, PGPOOL3, OSDENC and OSDMAP_ENC.
		{"MON", full(1), [2]uint64{0x2e010690d2a4aa36, 0x0800000000000000}},
		{"MGR role to MON", [2]uint64{mgrS, mgrR}, [2]uint64{0x2f150e90f2a5aa36, 0x0800000000000000}},
		// OSD adds OBJECTLOCATOR (8), PGID64 (9), PGPOOL3 (11), OSDENC (13) and CRUSH_V2 (36, admission
		// only: required once any erasure-code rule exists).
		{"OSD", full(4), [2]uint64{0x2a0004109080ab36, 0x0800000000000000}},
		// Opt-in OSD profiles add bits 8, 9, 21 (SERVER_LUMINOUS and its
		// aliases), 30, 56 and 57; reply-v8 adds 58; request-v9 adds 49
		// (SERVER_SQUID), never CRUSH_MSR (38).
		{"adds OSD replicated-PG v8", [2]uint64{replicatedPGV8Features, replicatedPGV8Features}, [2]uint64{0x0300000040200300, 0x0300000040200300}},
		{"adds OSD reply-v8", [2]uint64{replicatedPGReplyV8Features, replicatedPGReplyV8Features}, [2]uint64{0x0700000040200300, 0x0700000040200300}},
		{"adds OSD request-v9", [2]uint64{replicatedPGRequestV9Features, replicatedPGRequestV9Features}, [2]uint64{0x0702000040200300, 0x0702000040200300}},
		// A fresh MDS session offers the base only.
		{"fresh MDS", [2]uint64{Features, messenger.RequiredFeatures}, [2]uint64{0x2a00040010808036, 0x0800000000000000}},
		// A fresh CephFS session adds FLOCK (3), DIRLAYOUTHASH (7),
		// CREATEPOOLID (26), REPLY_CREATE_INODE (27), EXPORT_PEER (37),
		// MDS_INLINE_DATA (40), MDS_QUOTA (47) and FS_FILE_LAYOUT_V2 (58),
		// each also required, so a missing one is refused before any CephFS
		// message.
		{"fresh CephFS", [2]uint64{CephFSFeatures, CephFSFeatures&^Features | messenger.RequiredFeatures}, [2]uint64{0x2e0085201c8080be, 0x0c0081200c000088}},
		// Optional MDS maps and cache pools.
		{"adds MON full OSDMap", delta(1, Profile{MonFullOSDMap: true}), [2]uint64{1<<16 | 1<<43 | 1<<50 | 1<<52 | 1<<56, 0}},
		{"adds MON MDSENC", delta(1, Profile{MonMaps: true}), [2]uint64{0x0000000020000000, 0x0000000020000000}},
		{"adds MON CACHEPOOL", delta(1, Profile{MonCache: true}), [2]uint64{0x0000000800000000, 0x0000000800000000}},
		{"adds OSD CACHEPOOL", delta(4, Profile{OSDCache: true}), [2]uint64{0x0000000800000000, 0x0000000800000000}},
		// A caller that evaluates default CRUSH maps adds bits 18, 25, 41 and
		// 48, and requires none of them.
		{"adds OSD default CRUSH", delta(4, Profile{OSDCrush: true}), [2]uint64{0x0001020002040000, 0}},
		// The MGR acceptor's SERVER_IDENT to an OSD peer: the base plus UID
		// (0), PGID64 (9) and OSDENC (13), which the stock OSD requires of its
		// MGR, and SERVER_LUMINOUS (21); required is native DaemonServer's
		// SERVER_LUMINOUS (bit 21 alone) and MSG_ADDR2.
		{"MGR acceptor to OSD", [2]uint64{MgrOSDPeerFeatures, MgrOSDPeerRequiredFeatures}, [2]uint64{0x2a00040010a0a237, 0x0800000000200000}},
		// To a client peer it adds OSDREPLYMUX (12), which librados requires
		// of every server (admission only), and requires MSG_ADDR2 alone,
		// as native stateless_server(0) does.
		{"MGR acceptor to client", [2]uint64{MgrClientPeerFeatures, MgrClientPeerRequiredFeatures}, [2]uint64{0x2a00040010a0b237, 0x0800000000000000}},
		{"MGR acceptor to MON", [2]uint64{MgrMonPeerFeatures, MgrMonPeerRequiredFeatures}, [2]uint64{0x2a00040010808237, 0x0800000000000201}},
		{"MGR acceptor to MDS", [2]uint64{MgrMDSPeerFeatures, MgrMDSPeerRequiredFeatures}, [2]uint64{0x2a00040010b09036, 0x0800000000200000}},
		{"MGR acceptor to MGR", [2]uint64{MgrMgrPeerFeatures, MgrMgrPeerRequiredFeatures}, [2]uint64{0x2a00040010808036, 0x0800000000000000}},
		// A MON-role endpoint to a MON peer (connector and acceptor): the
		// base, HASHPSPOOL (30), the CRUSH admission bits 18, 25, 36, 41, 48 and
		// 58, and the quorum bits SERVER_KRAKEN (14), SERVER_OCTOPUS (16),
		// SERVER_PACIFIC (20), SERVER_LUMINOUS (21), SERVER_REEF (31),
		// SERVER_QUINCY (33), OSDMAP_ENC (39), SERVER_SQUID (49) and
		// SERVER_TENTACLE (50); required is native
		// lossless_peer_reuse(SERVER_LUMINOUS) (bit 21 alone) and MSG_ADDR2.
		{"MON role to MON peer", [2]uint64{MonPeerFeatures, MonPeerRequiredFeatures}, [2]uint64{0x2e170692d2b5c036, 0x0800000000200000}},
		// A MON acceptor to a client adds OSDREPLYMUX (12), the MOSDMap 4/3
		// bits PGID64 (9), PGPOOL3 (11) and OSDENC (13), and MDSENC (29) for
		// the current MMDSMap form, and requires MSG_ADDR2 alone
		// (stateless_server(0)).
		{"MON acceptor to client", [2]uint64{MonClientPeerFeatures, MonClientPeerRequiredFeatures}, [2]uint64{0x2a0004003080ba36, 0x0800000000000000}},
		// To an OSD: UID (0, admission only) map admission and the MOSDMap 4/3 bits.
		{"MON acceptor to OSD", [2]uint64{MonOSDPeerFeatures, MonClientPeerRequiredFeatures}, [2]uint64{0x2e01061052a4aa37, 0x0800000000000000}},
		// To an MDS: UID, the MOSDMap 4/3 bits and MDSENC.
		{"MON acceptor to MDS", [2]uint64{MonMDSPeerFeatures, MonClientPeerRequiredFeatures}, [2]uint64{0x2a0004003080aa37, 0x0800000000000000}},
		// To a MGR: the MOSDMap 4/3 bits.
		{"MON acceptor to MGR", [2]uint64{MonMgrPeerFeatures, MonClientPeerRequiredFeatures}, [2]uint64{0x2a0004001080aa36, 0x0800000000000000}},
		// mon-mgrc adds UID (0) and PGID64 (9), which DaemonServer requires
		// of a MON.
		{"mon-mgrc", [2]uint64{MonMgrcFeatures, messenger.RequiredFeatures}, [2]uint64{0x2a00040010808237, 0x0800000000000000}},
		// The MDS role's MON session: the MON mask plus UID (0), SERVER_OCTOPUS
		// (16, for the MRemoveSnaps answer), and MDSENC (29);
		// it requires UID, PGID64, MDSENC and MSG_ADDR2.
		{"MDS role to MON", [2]uint64{MDSMonFeatures, MDSMonRequiredFeatures}, [2]uint64{0x2e010690f2a5aa37, 0x0800000020000201}},
		// Its MGR session adds OSDREPLYMUX (12, also required) and
		// SERVER_LUMINOUS (21), both admission only.
		{"MDS role to MGR", [2]uint64{MDSMgrFeatures, MDSMgrRequiredFeatures}, [2]uint64{0x2a00040010a09036, 0x0800000000001000}},
		{"MDS messenger to a MGR command peer", [2]uint64{MDSCommandMgrFeatures, MDSCommandMgrRequiredFeatures}, [2]uint64{0x2a00040010a09036, 0x0800000000001000}},
		// Its OSD session adds OBJECTLOCATOR (8) and PGID64 (9) for the v6
		// codecs and OSDREPLYMUX (12, admission only), all required.
		// OSDHASHPSPOOL (30) and CRUSH_V2 (36) are advertised only.
		{"OSD objecter", [2]uint64{OSDObjecterFeatures, OSDObjecterRequiredFeatures}, [2]uint64{0x2a000418d0809336, 0x0800000000001300}},
		{"MDS role to OSD", [2]uint64{MDSOSDFeatures, MDSOSDRequiredFeatures}, [2]uint64{0x2a000410d0809336, 0x0800000000001300}},
		{"MGR role to OSD", [2]uint64{MGROSDFeatures, MGROSDRequiredFeatures}, [2]uint64{0x2a0004001080a237, 0x0800000000000000}},
		// Its MDS-peer sessions add UID (0, admission only), PGID64 (9) and
		// MDSENC (29) for the MMDSMap form decoded, all required.
		{"MDS role to MDS peer", [2]uint64{MDSPeerFeatures, MDSPeerRequiredFeatures}, [2]uint64{0x2a00040030808237, 0x0800000020000201}},
		// To a CLIENT it adds FLOCK (3), MDSENC (29) and EXPORT_PEER (37) for
		// the MClientCaps 12 and MClientReconnect 3 forms, requiring MSG_ADDR2
		// alone (stateful_server(0)); the consumer's content claim adds
		// DIRLAYOUTHASH (7), CREATEPOOLID (26), REPLY_CREATE_INODE (27),
		// MDS_INLINE_DATA (40), MDS_QUOTA (47) and FS_FILE_LAYOUT_V2 (58).
		{"MDS role to client", [2]uint64{MDSClientFeatures, MDSClientRequiredFeatures}, [2]uint64{0x2a0004203080803e, 0x0800000000000000}},
		{"MDS role client content", [2]uint64{MDSClientContentFeatures, 0}, [2]uint64{0x040081000c000080, 0}},
	} {
		if row.got != row.want {
			t.Errorf("%s: supported/required %#016x/%#016x, want %#016x/%#016x", row.profile, row.got[0], row.got[1], row.want[0], row.want[1])
		}
	}
}
