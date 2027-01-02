package policy

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type featureAdmissionProfile struct {
	name                string
	role                uint8
	selection           Profile
	policy              messenger.SessionPolicy
	supported, required uint64
}

// Include combinations, not only the individual opt-ins: their role-scoped
// additions must compose without replacing an earlier required capability.
func featureAdmissionProfiles() []featureAdmissionProfile {
	profiles := []featureAdmissionProfile{{name: "mgr", role: 16}, {name: "mon-mgr", role: 1, selection: Profile{MonMgr: true}}}
	for bits := 0; bits < 8; bits++ {
		profiles = append(profiles, featureAdmissionProfile{
			name: fmt.Sprintf("mon-%d", bits), role: 1,
			selection: Profile{MonMaps: bits&1 != 0, MonCache: bits&2 != 0, MonFullOSDMap: bits&4 != 0},
		})
	}
	for version := 0; version < 4; version++ {
		for cache := 0; cache < 2; cache++ {
			profiles = append(profiles, featureAdmissionProfile{
				name: fmt.Sprintf("osd-%d-cache%d", version, cache), role: 4,
				selection: Profile{PG: version == 1, Reply: version == 2,
					Request: version == 3, OSDCache: cache != 0},
			})
		}
	}
	for _, selection := range []Profile{{Reply: true, OSDCrush: true}, {Request: true, OSDCrush: true}, {Reply: true, OSDCache: true, OSDCrush: true}} {
		profiles = append(profiles, featureAdmissionProfile{
			name: fmt.Sprintf("osd-crush-request%t-cache%t", selection.Request, selection.OSDCache), role: 4, selection: selection,
		})
	}
	for i := range profiles {
		profile := &profiles[i]
		profile.supported, profile.required = handshakeFeatures(profile.role, profile.selection)
	}
	return append(profiles,
		featureAdmissionProfile{name: "fresh-mds", role: 2, policy: messenger.StatefulClient,
			supported: Features, required: messenger.RequiredFeatures},
		featureAdmissionProfile{name: "cephfs", role: 2, policy: messenger.StatefulClient,
			supported: CephFSFeatures, required: CephFSFeatures&^Features | messenger.RequiredFeatures},
	)
}

// Exercise complete authenticated peer transcripts and the actual admission
// decision. This is synthetic feature policy, not a native Ceph observation or
// proof of every operation associated with an aliased feature bit.
func checkFeatureAdmission(t *testing.T, profile featureAdmissionProfile, mode messenger.ConnectionMode, supported, required uint64, accept bool) {
	t.Helper()
	client, peer := net.Pipe()
	defer cleanuptest.Close(client)
	defer cleanuptest.Close(peer)
	fixture := fixtureAuthData()
	if mode == messenger.CRCMode {
		fixture.Secret = nil
	}
	var auth messenger.Authenticator = fixture
	switch profile.role {
	case 1:
		auth = monHandshakeAuth{fixture: fixture}
	case 4:
		auth = replicatedPGV8HandshakeAuth{fixture: fixture}
	}
	var flags uint64
	if profile.policy == messenger.LossyClient {
		flags = sessionFlagLossy
	}
	done := make(chan error, 1)
	go func() {
		done <- handshakePeer(peer, fixture, messengertest.PeerConfig{
			Mode: uint32(mode), OfferedMode: uint32(mode), PeerRole: profile.role,
			ServerFlags: flags, ServerCookie: 17, ServerSupported: supported, ServerRequired: required,
			IdentFeatures: func(got uint64) error {
				if got != profile.supported {
					return fmt.Errorf("client advertised %#x, want %#x", got, profile.supported)
				}
				return nil
			},
			AfterIdent: func(_ net.Conn, reader *transport.Reader, _ *transport.Writer) error {
				frame, err := reader.Read()
				if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
					return nil
				}
				if err != nil {
					return err
				}
				return fmt.Errorf("admission emitted unexpected application/control tag %d", frame.Tag)
			},
		})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	config := lossyConfig(DialOptions{Target: ceph.Address{Type: 2}, Role: profile.role, Auth: auth, Profile: profile.selection, Mode: mode, Limit: 4096, Timeout: time.Second})
	if profile.policy == messenger.StatefulClient {
		config = freshMDSConfig(DialOptions{Target: ceph.Address{Type: 2}, Auth: auth, Mode: mode, Limit: 4096, Timeout: time.Second}, 0, profile.supported, profile.required)
	}
	peerTransport, err := messenger.Dial(ctx, client, config)
	if peerTransport != nil {
		_ = peerTransport.Conn.Close()
	}
	if accept {
		if err != nil || peerTransport == nil {
			t.Fatalf("supported feature refused: transport=%v err=%v", peerTransport != nil, err)
		}
		if got := peerTransport.Features; got != supported&profile.supported {
			t.Fatalf("negotiation inherited unimplemented peer bits: %#x", got)
		}
	} else if peerTransport != nil || !errors.Is(err, ceph.ErrFeatures) {
		t.Fatalf("missing/unsupported requirement: transport=%v err=%v", peerTransport != nil, err)
	}
	if err := <-done; err != nil {
		t.Fatal("peer did not complete the feature-admission transcript:", err)
	}
}

func TestEveryPeerRequiredFeatureIsRoleAndProfileScoped(t *testing.T) {
	for _, profile := range featureAdmissionProfiles() {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			for bit := uint(0); bit < 64; bit++ {
				t.Run(fmt.Sprintf("%s/mode%d/required%d", profile.name, mode, bit), func(t *testing.T) {
					mask := uint64(1) << bit
					checkFeatureAdmission(t, profile, mode, ^uint64(0), messenger.RequiredFeatures|mask, profile.supported&mask != 0)
				})
			}
		}
	}
}

func TestEveryLocalRequiredFeatureIsCheckedBeforeTransportPublication(t *testing.T) {
	for _, profile := range featureAdmissionProfiles() {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			for bit := uint(0); bit < 64; bit++ {
				if profile.required&(uint64(1)<<bit) == 0 {
					continue
				}
				t.Run(fmt.Sprintf("%s/mode%d/missing%d", profile.name, mode, bit), func(t *testing.T) {
					checkFeatureAdmission(t, profile, mode, ^(uint64(1) << bit), messenger.RequiredFeatures, false)
				})
			}
		}
	}
}

func TestClientAdmissionByRelease(t *testing.T) {
	for _, p := range featureAdmissionProfiles() {
		for major := byte(17); major <= 21; major++ {
			t.Run(fmt.Sprintf("%s/release%d", p.name, major), func(t *testing.T) {
				// The v9 request contract needs SERVER_SQUID. All other client
				// profiles can negotiate with Quincy and Reef.
				accept := !p.selection.Request || major >= 19
				checkFeatureAdmission(t, p, messenger.SecureMode, peertest.Profile(major).Supported, messenger.RequiredFeatures, accept)
			})
		}
	}
}

// featureBit is one Messenger feature bit of the pinned source: its active
// names, their incarnation, and what this repository promises when a session
// profile advertises the bit. An empty obligation means no profile advertises
// it.
type featureBit struct {
	names       string // Active DEFINE_CEPH_FEATURE names; "-" when only retired names remain.
	incarnation int    // 0 when no name is active.
	obligation  string
}

// releaseFeatureBits uses the 64-bit feature set of Ceph v20.2.4
// (commit 7f793731f1b39eb4f465e960113d2363c311b964) include/ceph_features.h
// plus SERVER_UMBRELLA at bit 52 from v21.2.2. Each entry lists the active
// names and incarnation for one bit. Retired meanings
// are excluded. Advertising a bit changes its own line. Incarnation 1 has no
// marker, 2 also needs bit 57 and 3 also needs bits 57 and 28, so
// SERVER_NAUTILUS means 2+28+57, SERVER_MIMIC 28+57, SERVER_LUMINOUS and its
// aliases 21+57 and SERVER_SQUID 49+57. These names select encodings; they do
// not establish a peer release. Names that share a mask cannot be told apart
// by negotiation, so a profile advertising bit 21 bounds the whole promise of
// its aliases. The role/profile masks in TestFeatureMasksByRole, not a union
// of these names, are what ClientIdent advertises. Admission, codec parity and
// operation results are separate evidence; the checks below cannot prove an
// obligation's statement correct.
var releaseFeatureBits = [64]featureBit{
	0:  {"UID", 1, "MGR acceptor to OSD and MON peers, MDS role to its MON and MDS peers, MON acceptor to OSD and MDS peers and MON-role mon-mgrc: admission only, required as the stock OSD, MDS and MGR (of a MON) require it; it carries no field of its own"},
	1:  {"NOSRCADDR", 1, "base header2 has no legacy source-entity field; the authenticated connection identifies the peer"},
	2:  {"SERVER_NAUTILUS", 3, "base current-encoding marker with 28+57; no support for older families or daemon roles"},
	3:  {"FLOCK", 1, "CephFS flock and reconnect wire fields; the consumer owns lock state, waits and interrupts; the MDS role to a client selects MClientCaps 12 with it"},
	4:  {"SUBSCRIBE2", 1, "base current MON subscription encoding; a watch ACK is not authorization or delivered data"},
	5:  {"MONNAMES", 1, "base keeps named MON-map members and exact named targets, with no silent fallback"},
	6:  {"RECONNECT_SEQ", 1, ""},
	7:  {"DIRLAYOUTHASH", 1, "CephFS directory layout metadata; hash and rank selection stay with the caller; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	8:  {"OBJECTLOCATOR", 1, "OSD locator pool, namespace, key and hash encoding; the caller supplies placement"},
	9:  {"PGID64", 1, "MON and OSD 64-bit pool and PG; map acquisition applies no inner map and computes no placement; an OSD peer of the MGR acceptor encodes the PG IDs of its MPGStats in this form, which is the form decoded; MGR acceptor to MON, MON-role MON-peer and mon-mgrc admission only; a MON acceptor advertises it to service peers for the MOSDMap 4/3 header and the current MMDSMap form it writes; with MDSENC it selects the MMDSMap form an MDS peer sends"},
	10: {"INCSUBOSDMAP", 1, ""},
	11: {"PGPOOL3", 1, "Client to MON and OSD preserves pool flags with OSDENC; MON acceptor to service peers and the OSD role's MON, public and cluster sessions: with PGID64 and OSDENC it selects the MOSDMap 4/3 header the MON role writes and the OSD role carries; the OSDMap bytes inside are the consumer's; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	12: {"OSDREPLYMUX", 1, "MGR and MON acceptors to client peers and between MDS and MGR peers: admission only, required as librados and the stock MDS default policy require it; no pinned encoder or decoder reads it outside messenger policies"},
	13: {"OSDENC", 1, "Client to MON and OSD selects MOSDMap 4/3 with PGPOOL3 and pool_stat_t 7 on MON; MGR acceptor to OSD and client peers: current OSD type encodings, the only form of osd_stat_t, pg_stat_t and pg_t in MPGStats the acceptor decodes; MON acceptor to service peers: the MOSDMap 4/3 header the MON role writes; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	14: {"SERVER_KRAKEN", 2, "admission only, on MON-role MON-peer sessions (a stock quorum checks it per connection) and the OSD role's MON and cluster sessions (OSDMap::get_features requires it of an OSD); no message the library decodes on them reads it"},
	15: {"MONENC", 1, "base current MON map and address forms; envelope parsing does not prove older-release support"},
	16: {"SERVER_OCTOPUS, OSD_REPOP_MLCOD", 3, "MDS role MON session: the MON answers MRemoveSnaps only with this mask; OSDMap content it selects is delivered raw; no OSD repop behaviour; also MON-role MON-peer admission only (a stock quorum checks it per connection; no MON-to-MON message the library decodes reads it); disables old tell rerouting; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	17: {"OS_PERF_STAT_NS", 3, ""},
	18: {"CRUSH_TUNABLES", 1, "MON map admission; never placement capability on another role; client, MDS and OSD roles to OSD only with EnableOSDDefaultCrush, where the caller evaluates the retry tunables; also MON-role MON-peer admission (OSDMonitor::update_msgr_features)"},
	19: {"OSD_PGLOG_HARDLIMIT", 2, ""},
	20: {"SERVER_PACIFIC", 3, "MGR acceptor to MDS enables the MDS metric report and configuration variants; MON-role MON-peer admission only: a stock quorum checks it per connection; no MON-to-MON message the library decodes reads it"},
	21: {"SERVER_LUMINOUS, RESEND_ON_SPLIT, RADOS_BACKOFF, OSDMAP_PG_UPMAP, CRUSH_CHOOSE_ARGS", 2, "modern OSD profiles with actual-PG framing and bounded backoff; placement remains with the consumer; the MGR acceptor requires it of OSD and MDS peers as native DaemonServer does, and the MON role of MON peers as native lossless_peer_reuse does, claiming nothing about its aliases; the MDS role advertises it to its MGR for admission only; client and MDS to MON and MON to OSD map admission, raw choose arguments and upmap on received maps; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	22: {"OSD_FIXED_COLLECTION_LIST", 2, ""},
	23: {"MSG_AUTH", 1, "base msgr2 transcript verification and CRC/secure framing; no msgr1 transport or per-message signature"},
	24: {"RECOVERY_RESERVATION_2", 2, "OSD cluster sessions with bit 57 admit extended MBackfillReserve 5/4. Without it the session uses 3/3. A stock primary selects the format from the boot features in the OSDMap"},
	25: {"CRUSH_TUNABLES2", 1, "MON map admission; no CRUSH computation; client, MDS and OSD roles to OSD only with EnableOSDDefaultCrush, where the caller evaluates chooseleaf_descend_once; also MON-role MON-peer admission (OSDMonitor::update_msgr_features)"},
	26: {"CREATEPOOLID", 1, "CephFS current create/reply layout with the inode layout pool; not pool management; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	27: {"REPLY_CREATE_INODE", 1, "CephFS keeps the create reply's inode identity; the consumer keeps inode state; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	28: {"SERVER_MIMIC", 2, "base, with its bit-57 marker; supplies the incarnation-3 marker of bit 2, not a release claim"},
	29: {"MDSENC", 1, "EnableMDSMaps and the MDS role add and require it on MON and MDS-peer sessions, for current MDS maps; the MDS role to a client admits MClientReconnect 3 with it; fresh MDS transport does not inherit it; a MON acceptor advertises it to client and MDS peers for the current MMDSMap form it writes; MGR role to MON selects raw FSMap encoding"},
	30: {"OSDHASHPSPOOL", 1, "MON map admission for clients and daemon roles, MON to OSD admission, modern OSD profiles, OSD cluster peers and daemon objecters; the caller supplies raw hash and actual PG, nothing is folded or mapped"},
	31: {"SERVER_REEF", 3, "quorum admission, client and daemon MON maps and OSD cluster shares preserve primary overrides, targeted OSD sessions leave primary selection to the caller"},
	32: {"STRETCH_MODE", 3, ""},
	33: {"SERVER_QUINCY", 3, "MON-role MON-peer admission only: a stock quorum checks it per connection; no MON-to-MON message the library decodes reads it"},
	34: {"RANGE_BLOCKLIST", 3, ""},
	35: {"OSD_CACHEPOOL", 1, "EnableOSDCachePools on MON and OSD only; bounded IGNORE_CACHE, no flush/evict/pin/overlay policy"},
	36: {"CRUSH_V2", 1, "MON and OSD admission once any EC rule exists; computes no placement and establishes no EC I/O"},
	37: {"EXPORT_PEER", 1, "CephFS keeps cap export/import peer metadata; the consumer owns handoff and per-rank state; the MDS role to a client selects MClientCaps 12 with it"},
	38: {"CRUSH_MSR", 2, ""}, // Not enabled by the request-v9 profile.
	39: {"OSDMAP_ENC", 1, "MON-role MON-peer admission only: a stock quorum checks it per connection; no MON-to-MON message the library decodes reads it; client, MDS and OSD sessions to MON preserve CRUSH choose arguments in raw full maps; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	40: {"MDS_INLINE_DATA", 1, "CephFS keeps inline inode data and version; OSD I/O and file/cache policy are separate; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	41: {"CRUSH_TUNABLES3, OSD_PRIMARY_AFFINITY", 1, "MON map admission; no primary selection or placement; client, MDS and OSD roles to OSD only with EnableOSDDefaultCrush, where the caller evaluates chooseleaf_vary_r and primary affinity; also MON-role MON-peer admission (OSDMonitor::update_msgr_features)"},
	42: {"MSGR_KEEPALIVE2", 1, "base keepalive and ACK timestamps for liveness; no execution or durability acknowledgement"},
	43: {"OSD_POOLRESEND", 1, "MGR and opted-in client MON sessions select raw OSDMap encoding"},
	44: {"NVMEOFHA", 2, ""},
	45: {"NVMEOFHAMAP", 2, ""},
	46: {"OSD_FADVISE_FLAGS", 1, "OSD role cluster sessions only: selects the ECSubRead 3/2 form (4/2 from Umbrella) inside MOSDECSubOpRead, the forms decoded"},
	47: {"MDS_QUOTA", 1, "CephFS decodes quota and rstat pushes; the consumer enforces limits and keeps inode state; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	48: {"CRUSH_V4", 1, "MON map admission; no CRUSH computation; client, MDS and OSD roles to OSD only with EnableOSDDefaultCrush, where the caller evaluates straw2; also MON-role MON-peer admission (OSDMonitor::update_msgr_features)"},
	49: {"SERVER_SQUID", 2, "only the untraced request-v9/reply-v8 OSD profile requires 49+57; no OTEL, trace acceptance or CRUSH_MSR; the OSD role's public acceptor decodes MOSDOp 9/3 with it; MON-role MON-peer admission only"},
	50: {"SERVER_TENTACLE", 2, "MON-role MON-peer admission only: a stock quorum checks it per connection; no MON-to-MON message the library decodes reads it; on OSD role cluster sessions it selects ECSubWrite 5/1, ECSubReadReply 2/2 (3/2 from Umbrella) and the aligned MOSDRepOp transaction, all decoded; on its public sessions a stock OSD keeps an MOSDOp's shard as sent; never on client OSD sessions; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	51: {"-", 0, ""},
	52: {"SERVER_UMBRELLA", 2, "v21.2.2 MON quorum admission and MGR and opted-in client MON map encoding, no client OSD EC selection"},
	53: {"-", 0, ""},
	54: {"-", 0, ""},
	55: {"-", 0, ""},
	56: {"NEW_OSDOP_ENCODING", 1, "modern OSD actual-PG request v8/v9; the base v6 profile refuses the requirement and never picks v8 from an optional peer bit; MGR and opted-in client MON sessions select raw OSDMap encoding"},
	57: {"MON_STATEFUL_SUB, SERVER_JEWEL", 1, "base subscription cursor and incarnation marker; a cursor is not full history and renewal replays nothing"},
	58: {"CRUSH_TUNABLES5, NEW_OSDOPREPLY_ENCODING, FS_FILE_LAYOUT_V2", 1, "MON admission; OSD reply-v8/v9 profiles require strict reply v8; CephFS requires current layouts; daemon objecters decode reply v8 with negotiated default CRUSH, the old client profile never gains reply v8; the MDS role advertises it to a client only with the consumer's content claim (MDSClientContentFeatures)"},
	59: {"FS_BTIME, FS_CHANGE_ATTR, MSG_ADDR2", 1, "base requires address vectors; CephFS also keeps birth/change metadata; other sessions are not filesystem clients"},
	60: {"OSD_RECOVERY_DELETES", 1, ""},
	61: {"CEPHX_V2", 1, "base CephX v2 authorizer and proof; requested tickets are not permissions or completion"},
	62: {"RESERVED", 1, ""}, // A sentinel; never used.
	63: {"-", 0, ""},
}

// TestFeatureBitTableMatchesTheAdvertisedProfiles binds releaseFeatureBits
// to the Feature* constants of package ceph (each bit's active names and
// incarnation) and to handshakeFeatures through the admission profiles: the
// bits with an obligation are exactly the union the profiles advertise, a
// bit with no active name is never advertised, and every advertised or
// required mask carries the incarnation markers of each of its bits. Unsupported required
// bits, including CRUSH_MSR, SERVER_TENTACLE and reserved 62/63, are refused
// by the admission matrix above.
func TestFeatureBitTableMatchesTheAdvertisedProfiles(t *testing.T) {
	markers := map[int]uint64{1: 0, 2: 1 << 57, 3: 1<<57 | 1<<28}
	declared := cephFeatureConstants(t)
	for bit, feature := range releaseFeatureBits {
		var names []string
		for _, constant := range declared[bit] {
			names = append(names, constant.name)
			if constant.incarnation != feature.incarnation {
				t.Errorf("ceph.%s states incarnation %d, the table %d", constant.constant, constant.incarnation, feature.incarnation)
			}
		}
		slices.Sort(names)
		want := strings.Split(feature.names, ", ")
		if feature.names == "-" {
			want = nil
		}
		slices.Sort(want)
		if !slices.Equal(names, want) {
			t.Errorf("bit %d: package ceph declares %q, the table %q", bit, names, want)
		}
	}
	var advertised, stated uint64
	for bit, feature := range releaseFeatureBits {
		if feature.names == "" || (feature.names == "-") != (feature.incarnation == 0) {
			t.Errorf("bit %d: names %q and incarnation %d disagree", bit, feature.names, feature.incarnation)
		}
		if _, ok := markers[feature.incarnation]; !ok && feature.incarnation != 0 {
			t.Errorf("bit %d: unknown incarnation %d", bit, feature.incarnation)
		}
		if strings.TrimSpace(feature.obligation) != "" {
			if feature.incarnation == 0 {
				t.Errorf("bit %d has no active name but states an obligation", bit)
			}
			stated |= uint64(1) << bit
		}
	}
	// The MGR acceptor's SERVER_IDENT masks and the MON-role masks are
	// advertised too. The MGR acceptor's and the MON-peer required masks
	// are the native ones, bit 21 without the bit-57 marker, so only their supported masks are held to the marker
	// rule. The MDS role's MON, MGR and OSD sessions and its messenger's MDS-peer,
	// CLIENT and MGR command sessions follow, and the OSD role's sessions.
	advertisedOnly := []featureAdmissionProfile{
		{name: "mgr-acceptor-osd-peer", supported: MgrOSDPeerFeatures},
		{name: "mgr-acceptor-client-peer", supported: MgrClientPeerFeatures},
		{name: "mgr-acceptor-mon-peer", supported: MgrMonPeerFeatures},
		{name: "mgr-acceptor-mds-peer", supported: MgrMDSPeerFeatures},
		{name: "mgr-acceptor-mgr-peer", supported: MgrMgrPeerFeatures},
		{name: "mon-role-mon-peer", supported: MonPeerFeatures},
		{name: "mon-role-client-peer", supported: MonClientPeerFeatures, required: MonClientPeerRequiredFeatures},
		{name: "mon-role-osd-peer", supported: MonOSDPeerFeatures, required: MonClientPeerRequiredFeatures},
		{name: "mon-role-mds-peer", supported: MonMDSPeerFeatures, required: MonClientPeerRequiredFeatures},
		{name: "mon-role-mgr-peer", supported: MonMgrPeerFeatures, required: MonClientPeerRequiredFeatures},
		{name: "mon-role-mon-mgrc", supported: MonMgrcFeatures, required: messenger.RequiredFeatures},
		{name: "mds-role-mon", supported: MDSMonFeatures, required: MDSMonRequiredFeatures},
		{name: "mds-role-mgr", supported: MDSMgrFeatures, required: MDSMgrRequiredFeatures},
		{name: "mds-role-osd", supported: MDSOSDFeatures, required: MDSOSDRequiredFeatures},
		{name: "mds-role-mds-peer", supported: MDSPeerFeatures, required: MDSPeerRequiredFeatures},
		{name: "mds-role-client", supported: MDSClientFeatures, required: MDSClientRequiredFeatures},
		{name: "mds-role-client-content", supported: MDSClientFeatures | MDSClientContentFeatures, required: MDSClientRequiredFeatures},
		{name: "mds-command-mgr", supported: MDSCommandMgrFeatures, required: MDSCommandMgrRequiredFeatures},
		{name: "osd-role-mon", supported: OSDMonFeatures, required: OSDPeerRequiredFeatures},
		{name: "osd-role-mgr", supported: OSDMgrFeatures, required: OSDPeerRequiredFeatures},
		{name: "osd-role-heartbeat", supported: OSDHeartbeatFeatures, required: messenger.RequiredFeatures},
		{name: "osd-role-objecter", supported: OSDObjecterFeatures, required: OSDObjecterRequiredFeatures},
		{name: "osd-role-public", supported: OSDPublicFeatures, required: messenger.RequiredFeatures},
		{name: "osd-role-cluster", supported: OSDClusterFeatures, required: OSDClusterRequiredFeatures},
	}
	for _, profile := range append(featureAdmissionProfiles(), advertisedOnly...) {
		advertised |= profile.supported
		for _, mask := range []uint64{profile.supported, profile.required} {
			for bit, feature := range releaseFeatureBits {
				marker := markers[feature.incarnation]
				if mask&(uint64(1)<<bit) != 0 && mask&marker != marker {
					t.Errorf("%s mask %#x lacks the incarnation %d markers of bit %d", profile.name, mask, feature.incarnation, bit)
				}
			}
		}
	}
	if stated != advertised {
		t.Fatalf("obligations missing for %#x; stated for unadvertised %#x", advertised&^stated, stated&^advertised)
	}
}

// cephFeatureDoc is the required doc comment start of a feature bit constant
// in package ceph: its name, the pinned name, its bit and its incarnation.
var cephFeatureDoc = regexp.MustCompile(`^(\w+) is CEPH_FEATURE_(\w+): bit (\d+), incarnation (\d)\.`)

// cephFeature is one Feature* constant of package ceph as its doc comment
// states it.
type cephFeature struct {
	constant, name string
	incarnation    int
}

// cephFeatureConstants reads the Feature* constants of package ceph from its
// source, by bit, so that the table covers each of them without a second
// list. A constant whose doc comment does not state its pinned name, bit and
// incarnation, or whose value is not that bit, fails the test.
func cephFeatureConstants(t *testing.T) map[int][]cephFeature {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "ceph", "*.go"))
	if err != nil || len(paths) == 0 {
		t.Fatal("ceph source inventory unavailable", err)
	}
	found := map[int][]cephFeature{}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			group, ok := decl.(*ast.GenDecl)
			if !ok || group.Tok != token.CONST {
				continue
			}
			for _, spec := range group.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if !strings.HasPrefix(name.Name, "Feature") {
						continue
					}
					literal, ok := value.Values[i].(*ast.BasicLit)
					if !ok || literal.Kind != token.INT {
						t.Fatalf("ceph.%s needs a literal bit number", name.Name)
					}
					doc := strings.Join(strings.Fields(value.Doc.Text()), " ")
					match := cephFeatureDoc.FindStringSubmatch(doc)
					if match == nil || match[1] != name.Name || match[3] != literal.Value {
						t.Errorf("ceph.%s: doc comment must start %q, got %q", name.Name, name.Name+" is CEPH_FEATURE_<name>: bit "+literal.Value+", incarnation <n>.", doc)
						continue
					}
					bit, _ := strconv.Atoi(match[3])
					incarnation, _ := strconv.Atoi(match[4])
					found[bit] = append(found[bit], cephFeature{name.Name, match[2], incarnation})
				}
			}
		}
	}
	if len(found) == 0 {
		t.Fatal("no feature bit constants discovered in package ceph")
	}
	return found
}
