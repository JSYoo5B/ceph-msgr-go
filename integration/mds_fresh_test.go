package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

const mdsFreshLimit = uint32(1 << 20)

func mdsFreshExpectedKeyType(profile string) (uint16, error) {
	switch profile {
	case "aes":
		return cephx.AES, nil
	case "aes256k":
		return cephx.AES256K, nil
	default:
		return 0, errors.New("MDS fresh key and service profiles must each select aes or aes256k")
	}
}

func mdsFreshConnectionMode(profile string) (messenger.ConnectionMode, error) {
	// Public ConnectionMode uses zero for its default secure selection, while
	// this internal wire enum uses 2. Do not cast between these distinct enums.
	switch profile {
	case "crc":
		return messenger.CRCMode, nil
	case "secure":
		return messenger.SecureMode, nil
	default:
		return 0, errors.New("MDS fresh connection mode must explicitly select crc or secure")
	}
}

type nativeMDSFresh struct {
	StandbyName    string `json:"standby_name,omitempty"`
	StandbyGID     uint64 `json:"standby_gid,omitempty"`
	StandbySource  string `json:"standby_source_commit,omitempty"`
	MDSSource      string `json:"mds_source_commit"`
	Source         string `json:"source_commit"`
	Token          string `json:"token"`
	FSID           string `json:"fsid"`
	FSCID          int32  `json:"fscid"`
	FSName         string `json:"fs_name"`
	ClientIdentity string `json:"client_identity"`
	MDS            struct {
		Name      string `json:"name"`
		GID       uint64 `json:"gid"`
		Rank      int32  `json:"rank"`
		State     string `json:"state"`
		Endpoint  string `json:"endpoint"`
		Nonce     uint32 `json:"nonce"`
		Addresses []struct {
			Type  string `json:"type"`
			Addr  string `json:"addr"`
			Nonce uint32 `json:"nonce"`
		} `json:"addresses"`
	} `json:"mds"`
	BeforeSessions json.RawMessage `json:"before_sessions"`
	Filesystem     json.RawMessage `json:"filesystem"`
	FSDump         json.RawMessage `json:"fs_dump"`
	// Features are the CephFS features that the MON of the cluster lists.
	Features []struct {
		Index uint   `json:"index"`
		Name  string `json:"name"`
	} `json:"cephfs_features"`
}

// The start record covers the MON map and a specific rank. Subsequent
// session, command and CephFS receipts name the rank's build.
func (f nativeMDSFresh) matchesSources(t testing.TB, receipts ...string) bool {
	t.Helper()
	if f.Source != testcluster.ReleaseOf(t, "mon").Commit || f.MDSSource != testcluster.ReleaseOf(t, "mds."+f.MDS.Name).Commit {
		return false
	}
	if f.StandbyName != "" && (f.StandbyGID == 0 || f.StandbyGID == f.MDS.GID || f.StandbySource == f.MDSSource || f.StandbySource != testcluster.ReleaseOf(t, "mds."+f.StandbyName).Commit) {
		return false
	}
	for _, source := range receipts {
		if source != f.MDSSource {
			return false
		}
	}
	return true
}

func TestMDSFreshReceiptSource(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CEPH_MSGR_CONTROL_DIR", dir)
	mon := testcluster.CephRelease{Number: 21, Version: "21.2.2", Family: "umbrella", Commit: strings.Repeat("a", 40), Image: "mon"}
	rank := testcluster.CephRelease{Number: 19, Version: "19.2.9", Family: "squid", Commit: strings.Repeat("b", 40), Image: "rank"}
	data, err := json.Marshal(testcluster.Releases{Daemons: map[string]testcluster.CephRelease{"mon.a": mon, "mds.a": rank, "mds.b": mon}, Oracle: mon, MinimumMON: 21, RequiredOSD: "squid"})
	if err != nil {
		t.Fatal(err)
	}
	if err := testcluster.WritePublicEvidence(filepath.Join(dir, "daemon-releases.json"), data); err != nil {
		t.Fatal(err)
	}
	f := nativeMDSFresh{Source: mon.Commit, MDSSource: rank.Commit}
	f.MDS.Name = "a"
	if !f.matchesSources(t, rank.Commit) || f.matchesSources(t, mon.Commit) || f.matchesSources(t, "") {
		t.Fatal("receipt must name the rank build")
	}
	f.StandbyName, f.StandbyGID, f.StandbySource = "b", 72, mon.Commit
	if !f.matchesSources(t, rank.Commit) || f.receiptSource("restart-status") != rank.Commit || f.receiptSource("restart-adopt") != mon.Commit || !f.successor("a", "b", 72) || f.successor("a", "b", 73) || f.successor("a", "a", 72) {
		t.Fatal("replacement must be the observed standby with its original GID and build")
	}
	f.StandbySource = rank.Commit
	if f.matchesSources(t, rank.Commit) {
		t.Fatal("accepted original build for the standby")
	}
	f.StandbySource = mon.Commit
	f.MDSSource = mon.Commit
	if f.matchesSources(t, mon.Commit) {
		t.Fatal("a matching pair of incorrect MDS commits was accepted")
	}
}

// knows reports whether the MON lists a CephFS feature.
func (f nativeMDSFresh) knows(bit uint) bool {
	return bit < uint(len(f.Features)) && f.Features[bit].Index == bit
}

// The MDS offers all bits through CEPHFS_FEATURE_MAX in its OPEN.
// The MON can list newer features while an older MDS still serves the rank.
// See src/mds/cephfs_features.h at v17.2.8, v18.2.7 and v19.2.8.
func rankFeatures(release int) []byte {
	var count uint = 24
	switch release {
	case 17:
		count = 21
	case 18:
		count = 22
	}
	return binary.LittleEndian.AppendUint64(nil, 1<<count-1)
}

func (f nativeMDSFresh) supportedFeatures(t testing.TB) []byte {
	t.Helper()
	return rankFeatures(int(testcluster.ReleaseOf(t, "mds."+f.MDS.Name).Number))
}

// isFilesystemGrant reports whether the OPEN of an MDS lists one grant: any UID and
// path of the named filesystem, for reading and, if writeable, for writing.
// Quincy and Reef before 18.2.4 send MClientSession v5 without a grant list.
// An empty list is a different wire observation.
func isFilesystemGrant(version string, grants []cephmds.CapAuth, filesystem string, writeable bool) bool {
	if strings.HasPrefix(version, "17.2.") {
		return grants == nil
	}
	if patch, reef := strings.CutPrefix(version, "18.2."); reef {
		n, err := strconv.ParseUint(patch, 10, 32)
		if err != nil {
			return false
		}
		if n < 4 {
			return grants == nil
		}
	}
	if len(grants) != 1 {
		return false
	}
	g := grants[0]
	return g.UID == -1 && len(g.GIDs) == 0 && g.Path == "" && g.FilesystemName == filesystem && !g.RootSquash && g.Readable && g.Writeable == writeable
}

func TestFilesystemGrantOfEachRelease(t *testing.T) {
	grant := cephmds.CapAuth{UID: -1, FilesystemName: "fs", Readable: true}
	write, squash, path, uid := grant, grant, grant, grant
	write.Writeable, squash.RootSquash, path.Path, uid.UID = true, true, "dir", 0
	for name, c := range map[string]struct {
		release   string
		grants    []cephmds.CapAuth
		writeable bool
		want      bool
	}{
		"Reef before the grant list": {"18.2.2", nil, false, true},
		"Early Reef, writing":        {"18.2.2", nil, true, true},
		"Early Reef, an empty list":  {"18.2.2", []cephmds.CapAuth{}, false, false},
		"Early Reef with a list":     {"18.2.2", []cephmds.CapAuth{grant}, false, false},
		"Later Reef without a list":  {"18.2.10", nil, false, false},
		"Squid without a list":       {"19.2.2", nil, false, false},
		"Reef":                       {"18.2.4", []cephmds.CapAuth{grant}, false, true},
		"Reef, writing":              {"18.2.4", []cephmds.CapAuth{write}, true, true},
		"Reef without a list":        {"18.2.4", nil, false, false},
		"Reef, an empty list":        {"18.2.4", []cephmds.CapAuth{}, false, false},
		"Reef, two grants":           {"18.2.4", []cephmds.CapAuth{grant, grant}, false, false},
		"Reef, unwanted writing":     {"18.2.4", []cephmds.CapAuth{write}, false, false},
		"Reef, no writing":           {"18.2.4", []cephmds.CapAuth{grant}, true, false},
		"Reef, root squash":          {"18.2.4", []cephmds.CapAuth{squash}, false, false},
		"Reef, a path":               {"18.2.4", []cephmds.CapAuth{path}, false, false},
		"Reef, one UID":              {"18.2.4", []cephmds.CapAuth{uid}, false, false},
		"Quincy":                     {"17.2.8", nil, false, true},
		"Quincy, an empty list":      {"17.2.8", []cephmds.CapAuth{}, false, false},
		"Quincy with a list":         {"17.2.8", []cephmds.CapAuth{grant}, false, false},
	} {
		if got := isFilesystemGrant(c.release, c.grants, "fs", c.writeable); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

type nativeMDSFreshSessions struct {
	Source     string          `json:"source_commit"`
	Token      string          `json:"token"`
	RequestID  int64           `json:"request_id"`
	FSID       string          `json:"fsid"`
	FSCID      int32           `json:"fscid"`
	FSName     string          `json:"fs_name"`
	MDSGID     uint64          `json:"mds_gid"`
	Rank       int32           `json:"rank"`
	GlobalID   uint64          `json:"expected_global_id"`
	Present    bool            `json:"expected_global_id_present"`
	Sessions   json.RawMessage `json:"sessions"`
	Filesystem json.RawMessage `json:"filesystem"`
	FSDump     json.RawMessage `json:"fs_dump"`
}

func readMDSFreshJSON(path string, target any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer cleanuptest.Close(f)
	data, err := io.ReadAll(io.LimitReader(f, int64(mdsFreshLimit)+1))
	if err != nil {
		return err
	}
	if len(data) > int(mdsFreshLimit) {
		return errors.New("native MDS fresh evidence exceeds limit")
	}
	return json.Unmarshal(data, target)
}

func observeMDSFresh(ctx context.Context, dir string, oracle nativeMDSFresh, globalID uint64) (nativeMDSFreshSessions, error) {
	var result nativeMDSFreshSessions
	path := filepath.Join(dir, "mds-fresh-session-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	if err := testcluster.RequestControl(ctx, dir, "mds-fresh-observe", "mds-fresh-observed", oracle.Token, strconv.FormatUint(globalID, 10)); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	if result.Source == "" || result.Source != oracle.MDSSource || result.Token != oracle.Token || result.RequestID <= 0 || result.FSID != oracle.FSID || result.FSCID != oracle.FSCID || result.FSName != oracle.FSName || result.MDSGID != oracle.MDS.GID || result.Rank != oracle.MDS.Rank || result.GlobalID != globalID || result.Present {
		return result, errors.New("native MDS fresh observation scope differs or a CephFS session was opened")
	}
	var sessions []struct{ ID uint64 }
	if err := json.Unmarshal(result.Sessions, &sessions); err != nil || len(sessions) > 1024 {
		return result, errors.New("native MDS fresh session listing is invalid")
	}
	for _, s := range sessions {
		if s.ID == globalID {
			return result, errors.New("native listing contains fresh client's CephFS session")
		}
	}
	return result, nil
}

type mdsFreshEvidence struct {
	Source                  string                 `json:"source_commit"`
	Profile                 string                 `json:"osd_fixture_profile"`
	Identity                string                 `json:"identity"`
	GlobalID                uint64                 `json:"client_global_id"`
	ClientKeyType           uint16                 `json:"client_key_type"`
	MDSServiceKeyType       uint16                 `json:"mds_service_key_type"`
	ClientKeyProfile        string                 `json:"client_key_profile"`
	ServiceCipherProfile    string                 `json:"service_cipher_profile"`
	ConnectionMode          uint32                 `json:"connection_mode"`
	MONFeatures             uint64                 `json:"mon_features"`
	MDSFeatures             uint64                 `json:"mds_features"`
	Target                  ceph.Address           `json:"target"`
	ExpectedPeerRank        int32                  `json:"expected_server_ident_rank"`
	NativeDaemonGID         uint64                 `json:"native_daemon_gid"`
	NativeIdentityMeaning   string                 `json:"native_identity_meaning"`
	RequestedServices       uint32                 `json:"requested_services"`
	MONDialAttempts         uint32                 `json:"mon_dial_attempts"`
	MDSDialAttempts         uint32                 `json:"mds_dial_attempts"`
	SentFrameTags           []uint16               `json:"post_handshake_sent_frame_tags"`
	ReceivedFrameTags       []uint16               `json:"post_handshake_received_frame_tags"`
	KeepaliveHex            string                 `json:"keepalive_hex"`
	AckHex                  string                 `json:"ack_hex"`
	ACKVerified             bool                   `json:"ack_verified"`
	ApplicationMessagesSent uint32                 `json:"application_messages_sent"`
	TransportClosed         bool                   `json:"transport_closed"`
	NativeStart             nativeMDSFresh         `json:"native_start"`
	Before                  nativeMDSFreshSessions `json:"before"`
	After                   nativeMDSFreshSessions `json:"after"`
}

func mdsFreshKeepalive(ctx context.Context, tr *messenger.Transport, evidence *mdsFreshEvidence) error {
	// Handshake's setup context ceases to govern an admitted transport. This
	// separate I/O deadline and cancellation close bound the established wait.
	deadline := time.Now().Add(5 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := tr.Conn.SetDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = tr.Conn.Close() })
	defer stop()
	stamp := make([]byte, 8)
	now := time.Now()
	binary.LittleEndian.PutUint32(stamp, uint32(now.Unix()))
	binary.LittleEndian.PutUint32(stamp[4:], uint32(now.Nanosecond()))
	evidence.KeepaliveHex = hex.EncodeToString(stamp)
	if err := framelink.Writer(tr).Write(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{stamp}}); err != nil {
		return err
	}
	evidence.SentFrameTags = append(evidence.SentFrameTags, uint16(transport.Keepalive))
	for i := 0; i < 8; i++ {
		frame, err := framelink.Reader(tr).Read()
		if err != nil {
			return err
		}
		evidence.ReceivedFrameTags = append(evidence.ReceivedFrameTags, uint16(frame.Tag))
		if len(frame.Segments) != 1 || len(frame.Segments[0]) != 8 || binary.LittleEndian.Uint32(frame.Segments[0][4:]) >= 1_000_000_000 {
			return errors.New("invalid post-authentication MDS keepalive envelope")
		}
		switch frame.Tag {
		case transport.Keepalive:
			if err := framelink.Writer(tr).Write(transport.Frame{Tag: transport.KeepaliveAck, Segments: frame.Segments}); err != nil {
				return err
			}
			evidence.SentFrameTags = append(evidence.SentFrameTags, uint16(transport.KeepaliveAck))
		case transport.KeepaliveAck:
			evidence.AckHex = hex.EncodeToString(frame.Segments[0])
			if !bytes.Equal(frame.Segments[0], stamp) {
				return errors.New("MDS keepalive ACK timestamp differs")
			}
			evidence.ACKVerified = true
			return nil
		default:
			return fmt.Errorf("unexpected post-authentication MDS frame tag %d", frame.Tag)
		}
	}
	return errors.New("MDS did not acknowledge within the bounded control-frame count")
}

// TestCephMDSFreshIntegration accepts the internal fresh MDS handshake
// (policy.HandshakeFreshMDS) and one authenticated keepalive whose ACK must
// echo its timestamp. The native session list must not show the GlobalID: an
// accepted connection holds only a closed Session until OPEN
// (mds/MDSDaemon.cc). Not established: CephFS OPEN, sessions, metadata I/O,
// failover and replay.
//
//spec:live Messenger/CephX
//mixed:cluster ceph=21.2.2 peers_ceph=19.2.8 osd=1 osd_profile=replicated-pg-reply-v8 mds_fresh=1
//mixed:cluster ceph=19.2.8 peers_ceph=17.2.8 osd=1 osd_profile=replicated-pg-reply-v8 mds_fresh=1
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore osd_profile=replicated-pg-reply-v8 mds_fresh=1
//ceph:cluster ip_family=6 osd=1 osd_profile=replicated-pg-reply-v8 mds_fresh=1
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSFreshIntegration(t *testing.T) {
	if nativeProfile().MDSFresh != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_FRESH=1 for owned native MDS authentication and keepalive acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" {
		t.Fatal("MDS fresh acceptance requires the disposable fixture controller")
	}
	clientKeyProfile, serviceProfile := nativeProfile().KeyType, nativeProfile().ServiceCipher
	wantClientKey, err := mdsFreshExpectedKeyType(clientKeyProfile)
	if err != nil {
		t.Fatal("select dedicated client key profile", err)
	}
	wantServiceKey, err := mdsFreshExpectedKeyType(serviceProfile)
	if err != nil {
		t.Fatal("select MDS service ticket key profile", err)
	}
	mode, err := mdsFreshConnectionMode(nativeProfile().ConnectionMode)
	if err != nil {
		t.Fatal("select MDS fresh connection mode", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var oracle nativeMDSFresh
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &oracle); err != nil {
		t.Fatal("read owned MDS fresh oracle", err)
	}
	identity := os.Getenv("CEPH_MSGR_MDS_FRESH_IDENTITY")
	token, tokenErr := hex.DecodeString(oracle.Token)
	if !oracle.matchesSources(t) || tokenErr != nil || len(token) != 16 || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSCID < 0 || oracle.FSName == "" || identity != "client.mds-fresh-"+oracle.Token || oracle.ClientIdentity != identity || oracle.MDS.GID == 0 || oracle.MDS.Rank != 0 || oracle.MDS.State != "up:active" || oracle.MDS.Name == "" || oracle.MDS.Nonce == 0 {
		t.Fatal("owned active-rank MDS fresh oracle identity or provenance differs")
	}
	endpoint, err := netip.ParseAddrPort(oracle.MDS.Endpoint)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().Zone() != "" {
		t.Fatal("MDS fresh oracle requires a numeric unscoped endpoint")
	}
	target := ceph.Address{Type: 2, Nonce: oracle.MDS.Nonce, Endpoint: endpoint}
	matched := false
	for _, a := range oracle.MDS.Addresses {
		matched = matched || a.Type == "v2" && a.Addr == oracle.MDS.Endpoint && a.Nonce == target.Nonce
	}
	if !matched {
		t.Fatal("MDS fresh target differs from owned native address vector")
	}
	keyBytes, err := os.ReadFile(os.Getenv("CEPH_MSGR_MDS_FRESH_KEY_FILE"))
	if err != nil {
		t.Fatal("read dedicated MDS fresh credential", err)
	}
	key, err := cephx.ParseKey(strings.TrimSpace(string(keyBytes)))
	if err != nil {
		t.Fatal("parse dedicated MDS fresh credential", err)
	}
	if key.Type() != wantClientKey {
		t.Fatalf("dedicated client key type %d differs from selected profile type %d", key.Type(), wantClientKey)
	}
	services := ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeMDS
	auth, err := cephx.NewClient(identity, key, services)
	if err != nil {
		t.Fatal(err)
	}
	evidence := mdsFreshEvidence{Source: oracle.MDSSource, Profile: nativeProfile().OSDProfile, Identity: identity, ClientKeyType: key.Type(), ClientKeyProfile: clientKeyProfile, ServiceCipherProfile: serviceProfile, Target: target, ExpectedPeerRank: oracle.MDS.Rank, NativeDaemonGID: oracle.MDS.GID, RequestedServices: services, NativeStart: oracle,
		NativeIdentityMeaning: "native owned map identifies the daemon GID; ServerIdent identifies active rank 0; the MDS service key is shared and is not cryptographic proof of an individual daemon GID"}
	defer func() {
		data, err := json.Marshal(evidence)
		if err == nil && len(data) > 4<<20 {
			err = errors.New("MDS fresh public evidence exceeds output bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-fresh-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS fresh public evidence", err)
		}
	}()
	evidence.ConnectionMode = uint32(mode)
	monEndpoint := testcluster.PeerEndpoint("mon.a")
	monAddress, err := netip.ParseAddrPort(monEndpoint)
	if err != nil || monAddress.Port() == 0 {
		t.Fatal("fixture MON address is not numeric")
	}
	dial := testcluster.Dialer()
	evidence.MONDialAttempts++
	monConn, err := dial(ctx, "tcp", monEndpoint)
	if err != nil {
		t.Fatal("dial fixture MON once", err)
	}
	mon, err := policy.Handshake(ctx, monConn, policy.DialOptions{Target: ceph.Address{Type: 2, Endpoint: monAddress},
		Role:    1,
		Auth:    policy.MonAuth{Client: auth},
		Mode:    mode,
		Limit:   mdsFreshLimit,
		Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal("authenticate dedicated MDS fresh identity with MON", err)
	}
	defer cleanuptest.Close(mon.Conn) // Keep this authenticated identity alive through MDS acceptance.
	evidence.GlobalID, evidence.MONFeatures = auth.GlobalID, mon.Features
	if auth.GlobalID == 0 || mon.GlobalID != auth.GlobalID || auth.Services() != services {
		t.Fatal("dedicated CephX service or GlobalID receipt differs")
	}
	authorizer, err := auth.Authorizer(ceph.EntityTypeMDS)
	if err != nil {
		t.Fatal("obtain parsed MDS service ticket", err)
	}
	evidence.MDSServiceKeyType = authorizer.Key().Type()
	if evidence.MDSServiceKeyType != wantServiceKey {
		t.Fatalf("MDS service ticket key type %d differs from selected profile type %d", evidence.MDSServiceKeyType, wantServiceKey)
	}
	evidence.Before, err = observeMDSFresh(ctx, dir, oracle, auth.GlobalID)
	if err != nil {
		t.Fatal("native session absence before MDS connection", err)
	}
	evidence.MDSDialAttempts++
	mdsConn, err := dial(ctx, "tcp", target.Endpoint.String())
	if err != nil {
		t.Fatal("dial owned active MDS once", err)
	}
	mds, err := policy.HandshakeFreshMDS(ctx, mdsConn, policy.DialOptions{Target: target,
		Instance: nil,
		Auth:     policy.ServiceAuth{Authorizer: authorizer},
		Mode:     mode,
		Limit:    mdsFreshLimit,
		Timeout:  10 * time.Second}, oracle.MDS.Rank)
	if err != nil {
		t.Fatal("authenticate fresh MDS Messenger connection", err)
	}
	defer func() { _ = mds.Conn.Close(); evidence.TransportClosed = true }()
	evidence.MDSFeatures = mds.Features
	if mds.GlobalID != auth.GlobalID || mds.Features&^policy.Features != 0 || mds.Features&messenger.RequiredFeatures != messenger.RequiredFeatures {
		t.Fatal("fresh MDS identity or fixed feature contract differs")
	}
	if err := mdsFreshKeepalive(ctx, mds, &evidence); err != nil {
		t.Fatal("fresh authenticated MDS keepalive", err)
	}
	// Observe while the Messenger connection remains open. Authentication and
	// keepalive must not create a CephFS SessionMap entry for this GlobalID.
	evidence.After, err = observeMDSFresh(ctx, dir, oracle, auth.GlobalID)
	if err != nil {
		t.Fatal("native session absence on live MDS connection", err)
	}
	if evidence.Before.RequestID == evidence.After.RequestID {
		t.Fatal("native before/after observations reused a controller receipt")
	}
}

func TestMDSFreshNativeAddressSchema(t *testing.T) {
	// These independent native entity_addr_t::dump shapes retain a textual
	// transport type. The private ceph.Address uses numeric type 2 only after
	// matching a v2 native address, not while decoding the fixture receipt.
	for _, sample := range []string{
		`{"mds":{"endpoint":"192.0.2.8:6800","nonce":123,"addresses":[{"type":"v2","addr":"192.0.2.8:6800","nonce":123},{"type":"v1","addr":"192.0.2.8:6801","nonce":123}]}}`,
		`{"mds":{"endpoint":"[fd00::8]:6800","nonce":456,"addresses":[{"type":"v2","addr":"[fd00::8]:6800","nonce":456}]}}`,
	} {
		var oracle nativeMDSFresh
		if err := json.Unmarshal([]byte(sample), &oracle); err != nil {
			t.Fatal("native textual address type cannot be decoded", err)
		}
		if len(oracle.MDS.Addresses) == 0 || oracle.MDS.Addresses[0].Type != "v2" || oracle.MDS.Addresses[0].Addr != oracle.MDS.Endpoint || oracle.MDS.Addresses[0].Nonce != oracle.MDS.Nonce {
			t.Fatal("native address identity changed")
		}
		if _, err := netip.ParseAddrPort(oracle.MDS.Endpoint); err != nil {
			t.Fatal("native address is not a numeric host:port", err)
		}
	}
}

func TestMDSFreshRequiresExplicitKeyProfiles(t *testing.T) {
	for _, tc := range []struct {
		profile string
		want    uint16
	}{{"aes", 1}, {"aes256k", 2}, {"", 0}, {"aes256", 0}, {"AES256K", 0}, {"unknown", 0}} {
		got, err := mdsFreshExpectedKeyType(tc.profile)
		if got != tc.want || (err != nil) != (tc.want == 0) {
			t.Fatal("key profile was silently substituted", tc.profile, got, err)
		}
	}
}

func TestMDSFreshRequiresExplicitWireModeMapping(t *testing.T) {
	for _, tc := range []struct {
		profile string
		want    messenger.ConnectionMode
	}{{"crc", 1}, {"secure", 2}, {"", 0}, {"CRC", 0}, {"unknown", 0}} {
		got, err := mdsFreshConnectionMode(tc.profile)
		if got != tc.want || (err != nil) != (tc.want == 0) {
			t.Fatal("test profile was not mapped to its exact wire mode", tc.profile, got, err)
		}
	}
}

func (f nativeMDSFresh) successor(old, name string, gid uint64) bool {
	if f.StandbyName == "" {
		return name == old
	}
	return name != old && name == f.StandbyName && gid != 0 && gid == f.StandbyGID
}

func (f nativeMDSFresh) receiptSource(action string) string {
	if action == "restart-adopt" && f.StandbyName != "" {
		return f.StandbySource
	}
	return f.MDSSource
}
