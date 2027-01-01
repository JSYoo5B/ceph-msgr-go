package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// nativeMDSCephFSCharmapEntry is one planned entry of the charmap fixture: its
// original spelling and
// another spelling a stock client resolves to the same entry.
type nativeMDSCephFSCharmapEntry struct {
	Name  string `json:"name"`
	Probe string `json:"probe"`
}

type nativeMDSCephFSCharmapPlan struct {
	Dir           string                        `json:"dir"`
	Normalization string                        `json:"normalization"`
	Entries       []nativeMDSCephFSCharmapEntry `json:"entries"`
	Native        nativeMDSCephFSCharmapEntry   `json:"native"`
}

type nativeMDSCephFSCharmapText struct {
	CaseSensitive string `json:"casesensitive"`
	Normalization string `json:"normalization"`
	Encoding      string `json:"encoding"`
}

type nativeMDSCephFSCharmapListed struct {
	Name      string                      `json:"name"`
	DIno      uint64                      `json:"d_ino"`
	Stat      nativeMDSCephFSStat         `json:"stat"`
	Charmap   *nativeMDSCephFSCharmapText `json:"charmap"`
	TargetHex string                      `json:"target_hex"`
}

type nativeMDSCephFSCharmapProbe struct {
	Name string              `json:"name"`
	Stat nativeMDSCephFSStat `json:"stat"`
}

type nativeMDSCephFSCharmapOutput struct {
	Action         string                         `json:"action"`
	Path           string                         `json:"path"`
	NativeGlobalID uint64                         `json:"native_global_id"`
	Stat           *nativeMDSCephFSStat           `json:"stat"`
	Charmap        *nativeMDSCephFSCharmapText    `json:"charmap"`
	Entries        []nativeMDSCephFSCharmapListed `json:"entries"`
	Probes         []nativeMDSCephFSCharmapProbe  `json:"probes"`
}

// nativeMDSCephFSCharmapOrdered is the fixture's receipt of an ordered
// requirement (restart-fire-require): the requirement was added between the
// two rank status reads, while the filesystem was unjoinable.
type nativeMDSCephFSCharmapOrdered struct {
	Unjoinable    *nativeMDSCephFSMutation   `json:"unjoinable"`
	Required      *nativeMDSCephFSMutation   `json:"required"`
	BeforeRequire *nativeMDSCephFSRankStatus `json:"rank_status_before_requirement"`
	AfterRequire  *nativeMDSCephFSRankStatus `json:"rank_status_after_requirement"`
	MapAfter      *nativeMDSSessionsMap      `json:"map_after_requirement"`
	Joinable      bool                       `json:"joinable_after"`
}

// charmapWireNames is this test's consumer name policy for the plan's
// originals in a case-insensitive NFKC/UTF-8 directory: the name a stock
// client sends (Client::_wrap_name: NFKC, then full case folding), written
// out because the library applies no policy of its own. The native probes
// check each against the stock client's own wrapping.
var charmapWireNames = map[string]string{
	"\uff33\uff55\uff42-\uff24\uff49\uff52":                                     "sub-dir",
	"Cafe\u0301-File":                                                           "caf\u00e9-file",
	"\uff2e\uff4f\uff44\uff45":                                                  "node",
	"\uff33\uff59\uff4d-\uff2c\uff49\uff4e\uff4b":                               "sym-link",
	"\uff28\uff41\uff52\uff44-\uff2c\uff49\uff4e\uff4b":                         "hard-link",
	"\uff32\uff45\uff4e\uff41\uff4d\uff45\uff44":                                "renamed",
	"\uff21\uff46\uff54\uff45\uff52-\uff32\uff45\uff53\uff54\uff41\uff52\uff54": "after-restart",
	"\uff2e\uff41\uff54\uff49\uff56\uff45-\uff25\uff4e\uff54\uff52\uff59":       "native-entry",
}

// charmapPlanOrder is the operation that creates each planned entry, in the
// plan's order; the native oracle creates plan.Native.
var charmapPlanOrder = []string{"mkdir", "create", "mknod", "symlink", "link", "rename", "mkdir after restart"}

// TestCephFSCharmapWireNamesDifferFromTheirOriginals keeps the consumer
// policy table meaningful: every original is valid UTF-8 and differs from the
// name it is sent as, so a session that sent originals would not create the
// entries the stock client finds, and the wire names are distinct.
func TestCephFSCharmapWireNamesDifferFromTheirOriginals(t *testing.T) {
	seen := map[string]bool{}
	for original, wire := range charmapWireNames {
		if !utf8.ValidString(original) || !utf8.ValidString(wire) || original == wire || wire != strings.ToLower(wire) || seen[wire] || strings.ContainsAny(wire, "/\x00") {
			t.Fatalf("charmap policy entry %q -> %q is not a transformation the acceptance can observe", original, wire)
		}
		seen[wire] = true
	}
	if len(charmapWireNames) != len(charmapPlanOrder)+1 {
		t.Fatal("charmap policy table does not cover the planned entries", len(charmapWireNames))
	}
}

func cephfsMknodArgs(mode, rdev uint32) (a [cephfsArgsBytes]byte) {
	binary.LittleEndian.PutUint32(a[0:], mode)
	binary.LittleEndian.PutUint32(a[4:], rdev)
	return a
}

// charmapReply is one Go request and its first reply as received.
type charmapReply struct {
	Name          string
	Session       string
	Op            uint32
	Transaction   uint64
	Result        int32
	Safe          bool
	DentryName    string `json:",omitempty"`
	AlternateName string `json:",omitempty"`
	TargetIno     uint64 `json:",omitempty"`
	TargetMode    uint32 `json:",omitempty"`
	TargetNLink   uint32 `json:",omitempty"`
	Error         string `json:",omitempty"`
}

// TestCephMDSCephFSCharmapIntegration accepts the CHARMAP opt-in
// (Options.EnableCephFSCharmap) against a live Tentacle MDS, with the stock
// client as the independent namespace oracle. The native oracle marks an
// empty Go-created directory case-insensitive with NFKC normalization. A
// default CephFS session is refused (-EPERM, Server::can_handle_charmap) for
// mkdir, create, symlink, link and rename destination in it, with no entry
// left; its mknod is admitted, because the pinned handle_client_mknod has no
// such check, and removed at once. The opt-in session then
// performs each of the six with this test's consumer policy (the NFKC, folded
// name as the path and the original spelling as the alternate name), and
// every reply carries the wire name and the alternate name in its dentry
// lease. A new subdirectory inherits the charmap (Go InodeStat and native
// getxattr). The stock client lists each entry by its original spelling,
// resolves the original and another spelling to the Go inode, and reads the
// symlink target unchanged; Go finds the entry the stock client created by
// its wrapped name with the native original as the alternate name, and not
// by that original. The MDS transforms nothing: a lookup by an original name
// is ENOENT. The owned filesystem then requires CHARMAP (a journaled fixture
// toggle) across a restart of the owned MDS. The new incarnation admits the
// reconnect while the bit is required: it checks the requirement against the
// features its session map kept, because reconnect sends no feature bits. The
// reconnected session keeps CHARMAP in the native session record, the new
// incarnation refuses a default CephFS session with the native
// missing-feature reason, and after the requirement is removed the session
// creates one more entry, which the stock client resolves.
//
// A default CephFS session lacking the bit then holds a cap across a second
// restart, in which the fixture adds the requirement while the filesystem is
// unjoinable and no daemon holds rank 0 (restart-fire-require): an open
// session lacking a newly required bit is evicted only by an incarnation in
// reconnect or later. The new incarnation reads the requirement on its
// first MDSMap, OPENs the opt-in reconnect and answers the held session's
// reconnect with CLOSE (mds.ErrSessionReconnectDenied); its log names the
// missing bit 22 as the reason, and the denied session is gone from the
// native session map once the reconnect phase ends.
//
// Not exercised: a case-sensitive charmap, the nfd, nfc and nfkd
// normalizations, an encoding other than utf8, invalid UTF-8 names, a charmap
// on a nonempty directory, a rename inside or out of the charmap directory,
// a rename onto an existing entry, alternate names longer than the MDS
// limit, and multiple ranks (TestCephMDSCephFSRanksIntegration).
//
// It starts with Squid. Reef has neither the feature bit nor the charmap vxattrs.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-charmap since=19
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-charmap since=19
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSCharmapIntegration(t *testing.T) {
	sc := &charmapScenario{}

	if nativeProfile().MDSCephFSCompletion != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION=1 for owned CephFS charmap acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() {
		t.Fatal("charmap acceptance requires the owned completion fixture")
	}
	var stop context.CancelFunc
	sc.ctx, stop = context.WithTimeout(context.Background(), 9*time.Minute)
	t.Cleanup(stop)

	for _, read := range []struct {
		name   string
		target any
	}{{"mds-cephfs-completion-oracle.json", &sc.oracle}, {"mds-fresh-oracle.json", &sc.fresh}, {"mds-cephfs-completion-target.json", &sc.current}} {
		if err := readMDSFreshJSON(filepath.Join(dir, read.name), read.target); err != nil {
			t.Fatal(err)
		}
	}
	sc.identity, sc.key = os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_KEY_FILE")
	sc.plan = sc.oracle.Plan.Charmap
	planned := true
	for i, e := range sc.plan.Entries {
		planned = planned && charmapWireNames[e.Name] != "" && e.Probe != "" && e.Probe != e.Name && i < len(charmapPlanOrder)
	}
	if !testcluster.FixtureSource(sc.oracle.Source) || sc.oracle.Token != sc.fresh.Token || len(sc.oracle.Token) != 32 || sc.oracle.FSID != sc.fresh.FSID || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") ||
		sc.oracle.FSCID != sc.fresh.FSCID || sc.oracle.FSName != sc.fresh.FSName || sc.identity != "client.mds-cephfs-completion-"+sc.oracle.Token || sc.oracle.ClientIdentity != sc.identity ||
		sc.oracle.ClientCaps["mds"] != "allow rw fsname="+sc.fresh.FSName || sc.oracle.NativeCaps["mds"] != "allow rwps fsname="+sc.fresh.FSName || sc.oracle.Plan.Directory != "ceph-msgr-completion-"+sc.oracle.Token ||
		sc.plan.Dir != "charmap" || sc.plan.Normalization != "nfkc" || len(sc.plan.Entries) != len(charmapPlanOrder) || !planned || charmapWireNames[sc.plan.Native.Name] == "" || sc.plan.Native.Probe == "" ||
		!testcluster.FixtureSource(sc.current.Source) || sc.current.Token != sc.oracle.Token || sc.current.Adopted != 0 || sc.current.MDS.GID != sc.fresh.MDS.GID || sc.current.MDS.Nonce != sc.fresh.MDS.Nonce {
		t.Fatal("charmap oracle, native caps or closed plan differs")
	}
	sc.nativeControl = &mdsCephFSCompletionControl{dir: dir, token: sc.oracle.Token, fresh: sc.fresh, mds: sc.current.MDS, goGIDs: map[uint64]bool{}}

	sc.dials = newRecoveryDials(false, sc.current.MDS.Endpoint)
	sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.key, sc.dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableCephFSCharmap = true, true, true })
	sc.snap = sc.client.Snapshot()
	sc.nativeControl.goGIDs[sc.snap.GlobalID] = true
	if !bytes.Equal(mds.ClientFeatures(sc.client), mds.CephFSCharmapClientFeatures()) {
		t.Fatal("the opt-in client does not declare the charmap bitset", mds.ClientFeatures(sc.client))
	}

	sc.options = mds.SessionOptions{Metadata: sc.metadata("charmap"), RenewInterval: 2 * time.Second, MaxEvents: 1024}

	sc.inodes = map[string]uint64{}
	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.facts = map[string]any{"global_id": sc.snap.GlobalID, "shared_nonce": sc.snap.AddressNonce, "declared_hex": hex.EncodeToString(mds.ClientFeatures(sc.client)), "wire_names": charmapWireNames}

	caseTimes := map[string]int64{}
	t.Cleanup(func() {
		sc.facts["mds_dials"], sc.facts["osd_dials"] = sc.dials.attempts(), sc.dials.OSD.Load()
		if sc.agent != nil {
			sc.facts["agent"] = sc.agent.snapshot()
		}
		data, err := json.Marshal(map[string]any{"source_commit": testcluster.FixtureRelease(t).Commit, "plan": sc.plan, "facts": sc.facts, "replies": sc.replies, "native": sc.nativeControl.receipts, "case_ms": caseTimes})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("charmap evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-charmap-results.json"), data)
		}
		if err != nil {
			t.Error("preserve charmap evidence", err)
		}
	})

	sc.wantCharmap = cephmds.Charmap{CaseSensitive: false, Normalization: sc.plan.Normalization, Encoding: "utf8"}
	sc.nativeCharmap = nativeMDSCephFSCharmapText{CaseSensitive: "0", Normalization: sc.plan.Normalization, Encoding: "utf8"}

	leaf := func(name string, run func(*testing.T)) bool {
		at := time.Now()
		ok := t.Run(name, run)
		caseTimes[name] = time.Since(at).Milliseconds()
		if sc.agent != nil {
			if s := sc.agent.snapshot(); len(s.Errors) != 0 {
				t.Error("charmap cap agent", s.Errors)
				ok = false
			}
		}
		return ok
	}

	if !leaf("opt_in_session_and_native_charmap", sc.optInSessionAndNativeCharmap) {
		return
	}

	sc.symlinkTarget = sc.plan.Entries[1].Name

	if !leaf("default_profile_refused_in_charmap_directory", sc.defaultProfileRefusedInCharmapDirectory) {
		return
	}

	if !leaf("opt_in_creates_wrapped_entries", sc.optInCreatesWrappedEntries) {
		return
	}

	if !leaf("native_namespace_matches_wrapped_names", sc.nativeNamespaceMatchesWrappedNames) {
		return
	}

	if !leaf("restart_reconnect_keeps_the_declaration", sc.restartReconnectKeepsTheDeclaration) {
		return
	}

	if !leaf("reconnect_closed_for_a_missing_required_bit", sc.reconnectClosedForAMissingRequiredBit) {
		return
	}

	leaf("cleanup_unlink_release_close", sc.cleanupUnlinkReleaseClose)
}

type charmapScenario struct {
	ctx           context.Context
	oracle        nativeMDSCephFSCompletionOracle
	fresh         nativeMDSFresh
	current       nativeMDSCephFSTarget
	identity      string
	key           string
	plan          nativeMDSCephFSCharmapPlan
	nativeControl *mdsCephFSCompletionControl
	dials         *recoveryDials
	client        *control.Client
	snap          control.State
	options       mds.SessionOptions
	connection    *mds.Connection
	session       *mds.Session
	agent         *cephfsCapAgent
	epoch         uint32
	dirIno        uint64
	cIno          uint64
	linkIno       uint64
	renameIno     uint64
	inodes        map[string]uint64
	realms        map[uint64]cephmds.SnapRealm
	facts         map[string]any
	replies       []charmapReply
	wantCharmap   cephmds.Charmap
	nativeCharmap nativeMDSCephFSCharmapText
	symlinkTarget string
	nativeIno     uint64
}

func (sc *charmapScenario) target(d nativeMDSCephFSDaemon) mds.Target {
	return mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", d.Endpoint, d.Nonce)}
}

func (sc *charmapScenario) metadata(role string) map[string]string {
	return map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-" + role, "root": "/"}
}

func (sc *charmapScenario) req(t *testing.T, action string, args ...string) nativeMDSCephFSCompletionReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, action, args...)
	if err != nil {
		t.Fatal("charmap control", action, err)
	}
	return r
}

func (sc *charmapScenario) observe(t *testing.T, gid uint64) *nativeMDSSession {
	t.Helper()
	r := sc.req(t, "observe", strconv.FormatUint(gid, 10))
	sc.epoch = r.Map.Epoch
	return r.session(gid)
}

// submit sends one request on s and waits for its first reply; a
// successful unsafe reply is then made safe. It never fails on the
// result: the caller checks it.
func (sc *charmapScenario) submit(t *testing.T, label string, s *mds.Session, a *cephfsCapAgent, name string, r mds.Request) (mds.Reply, cephmds.Trace) {
	t.Helper()
	r.MDSMapEpoch = sc.epoch
	out, err := (cephfsConsumer{session: s, agent: a, realms: sc.realms}).request(sc.ctx, name, r, nil)
	e := charmapReply{Name: name, Session: label, Op: r.Op}
	e.Transaction, e.Result, e.Safe = out.tid(), out.first.Result, out.first.Safe
	trace := out.trace
	e.DentryName = trace.DentryName
	if trace.Lease != nil {
		e.AlternateName = string(trace.Lease.AlternateName)
	}
	if trace.Target != nil {
		e.TargetIno, e.TargetMode, e.TargetNLink = trace.Target.Ino, trace.Target.Mode, trace.Target.NLink
	}
	if err != nil {
		e.Error = err.Error()
	}
	sc.replies = append(sc.replies, e)
	if err != nil {
		t.Fatal(name, err)
	}
	return out.first, out.trace
}

func (sc *charmapScenario) getattr(t *testing.T, name string, ino uint64) cephmds.OptionalMetadata {
	t.Helper()
	first, trace := sc.submit(t, "charmap", sc.session, sc.agent, name, mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: ino}})
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != ino {
		t.Fatal("getattr differs", name, first.Result)
	}
	opt, err := mds.DecodeOptionalMetadata(trace.Target.OptionalMetadata)
	if err != nil {
		t.Fatalf("%s optional metadata %x: %v", name, trace.Target.OptionalMetadata, err)
	}
	return opt
}

func (sc *charmapScenario) hasCharmap(opt cephmds.OptionalMetadata) bool {
	return opt.Charmap != nil && *opt.Charmap == sc.wantCharmap && len(opt.Options) == 1 && opt.Options[0].Kind == cephmds.OptionalMetadataCharmap
}

// created checks a successful entry-creating reply: the dentry is the
// wire name in the charmap directory and its lease carries the original.
func (sc *charmapScenario) created(t *testing.T, name string, first mds.Reply, trace cephmds.Trace, wire, original string, mode uint32) uint64 {
	t.Helper()
	if first.Result != 0 || trace.Target == nil || trace.DirInode == nil || trace.DirInode.Ino != sc.cIno || trace.DentryName != wire || trace.Lease == nil ||
		string(trace.Lease.AlternateName) != original || trace.Target.Mode&0o170000 != mode {
		t.Fatalf("%s reply differs: result %d dentry %q lease %+v", name, first.Result, trace.DentryName, trace.Lease)
	}
	return trace.Target.Ino
}

// names reads the charmap directory with the stock client.
func (sc *charmapScenario) names(t *testing.T) *nativeMDSCephFSCharmapOutput {
	t.Helper()
	out := sc.req(t, "charmap-names").Charmap
	if out.Charmap == nil || *out.Charmap != sc.nativeCharmap || out.Stat == nil || out.Stat.Ino != sc.cIno {
		t.Fatal("native charmap directory readback differs", out.Charmap, out.Stat)
	}
	return out
}

func (sc *charmapScenario) probe(out *nativeMDSCephFSCharmapOutput, name string) nativeMDSCephFSStat {
	for _, p := range out.Probes {
		if p.Name == name {
			return p.Stat
		}
	}
	return nativeMDSCephFSStat{}
}

// requests builds the six entry-creating requests of one name in the
// charmap directory.
func (sc *charmapScenario) requests(wire string, alternate []byte, symlinkTarget string) map[string]mds.Request {
	at := cephmds.FilePath{Ino: sc.cIno, Path: wire}
	flags := uint32(cephmds.RequestFlagWantDentry)
	return map[string]mds.Request{
		"mkdir":  {Op: cephmds.OpMkdir, Flags: flags, Args: cephfsMkdirArgs(0o40755), Path: at, AlternateName: alternate},
		"create": {Op: cephmds.OpCreate, Flags: flags, Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: at, AlternateName: alternate},
		"mknod":  {Op: cephmds.OpMknod, Flags: flags, Args: cephfsMknodArgs(0o100644, 0), Path: at, AlternateName: alternate},
		// The target is the symlink's data: the MDS stores it unchanged.
		"symlink": {Op: cephmds.OpSymlink, Flags: flags, Path: at, Path2: cephmds.FilePath{Path: symlinkTarget}, AlternateName: alternate},
		"link":    {Op: cephmds.OpLink, Flags: flags, Path: at, Path2: cephmds.FilePath{Ino: sc.dirIno, Path: "link-source"}, AlternateName: alternate},
		"rename":  {Op: cephmds.OpRename, Flags: flags, Path: at, Path2: cephmds.FilePath{Ino: sc.dirIno, Path: "rename-source"}, AlternateName: alternate},
	}
}

// checkNative compares the stock client's view with the Go entries
// created so far (the first count planned entries) and the native entry.
func (sc *charmapScenario) checkNative(t *testing.T, count int, nativeIno uint64) *nativeMDSCephFSCharmapOutput {
	t.Helper()
	out := sc.names(t)
	want := map[string]uint64{sc.plan.Native.Name: nativeIno}
	for _, e := range sc.plan.Entries[:count] {
		want[e.Name] = sc.inodes[e.Name]
	}
	if len(out.Entries) != len(want) {
		t.Fatal("native listing of the charmap directory differs", out.Entries)
	}
	for _, e := range out.Entries {
		if want[e.Name] == 0 || e.DIno != want[e.Name] || e.Stat.Ino != want[e.Name] {
			t.Fatalf("native listing names %q (inode %d) instead of an original spelling with its Go inode", e.Name, e.DIno)
		}
		switch {
		case e.Name == sc.plan.Entries[0].Name || count > 6 && e.Name == sc.plan.Entries[6].Name:
			if e.Charmap == nil || *e.Charmap != sc.nativeCharmap {
				t.Fatal("native readback of an inherited charmap differs", e.Name, e.Charmap)
			}
		case e.Name == sc.plan.Entries[3].Name:
			if e.TargetHex != hex.EncodeToString([]byte(sc.symlinkTarget)) {
				t.Fatal("native symlink target differs", e.TargetHex)
			}
		}
	}
	for i, e := range append(slices.Clone(sc.plan.Entries), sc.plan.Native) {
		ino, exists := want[e.Name], true
		if i < len(sc.plan.Entries) && i >= count {
			ino, exists = 0, false
		}
		for _, spelling := range []string{e.Name, e.Probe} {
			if s := sc.probe(out, spelling); s.Exists != exists || s.Ino != ino || !exists && s.Errno != 2 {
				t.Fatalf("native stat of %q resolves to %+v, want inode %d", spelling, s, ino)
			}
		}
	}
	return out
}

func (sc *charmapScenario) optInSessionAndNativeCharmap(t *testing.T) {
	var err error
	if sc.connection, err = mds.Open(sc.ctx, sc.client, sc.target(sc.current.MDS)); err != nil {
		t.Fatal(err)
	}
	if sc.session, err = sc.connection.OpenSession(sc.ctx, sc.options); err != nil {
		t.Fatal(err)
	}
	sc.agent = startCephFSCapAgent(sc.ctx, sc.session)
	if err := checkNativeCephFSCharmapSession(sc.observe(t, sc.snap.GlobalID), sc.identity, sc.options.Metadata); err != nil {
		t.Fatal(err)
	}
	first, trace := sc.submit(t, "charmap", sc.session, sc.agent, "mkdir owned directory", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.oracle.Plan.Directory}})
	if first.Result != 0 || trace.Target == nil {
		t.Fatal("owned directory mkdir differs", first.Result)
	}
	sc.dirIno = trace.Target.Ino
	first, trace = sc.submit(t, "charmap", sc.session, sc.agent, "mkdir charmap directory", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Dir}})
	if first.Result != 0 || trace.Target == nil || trace.DentryName != sc.plan.Dir {
		t.Fatal("charmap directory mkdir differs", first.Result)
	}
	sc.cIno = trace.Target.Ino
	if opt := sc.getattr(t, "getattr charmap directory before", sc.cIno); opt.Options != nil || opt.Charmap != nil {
		t.Fatal("the charmap directory has options before the native change", opt)
	}
	set := sc.req(t, "charmap-set").Charmap
	if set.Charmap == nil || *set.Charmap != sc.nativeCharmap || set.Stat == nil || set.Stat.Ino != sc.cIno {
		t.Fatal("native charmap set readback differs", set.Charmap, set.Stat)
	}
	if opt := sc.getattr(t, "getattr charmap directory", sc.cIno); !sc.hasCharmap(opt) {
		t.Fatal("Go charmap differs from the native readback", opt)
	}
	// The link and rename sources live in the owned directory, which has
	// no charmap.
	for _, source := range []struct {
		name string
		ino  *uint64
	}{{"link-source", &sc.linkIno}, {"rename-source", &sc.renameIno}} {
		first, trace := sc.submit(t, "charmap", sc.session, sc.agent, "create "+source.name, mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry,
			Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: sc.dirIno, Path: source.name}})
		if first.Result != 0 || trace.Target == nil || trace.DentryName != source.name || !cephfsCreated(first.Extra, trace.Target.Ino) {
			t.Fatal("source create differs", source.name, first.Result)
		}
		*source.ino = trace.Target.Ino
		sc.agent.open(trace.Target.Ino, cephFileModeRDWR)
		if _, _, err := sc.agent.close(trace.Target.Ino, cephFileModeRDWR); err != nil {
			t.Fatal(err)
		}
	}
	sc.facts["owned_dir_ino"], sc.facts["charmap_ino"], sc.facts["link_source_ino"], sc.facts["rename_source_ino"] = sc.dirIno, sc.cIno, sc.linkIno, sc.renameIno
}

func (sc *charmapScenario) defaultProfileRefusedInCharmapDirectory(t *testing.T) {
	plain, _ := mdsCommandClient(t, sc.ctx, sc.identity, sc.key, sc.current.MDS.Endpoint, true, func(o *control.Options) { o.EnableCephFS = true })
	gid := plain.Snapshot().GlobalID
	sc.nativeControl.goGIDs[gid] = true
	conn, err := mds.Open(sc.ctx, plain, sc.target(sc.current.MDS))
	if err != nil {
		t.Fatal(err)
	}
	meta := sc.metadata("plain")
	s, err := conn.OpenSession(sc.ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second, MaxEvents: 1024})
	if err != nil {
		t.Fatal(err)
	}
	a := startCephFSCapAgent(sc.ctx, s)
	if err := checkNativeCephFSSession(sc.observe(t, gid), sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	// The names a consumer without the opt-in would send are irrelevant:
	// the MDS refuses before it reads them.
	ops := sc.requests("refused", nil, sc.symlinkTarget)
	for _, op := range []string{"mkdir", "create", "symlink", "link", "rename"} {
		first, _ := sc.submit(t, "plain", s, a, "plain "+op+" in charmap directory", ops[op])
		if first.Result != -1 || first.IsTarget {
			t.Fatalf("default CephFS %s in the charmap directory was not refused with -EPERM: %d", op, first.Result)
		}
	}
	// handle_client_mknod never calls can_handle_charmap: the pinned MDS
	// creates the node, without any name policy. It is removed at once,
	// before a stock client could list an entry with no alternate name.
	first, trace := sc.submit(t, "plain", s, a, "plain mknod in charmap directory", ops["mknod"])
	if first.Result != 0 || trace.Target == nil || trace.DentryName != "refused" || trace.Lease == nil || len(trace.Lease.AlternateName) != 0 {
		t.Fatal("default CephFS mknod in the charmap directory differs from the ungated native handler", first.Result)
	}
	sc.facts["plain_mknod_ino"] = trace.Target.Ino
	if first, _ := sc.submit(t, "plain", s, a, "plain unlink mknod", mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.cIno, Path: "refused"}}); first.Result != 0 {
		t.Fatal("remove the default CephFS mknod entry", first.Result)
	}
	listed := sc.names(t)
	if len(listed.Entries) != 0 {
		t.Fatal("a refused request left an entry in the charmap directory", listed.Entries)
	}
	first, trace = sc.submit(t, "plain", s, a, "plain lookup rename source", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.dirIno, Path: "rename-source"}})
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.renameIno {
		t.Fatal("the refused rename moved its source", first.Result)
	}
	items, barrier := a.releaseAll()
	if len(items) != 0 {
		if err := s.ReleaseCaps(sc.ctx, items, barrier); err != nil {
			t.Fatal(err)
		}
	}
	closing, cancel := context.WithTimeout(sc.ctx, 15*time.Second)
	err = s.Close(closing)
	cancel()
	if err != nil || s.Status().State != mds.SessionClosed {
		t.Fatal("default CephFS session close unconfirmed", err)
	}
	if sc.observe(t, gid) != nil {
		t.Fatal("default CephFS session remains in the native map")
	}
	sc.facts["plain_global_id"] = gid
}

func (sc *charmapScenario) optInCreatesWrappedEntries(t *testing.T) {
	modes := map[string]uint32{"mkdir": 0o040000, "create": 0o100000, "mknod": 0o100000, "symlink": 0o120000, "link": 0o100000, "rename": 0o100000}
	for i, op := range charmapPlanOrder[:6] {
		original := sc.plan.Entries[i].Name
		wire := charmapWireNames[original]
		first, trace := sc.submit(t, "charmap", sc.session, sc.agent, op+" "+wire, sc.requests(wire, []byte(original), sc.symlinkTarget)[op])
		ino := sc.created(t, op+" "+wire, first, trace, wire, original, modes[op])
		sc.inodes[original] = ino
		switch op {
		case "create":
			if !cephfsCreated(first.Extra, ino) {
				t.Fatal("create extra does not name the created inode", hex.EncodeToString(first.Extra))
			}
			sc.agent.open(ino, cephFileModeRDWR)
			if _, _, err := sc.agent.close(ino, cephFileModeRDWR); err != nil {
				t.Fatal(err)
			}
		case "link":
			if ino != sc.linkIno || trace.Target.NLink != 2 {
				t.Fatal("link did not add a second name to the source inode", ino, trace.Target.NLink)
			}
		case "rename":
			if ino != sc.renameIno {
				t.Fatal("rename did not move the source inode", ino)
			}
		}
	}
	// The new subdirectory inherits the charmap (handle_client_mkdir).
	if opt := sc.getattr(t, "getattr new subdirectory", sc.inodes[sc.plan.Entries[0].Name]); !sc.hasCharmap(opt) {
		t.Fatal("the new subdirectory did not inherit the charmap", opt)
	}
	// The MDS resolves only the wire name; the original is ENOENT.
	for _, e := range sc.plan.Entries[:6] {
		wire := charmapWireNames[e.Name]
		first, trace := sc.submit(t, "charmap", sc.session, sc.agent, "lookup "+wire, mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
			Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cIno, Path: wire}})
		if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.inodes[e.Name] || trace.Lease == nil || string(trace.Lease.AlternateName) != e.Name {
			t.Fatal("lookup by the wire name differs", wire, first.Result)
		}
		if first, _ := sc.submit(t, "charmap", sc.session, sc.agent, "lookup original "+wire, mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
			Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cIno, Path: e.Name}}); first.Result != -2 {
			t.Fatal("the MDS resolved an original spelling", e.Name, first.Result)
		}
	}
	sc.facts["inodes"] = sc.inodes
}

func (sc *charmapScenario) nativeNamespaceMatchesWrappedNames(t *testing.T) {
	made := sc.req(t, "charmap-create").Charmap
	if made.Stat == nil || !made.Stat.Exists || made.Stat.Ino == 0 {
		t.Fatal("native charmap entry create differs", made.Stat)
	}
	sc.nativeIno = made.Stat.Ino
	sc.facts["native_before_restart"] = sc.checkNative(t, 6, sc.nativeIno)
	wire := charmapWireNames[sc.plan.Native.Name]
	first, trace := sc.submit(t, "charmap", sc.session, sc.agent, "lookup native entry", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cIno, Path: wire}})
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.nativeIno || trace.DentryName != wire || trace.Lease == nil || string(trace.Lease.AlternateName) != sc.plan.Native.Name {
		t.Fatal("Go lookup of the native entry by its wire name differs", first.Result, trace.Lease)
	}
	if first, _ := sc.submit(t, "charmap", sc.session, sc.agent, "lookup native original", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cIno, Path: sc.plan.Native.Name}}); first.Result != -2 {
		t.Fatal("the MDS resolved the native original spelling", first.Result)
	}
	sc.inodes[sc.plan.Native.Name] = sc.nativeIno
}

func (sc *charmapScenario) restartReconnectKeepsTheDeclaration(t *testing.T) {
	// The owned filesystem requires CHARMAP across the restart. Applying
	// the requirement evicts nothing, because the open opt-in session
	// declares the bit.
	required := sc.req(t, "charmap-require-on")
	if required.Map == nil || len(required.Map.Required) != 1 || required.Map.Required["feature_22"] != "charmap" || required.Mutation == nil || required.Mutation.State != "applied" {
		t.Fatal("the charmap requirement was not applied", required.Map, required.Mutation)
	}
	if err := checkNativeCephFSCharmapSession(sc.observe(t, sc.snap.GlobalID), sc.identity, sc.options.Metadata); err != nil || sc.session.Status().State != mds.SessionOpen {
		t.Fatal("the charmap requirement disturbed the opt-in session", err, sc.session.Status())
	}
	sc.facts["required_before_restart"] = required.Map
	armed := sc.req(t, "restart-arm").Restart
	sc.facts["armed"] = armed
	sc.req(t, "restart-fire")
	select {
	case <-sc.session.Done():
	case <-time.After(45 * time.Second):
		t.Fatal("charmap session did not end after the restart")
	}
	lost := sc.session
	if lost.Status().State != mds.SessionLost || !describeRecoveryError(lost.Err()).SessionReset {
		t.Fatal("charmap session did not become Lost with RESET", lost.Status())
	}
	select {
	case <-sc.agent.done:
	case <-time.After(10 * time.Second):
		t.Fatal("old charmap cap agent did not stop")
	}
	caps, rs, err := sc.agent.reconnectState(sc.realms)
	if err != nil {
		t.Fatal(err)
	}
	// The renamed inode's short path is its new dentry: the consumer
	// sends the wire name wherever a name travels again.
	renamed := charmapWireNames[sc.plan.Entries[5].Name]
	for i := range caps {
		if caps[i].Ino == sc.renameIno {
			caps[i].PathBase, caps[i].Path = sc.cIno, renamed
		}
	}
	// The MDS issued caps with mkdir, create and regular-file mknod (not
	// symlink); the renamed file keeps its own. The linked inode keeps
	// its first dentry, link-source.
	for _, i := range []int{0, 1, 2, 5} {
		ino, wire := sc.inodes[sc.plan.Entries[i].Name], charmapWireNames[sc.plan.Entries[i].Name]
		if !slices.ContainsFunc(caps, func(c cephmds.CapReconnect) bool { return c.Ino == ino && c.PathBase == sc.cIno && c.Path == wire }) {
			t.Fatal("reconnect state lacks the wire path of a held cap", wire, ino)
		}
	}
	sc.facts["reconnect_caps"], sc.facts["reconnect_realms"], sc.facts["lost"] = caps, rs, lost.Status()
	status := restartStatus(func() *nativeMDSCephFSRankStatus { return sc.req(t, "restart-status").RankStatus })
	next := status.replacement(t, armed.Armed)
	sc.facts["replacement"] = next
	if err := sc.connection.Close(); err != nil {
		t.Fatal(err)
	}
	sc.dials.allowMDS(next.Endpoint)
	reconnect := cephfsReconnect{client: sc.client, target: sc.target(*next), lost: lost, state: mds.ReconnectState{Caps: caps, Realms: rs}, options: sc.options}
	reopened, calls, err := reconnect.open(sc.ctx, &sc.connection)
	if err != nil || len(calls) != 0 || reopened == nil || reopened.Status().State != mds.SessionOpen || reopened.Status().ReconnectedFrom != lost.Status().Generation ||
		reopened.Status().GlobalID != sc.snap.GlobalID || !mds.FeatureBitsetHas(reopened.Status().Open.SupportedFeatures, 22) {
		t.Fatal("charmap reconnect did not OPEN", err)
	}
	sc.session = reopened
	sc.agent = startCephFSCapAgentFrom(sc.ctx, reopened, sc.agent)
	sc.facts["reconnected"] = sc.session.Status()
	status.awaitActive(t, next, 60*time.Second)
	sc.req(t, "restart-adopt")
	native := sc.observe(t, sc.snap.GlobalID)
	if err := checkNativeCephFSCharmapSession(native, sc.identity, sc.options.Metadata); err != nil {
		t.Fatal("the new incarnation does not keep the CHARMAP declaration", err)
	}
	if !strings.HasSuffix(native.Address, ":0/"+strconv.FormatUint(uint64(sc.snap.AddressNonce), 10)) || native.Caps < int64(len(caps)) {
		t.Fatal("charmap reconnect changed native identity or lost held caps", native)
	}
	// The new incarnation read the requirement from its first MDSMap and
	// admitted the reconnect against the features its session map kept.
	// It refuses a default CephFS session with the native reason, which
	// prints the missing bit 22 as one feature_bitset_t block, and keeps
	// no session for it.
	plain, _ := mdsCommandClient(t, sc.ctx, sc.identity, sc.key, next.Endpoint, true, func(o *control.Options) { o.EnableCephFS = true })
	plainGID := plain.Snapshot().GlobalID
	sc.nativeControl.goGIDs[plainGID] = true
	plainConn, err := mds.Open(sc.ctx, plain, sc.target(*next))
	if err != nil {
		t.Fatal(err)
	}
	refused, err := plainConn.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata("required"), RenewInterval: 2 * time.Second})
	var rejected *mds.SessionRejectedError
	if refused != nil {
		closing, cancel := context.WithTimeout(sc.ctx, 15*time.Second)
		_ = refused.Close(closing)
		cancel()
	}
	if refused != nil || !errors.As(err, &rejected) || rejected.Reason != "missing required features '0x0000000000400000'" || rejected.Blocklisted || rejected.Flags != 0 ||
		rejected.Metadata["error_string"] != rejected.Reason {
		t.Fatal("the new incarnation did not refuse a default CephFS session while CHARMAP is required", err)
	}
	if sc.observe(t, plainGID) != nil {
		t.Fatal("the refused default CephFS session is in the native session map")
	}
	sc.facts["required_reject_reason"] = rejected.Reason
	restored := sc.req(t, "charmap-require-off")
	if restored.Map == nil || len(restored.Map.Required) != 0 || restored.Mutation == nil || restored.Mutation.State != "restored" {
		t.Fatal("the charmap requirement was not restored", restored.Map, restored.Mutation)
	}
	// The new incarnation honors the kept declaration: one more entry.
	original := sc.plan.Entries[6].Name
	wire := charmapWireNames[original]
	first, trace := sc.submit(t, "charmap", sc.session, sc.agent, "mkdir "+wire+" after restart", sc.requests(wire, []byte(original), sc.symlinkTarget)["mkdir"])
	sc.inodes[original] = sc.created(t, "mkdir after restart", first, trace, wire, original, 0o040000)
	if opt := sc.getattr(t, "getattr subdirectory after restart", sc.inodes[original]); !sc.hasCharmap(opt) {
		t.Fatal("the subdirectory created after the restart did not inherit the charmap", opt)
	}
	sc.facts["native_after_restart"] = sc.checkNative(t, 7, sc.nativeIno)
	if sc.dials.OSD.Load() != 0 || sc.client.Snapshot().GlobalID != sc.snap.GlobalID || sc.client.Snapshot().AddressNonce != sc.snap.AddressNonce {
		t.Fatal("charmap reconnect issued object I/O or changed client identity")
	}
}

func (sc *charmapScenario) reconnectClosedForAMissingRequiredBit(t *testing.T) {
	// A default CephFS session that lacks bit 22 holds a cap across a
	// second restart. The fixture adds the requirement while no daemon
	// holds the rank, so no incarnation could evict the session for it.
	before := sc.nativeControl.mds
	plainDials := newRecoveryDials(false, before.Endpoint)
	plain := recoveryClient(t, sc.ctx, sc.identity, sc.key, plainDials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS = true, true })
	plainSnap := plain.Snapshot()
	sc.nativeControl.goGIDs[plainSnap.GlobalID] = true
	plainConn, err := mds.Open(sc.ctx, plain, sc.target(before))
	if err != nil {
		t.Fatal(err)
	}
	plainOptions := mds.SessionOptions{Metadata: sc.metadata("missing"), RenewInterval: 2 * time.Second, MaxEvents: 1024}
	held, err := plainConn.OpenSession(sc.ctx, plainOptions)
	if err != nil {
		t.Fatal(err)
	}
	heldAgent := startCephFSCapAgent(sc.ctx, held)
	if err := checkNativeCephFSSession(sc.observe(t, plainSnap.GlobalID), sc.identity, plainOptions.Metadata); err != nil {
		t.Fatal(err)
	}
	first, trace := sc.submit(t, "missing", held, heldAgent, "getattr charmap directory held across the restart",
		mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cIno}})
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.cIno {
		t.Fatal("held session getattr differs", first.Result)
	}
	armed := sc.req(t, "restart-arm").Restart
	fired := sc.req(t, "restart-fire-require")
	o := fired.Ordered
	unheld := func(s *nativeMDSCephFSRankStatus) bool {
		return s != nil && s.Rank0 == nil && len(s.Daemons) == 0 && slices.Contains(s.Failed, 0) && !s.ArmedPresent
	}
	if o == nil || o.Unjoinable == nil || o.Unjoinable.State != "restored" || o.Required == nil || o.Required.State != "applied" || !o.Joinable ||
		!unheld(o.BeforeRequire) || !unheld(o.AfterRequire) || o.MapAfter == nil || len(o.MapAfter.Required) != 1 || o.MapAfter.Required["feature_22"] != "charmap" ||
		o.AfterRequire.MDSMapEpoch < o.MapAfter.Epoch {
		t.Fatalf("the requirement was not added while no daemon held the rank: %+v", o)
	}
	sc.facts["ordered_requirement"], sc.facts["second_armed"] = o, armed
	lost := map[string]*mds.Session{"charmap": sc.session, "missing": held}
	for name, s := range lost {
		select {
		case <-s.Done():
		case <-time.After(45 * time.Second):
			t.Fatal("session did not end after the second restart", name)
		}
		if s.Status().State != mds.SessionLost || !describeRecoveryError(s.Err()).SessionReset {
			t.Fatal("session did not become Lost with RESET", name, s.Status())
		}
	}
	for _, a := range []*cephfsCapAgent{sc.agent, heldAgent} {
		select {
		case <-a.done:
		case <-time.After(10 * time.Second):
			t.Fatal("a cap agent did not stop after the second restart")
		}
	}
	caps, rs, err := sc.agent.reconnectState(sc.realms)
	if err != nil {
		t.Fatal(err)
	}
	renamed := charmapWireNames[sc.plan.Entries[5].Name]
	for i := range caps {
		if caps[i].Ino == sc.renameIno {
			caps[i].PathBase, caps[i].Path = sc.cIno, renamed
		}
	}
	heldCaps, heldRealms, err := heldAgent.reconnectState(sc.realms)
	if err != nil || !slices.ContainsFunc(heldCaps, func(c cephmds.CapReconnect) bool { return c.Ino == sc.cIno }) {
		t.Fatal("the held session has no reconnect cap on the charmap directory", heldCaps, err)
	}
	status := restartStatus(func() *nativeMDSCephFSRankStatus { return sc.req(t, "restart-status").RankStatus })
	next := status.replacement(t, armed.Armed)
	sc.facts["second_replacement"] = next
	sc.req(t, "mds-log-mark")
	if err := sc.connection.Close(); err != nil {
		t.Fatal(err)
	}
	sc.dials.allowMDS(next.Endpoint)
	reconnect := cephfsReconnect{client: sc.client, target: sc.target(*next), lost: sc.session, state: mds.ReconnectState{Caps: caps, Realms: rs}, options: sc.options}
	reopened, calls, err := reconnect.open(sc.ctx, &sc.connection)
	if err != nil || len(calls) != 0 || reopened == nil || reopened.Status().State != mds.SessionOpen || reopened.Status().GlobalID != sc.snap.GlobalID {
		t.Fatal("the opt-in reconnect did not OPEN while CHARMAP is required", err)
	}
	sc.session = reopened
	sc.agent = startCephFSCapAgentFrom(sc.ctx, reopened, sc.agent)
	// The held session reconnects to the same incarnation, which checks
	// the requirement against the features its session map kept.
	if err := plainConn.Close(); err != nil {
		t.Fatal(err)
	}
	plainDials.allowMDS(next.Endpoint)
	plainConn2, err := mds.Open(sc.ctx, plain, sc.target(*next))
	if err != nil {
		t.Fatal(err)
	}
	opening, cancel := context.WithTimeout(sc.ctx, 30*time.Second)
	denied, _, err := plainConn2.ReconnectSession(opening, held, mds.ReconnectState{Caps: heldCaps, Realms: heldRealms}, plainOptions)
	cancel()
	sc.facts["missing_reconnect_error"] = describeRecoveryError(err)
	if denied != nil || !errors.Is(err, mds.ErrSessionReconnectDenied) || !errors.Is(err, mds.ErrSessionClosed) {
		t.Fatal("the reconnect of a session lacking the required bit was not answered CLOSE", err)
	}
	status.awaitActive(t, next, 90*time.Second)
	sc.req(t, "restart-adopt")
	// The pinned handler logs the reason once without the client and once
	// in the cluster log line that names it; the opt-in reconnect is the
	// only other one in the window.
	log := sc.req(t, "mds-log", strconv.FormatUint(plainSnap.GlobalID, 10), strconv.FormatUint(uint64(plainSnap.AddressNonce), 10)).Log
	sc.facts["denial_log"] = log
	if log == nil || len(log.find("missing required features '0x0000000000400000', ignoring reconnect, sending close")) != 1 ||
		len(log.find(fmt.Sprintf("denied reconnect attempt from client.%d ", plainSnap.GlobalID), "(missing required features '0x0000000000400000')")) != 1 {
		t.Fatal("the daemon log lacks exactly one missing-feature reconnect denial of the held client", log)
	}
	if sc.observe(t, plainSnap.GlobalID) != nil {
		t.Fatal("the denied session remains in the native session map")
	}
	if err := checkNativeCephFSCharmapSession(sc.observe(t, sc.snap.GlobalID), sc.identity, sc.options.Metadata); err != nil {
		t.Fatal("the opt-in session lost its declaration across the second restart", err)
	}
	restored := sc.req(t, "charmap-require-off")
	if restored.Map == nil || len(restored.Map.Required) != 0 || restored.Mutation == nil || restored.Mutation.State != "restored" {
		t.Fatal("the ordered charmap requirement was not restored", restored.Map, restored.Mutation)
	}
	if err := plainConn2.Close(); err != nil {
		t.Fatal(err)
	}
	if plainDials.OSD.Load() != 0 || plain.Snapshot().GlobalID != plainSnap.GlobalID {
		t.Fatal("the denied client issued object I/O or changed identity")
	}
}

func (sc *charmapScenario) cleanupUnlinkReleaseClose(t *testing.T) {
	for _, e := range append(slices.Clone(sc.plan.Entries), sc.plan.Native) {
		op := cephmds.OpUnlink
		if e.Name == sc.plan.Entries[0].Name || e.Name == sc.plan.Entries[6].Name {
			op = cephmds.OpRmdir
		}
		wire := charmapWireNames[e.Name]
		if first, _ := sc.submit(t, "charmap", sc.session, sc.agent, "remove "+wire, mds.Request{Op: op, Path: cephmds.FilePath{Ino: sc.cIno, Path: wire}}); first.Result != 0 {
			t.Fatal("remove charmap entry", wire, first.Result)
		}
	}
	for _, step := range []struct {
		op   uint32
		base uint64
		name string
	}{{cephmds.OpUnlink, sc.dirIno, "link-source"}, {cephmds.OpRmdir, sc.dirIno, sc.plan.Dir}, {cephmds.OpRmdir, 1, sc.oracle.Plan.Directory}} {
		if first, _ := sc.submit(t, "charmap", sc.session, sc.agent, "remove "+step.name, mds.Request{Op: step.op, Path: cephmds.FilePath{Ino: step.base, Path: step.name}}); first.Result != 0 {
			t.Fatal("remove", step.name, first.Result)
		}
	}
	native, err := sc.nativeControl.stat(sc.ctx, "dir")
	if err != nil || native.Exists || native.Errno != 2 {
		t.Fatal("native owned directory remained", native, err)
	}
	items, barrier := sc.agent.releaseAll()
	if len(items) != 0 {
		if err := sc.session.ReleaseCaps(sc.ctx, items, barrier); err != nil {
			t.Fatal(err)
		}
	}
	closing, cancel := context.WithTimeout(sc.ctx, 15*time.Second)
	err = sc.session.Close(closing)
	cancel()
	if err != nil || sc.session.Status().State != mds.SessionClosed {
		t.Fatal("charmap close unconfirmed", err)
	}
	if sc.observe(t, sc.snap.GlobalID) != nil {
		t.Fatal("charmap session remains in the native map")
	}
}
