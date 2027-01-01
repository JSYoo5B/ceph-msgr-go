package integration_test

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"

	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// nativeMDSCephFSConsumerPlan is the consumer-request plan of the completion
// fixture.
type nativeMDSCephFSConsumerPlan struct {
	Dir        string   `json:"dir"`
	File       string   `json:"file"`
	Snapshots  []string `json:"snapshots"`
	ObjectSize uint64   `json:"object_size"`
	Objects    uint64   `json:"objects"`
	Overwrite  struct {
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
	} `json:"overwrite"`
	Append struct {
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
	} `json:"append"`
	MaxObjects uint64 `json:"max_objects"`
	Vxattrs    []struct {
		Target string `json:"target"`
		Name   string `json:"name"`
	} `json:"vxattrs"`
}

type nativeMDSCephFSConsumerOutput struct {
	Action         string                `json:"action"`
	Path           string                `json:"path"`
	NativeGlobalID uint64                `json:"native_global_id"`
	DiffGlobalID   uint64                `json:"diff_global_id"`
	Stat           *nativeMDSCephFSStat  `json:"stat"`
	FileStat       *nativeMDSCephFSStat  `json:"file_stat"`
	Snapshots      []nativeMDSCephFSStat `json:"snapshot_file_stats"`
	Written        [][2]uint64           `json:"written"`
	Vxattrs        []struct {
		Target   string `json:"target"`
		Name     string `json:"name"`
		Errno    int    `json:"errno"`
		ValueHex string `json:"value_hex"`
	} `json:"vxattrs"`
	Pages []struct {
		Return int         `json:"return"`
		Blocks [][2]uint64 `json:"blocks"`
	} `json:"pages"`
}

// cephfsErrNoData is the Linux ENODATA the MDS answers for an absent vxattr.
const cephfsErrNoData = -61

// cephfsBlockdiffArgs packs ceph_mds_request_args.blockdiff: the scan index
// and the number of data objects to scan (the MDS caps it at its
// mds_file_blockdiff_max_concurrent_object_scans).
func cephfsBlockdiffArgs(scanIdx, maxObjects uint64) (a [cephfsArgsBytes]byte) {
	binary.LittleEndian.PutUint64(a[0:], scanIdx)
	binary.LittleEndian.PutUint64(a[8:], maxObjects)
	return a
}

// decodeCephFSVxattrExtra is the consumer's decoder of a GETVXATTR reply's
// extra: a v1/compat1 envelope around one string
// (Server::handle_client_getvxattr at the pinned tag).
func decodeCephFSVxattrExtra(extra []byte) (string, error) {
	if len(extra) < 10 || extra[0] != 1 || extra[1] != 1 {
		return "", errors.New("GETVXATTR extra lacks its v1/compat1 envelope")
	}
	if n := binary.LittleEndian.Uint32(extra[2:]); uint64(n) != uint64(len(extra)-6) {
		return "", errors.New("GETVXATTR envelope length differs from the extra")
	}
	if n := binary.LittleEndian.Uint32(extra[6:]); uint64(n) != uint64(len(extra)-10) {
		return "", errors.New("GETVXATTR string length differs from the envelope")
	}
	return string(extra[10:]), nil
}

// cephfsBlockdiffPage is one decoded FILE_BLOCKDIFF reply extra (BlockDiff:
// rval, the next scan index and the changed extents as an interval set).
type cephfsBlockdiffPage struct {
	Rval    int32
	ScanIdx uint64
	Blocks  [][2]uint64
}

// decodeCephFSBlockdiffExtra is the consumer's decoder of a FILE_BLOCKDIFF
// reply's extra: v1/compat1, s32 rval, u64 scan_idx and the interval set as a
// u32 count of (u64 offset, u64 length) pairs (BlockDiff::encode,
// interval_set encoding at the pinned tag). The extents must be ordered,
// disjoint and nonempty, as an interval set is.
func decodeCephFSBlockdiffExtra(extra []byte) (cephfsBlockdiffPage, error) {
	var page cephfsBlockdiffPage
	if len(extra) < 22 || extra[0] != 1 || extra[1] != 1 {
		return page, errors.New("FILE_BLOCKDIFF extra lacks its v1/compat1 envelope")
	}
	if n := binary.LittleEndian.Uint32(extra[2:]); uint64(n) != uint64(len(extra)-6) {
		return page, errors.New("FILE_BLOCKDIFF envelope length differs from the extra")
	}
	page.Rval, page.ScanIdx = int32(binary.LittleEndian.Uint32(extra[6:])), binary.LittleEndian.Uint64(extra[10:])
	count := binary.LittleEndian.Uint32(extra[18:])
	if uint64(count) != uint64(len(extra)-22)/16 || (len(extra)-22)%16 != 0 {
		return page, errors.New("FILE_BLOCKDIFF extent count differs from the extra")
	}
	page.Blocks = [][2]uint64{}
	var end uint64
	for i := range int(count) {
		at := 22 + 16*i
		b := [2]uint64{binary.LittleEndian.Uint64(extra[at:]), binary.LittleEndian.Uint64(extra[at+8:])}
		if b[1] == 0 || b[0]+b[1] < b[0] || i > 0 && b[0] <= end {
			return page, errors.New("FILE_BLOCKDIFF extents are not an interval set")
		}
		end = b[0] + b[1]
		page.Blocks = append(page.Blocks, b)
	}
	return page, nil
}

// TestCephFSConsumerReplyExtraDecoders checks the test's GETVXATTR and
// FILE_BLOCKDIFF extra decoders on hand-built bytes laid out as the pinned
// encoders write them, and their refusals.
func TestCephFSConsumerReplyExtraDecoders(t *testing.T) {
	vx := []byte{1, 1, 5, 0, 0, 0, 1, 0, 0, 0, '0'}
	if s, err := decodeCephFSVxattrExtra(vx); err != nil || s != "0" {
		t.Fatal("vxattr extra", s, err)
	}
	for _, bad := range [][]byte{nil, vx[:9], append([]byte{2}, vx[1:]...), append(bytes.Clone(vx), 0), {1, 1, 5, 0, 0, 0, 2, 0, 0, 0, '0'}} {
		if _, err := decodeCephFSVxattrExtra(bad); err == nil {
			t.Fatalf("vxattr extra %x accepted", bad)
		}
	}
	page := func(rval int32, scan uint64, blocks ...[2]uint64) []byte {
		b := []byte{1, 1, 0, 0, 0, 0}
		b = binary.LittleEndian.AppendUint32(b, uint32(rval))
		b = binary.LittleEndian.AppendUint64(b, scan)
		b = binary.LittleEndian.AppendUint32(b, uint32(len(blocks)))
		for _, x := range blocks {
			b = binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(b, x[0]), x[1])
		}
		binary.LittleEndian.PutUint32(b[2:], uint32(len(b)-6))
		return b
	}
	got, err := decodeCephFSBlockdiffExtra(page(1, 2, [2]uint64{73728, 4096}, [2]uint64{262144, 65536}))
	if err != nil || !reflect.DeepEqual(got, cephfsBlockdiffPage{1, 2, [][2]uint64{{73728, 4096}, {262144, 65536}}}) {
		t.Fatal("blockdiff extra", got, err)
	}
	if got, err := decodeCephFSBlockdiffExtra(page(0, 4)); err != nil || got.Rval != 0 || got.ScanIdx != 4 || len(got.Blocks) != 0 {
		t.Fatal("empty blockdiff extra", got, err)
	}
	truncated := page(1, 2, [2]uint64{1, 2})
	for _, bad := range [][]byte{truncated[:len(truncated)-1], page(1, 2, [2]uint64{8, 0}), page(1, 2, [2]uint64{8, 8}, [2]uint64{12, 1}), page(1, 2, [2]uint64{^uint64(0), 2}),
		append([]byte{1, 2}, truncated[2:]...)} {
		if _, err := decodeCephFSBlockdiffExtra(bad); err == nil {
			t.Fatalf("blockdiff extra %x accepted", bad)
		}
	}
}

// consumerReply is one Go request and its reply as received.
type consumerReply struct {
	Name        string
	Op          uint32
	Transaction uint64
	Result      int32
	Safe        bool
	ExtraHex    string `json:",omitempty"`
	Error       string `json:",omitempty"`
}

// TestCephMDSCephFSConsumerRequestsIntegration sends GETVXATTR and
// FILE_BLOCKDIFF from a default CephFS session, through the raw Submit path,
// against a live Tentacle MDS, with the stock client as the independent
// oracle. The session declares neither op_getvxattr (bit 17) nor blockdiff
// (bit 23), as its native session record shows, and the MDS still answers
// both: at the pinned tag it reads neither bit, while the stock client
// refuses each request locally unless the MDS advertises it, which this
// MDS's OPEN does. The library adds nothing for either request: the consumer
// packs the vxattr name as the second path, the blockdiff scan index and page
// size into the request arguments, the snapshot files as
// <directory inode>/<empty snapdir component>/<snapshot>/<file> paths, and
// decodes each reply's extra itself.
//
// The native oracle sets a 64 KiB object layout on an empty Go-created
// directory, writes four objects of a file, takes a snapshot, overwrites a
// range inside the second object, appends a fifth object and takes a second
// snapshot. Go reads nine vxattrs of the directory and the file; each value
// equals the stock client's getxattr of it (which the stock client also asks
// the MDS for), and the two the MDS reports absent are -ENODATA for both,
// as are a non-ceph name and an unknown ceph name. Go then pages the diff
// between the snapshots two objects at a time; every page (rval, extents)
// equals the corresponding page the stock client's ceph_file_blockdiff
// returned with the same page size, the scan index advances by the page size,
// and the union of the extents is exactly the overwritten range and the
// appended tail. A diff of the same snapshot twice ends at once with no
// extents, and a diff of the snapshotted directories is -EINVAL. The session
// record is unchanged afterwards; the oracle removes the snapshots and the
// file and Go removes both directories.
//
// Not exercised: the MDS-side feature advertisement missing (a Tentacle MDS
// always advertises both bits), a diff across a layout change, holes, files
// larger than one page per object scan bound, vxattrs that need a
// filesystem setting (pins, quiesce, subvolumes) and multiple ranks.
//
// It starts with Squid. Neither the MDS nor libcephfs of Reef has the block diff.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-consumer-requests since=19
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-consumer-requests since=19
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSConsumerRequestsIntegration(t *testing.T) {
	sc := &consumerScenario{}

	if nativeProfile().MDSCephFSCompletion != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION=1 for owned CephFS consumer-request acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() {
		t.Fatal("consumer-request acceptance requires the owned completion fixture")
	}
	var stop context.CancelFunc
	sc.ctx, stop = context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(stop)

	var fresh nativeMDSFresh
	var current nativeMDSCephFSTarget
	for _, read := range []struct {
		name   string
		target any
	}{{"mds-cephfs-completion-oracle.json", &sc.oracle}, {"mds-fresh-oracle.json", &fresh}, {"mds-cephfs-completion-target.json", &current}} {
		if err := readMDSFreshJSON(filepath.Join(dir, read.name), read.target); err != nil {
			t.Fatal(err)
		}
	}
	sc.identity, sc.key = os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_KEY_FILE")
	sc.plan = sc.oracle.Plan.Consumer
	const object = 64 << 10
	if !testcluster.FixtureSource(sc.oracle.Source) || sc.oracle.Token != fresh.Token || len(sc.oracle.Token) != 32 || sc.oracle.FSID != fresh.FSID || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") ||
		sc.oracle.FSCID != fresh.FSCID || sc.oracle.FSName != fresh.FSName || sc.identity != "client.mds-cephfs-completion-"+sc.oracle.Token || sc.oracle.ClientIdentity != sc.identity ||
		sc.oracle.ClientCaps["mds"] != "allow rw fsname="+fresh.FSName || sc.oracle.NativeCaps["mds"] != "allow rwps fsname="+fresh.FSName || sc.oracle.Plan.Directory != "ceph-msgr-completion-"+sc.oracle.Token ||
		sc.plan.Dir != "bdiff" || sc.plan.File != "file" || len(sc.plan.Snapshots) != 2 || sc.plan.ObjectSize != object || sc.plan.Objects != 4 || sc.plan.MaxObjects != 2 ||
		sc.plan.Overwrite.Offset != object+8<<10 || sc.plan.Overwrite.Length != 4<<10 || sc.plan.Append.Offset != 4*object || sc.plan.Append.Length != object || len(sc.plan.Vxattrs) != 9 ||
		!testcluster.FixtureSource(current.Source) || current.Token != sc.oracle.Token || current.Adopted != 0 || current.MDS.GID != fresh.MDS.GID || current.MDS.Nonce != fresh.MDS.Nonce {
		t.Fatal("consumer-request oracle, native caps or closed plan differs")
	}
	sc.nativeControl = &mdsCephFSCompletionControl{dir: dir, token: sc.oracle.Token, fresh: fresh, mds: current.MDS, goGIDs: map[uint64]bool{}}
	sc.target = mds.Target{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", current.MDS.Endpoint, current.MDS.Nonce)}
	sc.dials = newRecoveryDials(false, current.MDS.Endpoint)
	sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.key, sc.dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS = true, true })
	sc.snap = sc.client.Snapshot()
	sc.nativeControl.goGIDs[sc.snap.GlobalID] = true
	declared := mds.ClientFeatures(sc.client)
	if !bytes.Equal(declared, mds.CephFSClientFeatures()) || mds.FeatureBitsetHas(declared, ceph.CephFSFeatureOpGetVxattr) || mds.FeatureBitsetHas(declared, ceph.CephFSFeatureBlockdiff) {
		t.Fatal("the default CephFS client declares op_getvxattr or blockdiff", declared)
	}
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-consumer", "root": "/"}

	sc.facts = map[string]any{"global_id": sc.snap.GlobalID, "declared_hex": hex.EncodeToString(declared)}

	t.Cleanup(func() {
		sc.facts["mds_dials"], sc.facts["osd_dials"] = sc.dials.attempts(), sc.dials.OSD.Load()
		if sc.agent != nil {
			sc.facts["agent"] = sc.agent.snapshot()
		}
		data, err := json.Marshal(map[string]any{"source_commit": testcluster.FixtureRelease(t).Commit, "plan": sc.plan, "facts": sc.facts, "replies": sc.replies, "native": sc.nativeControl.receipts})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("consumer-request evidence exceeds bound")
		}
		if err == nil {
			err = writeConsumerRequestEvidence(filepath.Join(dir, "mds-cephfs-consumer-requests-results.json"), data)
		}
		if err != nil {
			t.Error("preserve consumer-request evidence", err)
		}
	})

	if !t.Run("default_session_without_the_bits", sc.defaultSessionWithoutTheBits) {
		return
	}

	if !t.Run("native_file_and_snapshots", sc.nativeFileAndSnapshots) {
		return
	}

	t.Run("getvxattr_equals_native", sc.getvxattrEqualsNative)

	t.Run("blockdiff_pages_equal_native", sc.blockdiffPagesEqualNative)

	t.Run("cleanup_remove_release_close", sc.cleanupRemoveReleaseClose)
}

type consumerScenario struct {
	ctx           context.Context
	oracle        nativeMDSCephFSCompletionOracle
	identity      string
	key           string
	plan          nativeMDSCephFSConsumerPlan
	nativeControl *mdsCephFSCompletionControl
	target        mds.Target
	dials         *recoveryDials
	client        *control.Client
	snap          control.State
	metadata      map[string]string
	session       *mds.Session
	agent         *cephfsCapAgent
	epoch         uint32
	dirIno        uint64
	bdiffIno      uint64
	fileIno       uint64
	facts         map[string]any
	replies       []consumerReply
	nativeRead    *nativeMDSCephFSConsumerOutput
}

func (sc *consumerScenario) req(t *testing.T, action string, args ...string) nativeMDSCephFSCompletionReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, action, args...)
	if err != nil {
		t.Fatal("consumer-request control", action, err)
	}
	return r
}

func (sc *consumerScenario) observe(t *testing.T) *nativeMDSSession {
	t.Helper()
	r := sc.req(t, "observe", fmt.Sprint(sc.snap.GlobalID))
	sc.epoch = r.Map.Epoch
	return r.session(sc.snap.GlobalID)
}

// submit sends one request and waits for its first reply, then makes a
// successful unsafe reply safe. The caller checks the result.
func (sc *consumerScenario) submit(t *testing.T, name string, r mds.Request) (mds.Reply, cephmds.Trace) {
	t.Helper()
	r.MDSMapEpoch = sc.epoch
	out, err := (cephfsConsumer{session: sc.session, agent: sc.agent}).request(sc.ctx, name, r, nil)
	e := consumerReply{Name: name, Op: r.Op}
	e.Transaction, e.Result, e.Safe = out.tid(), out.first.Result, out.first.Safe
	e.ExtraHex = hex.EncodeToString(out.first.Extra)
	if err != nil {
		e.Error = err.Error()
	}
	sc.replies = append(sc.replies, e)
	if err != nil {
		t.Fatal(name, err)
	}
	return out.first, out.trace
}

func (sc *consumerScenario) vxattr(t *testing.T, ino uint64, name string) (string, int32) {
	t.Helper()
	first, _ := sc.submit(t, "getvxattr "+name, mds.Request{Op: cephmds.OpGetVxattr, Path: cephmds.FilePath{Ino: ino}, Path2: cephmds.FilePath{Path: name}})
	if first.Op != cephmds.OpGetVxattr || !first.Safe {
		t.Fatal("GETVXATTR reply op or safety differs", name, first.Op, first.Safe)
	}
	if first.Result != 0 {
		if len(first.Extra) != 0 {
			t.Fatal("a refused GETVXATTR carries an extra", name, first.Extra)
		}
		return "", first.Result
	}
	value, err := decodeCephFSVxattrExtra(first.Extra)
	if err != nil {
		t.Fatal(name, err)
	}
	return value, 0
}

func (sc *consumerScenario) snapPath(i int, file bool) cephmds.FilePath {
	// Client::file_blockdiff sends make_nosnap_relative_path: the live
	// directory inode, the empty snapdir component, the snapshot name and
	// the file.
	p := "/" + sc.plan.Snapshots[i]
	if file {
		p += "/" + sc.plan.File
	}
	return cephmds.FilePath{Ino: sc.bdiffIno, Path: p}
}

func (sc *consumerScenario) blockdiff(t *testing.T, label string, a, b cephmds.FilePath) ([]cephfsBlockdiffPage, int32) {
	t.Helper()
	var pages []cephfsBlockdiffPage
	var scan uint64
	for len(pages) < 64 {
		first, _ := sc.submit(t, fmt.Sprintf("blockdiff %s page %d", label, len(pages)), mds.Request{Op: cephmds.OpFileBlockdiff, Args: cephfsBlockdiffArgs(scan, sc.plan.MaxObjects), Path: a, Path2: b})
		if first.Op != cephmds.OpFileBlockdiff || !first.Safe {
			t.Fatal("FILE_BLOCKDIFF reply op or safety differs", first.Op, first.Safe)
		}
		if first.Result != 0 {
			return pages, first.Result
		}
		page, err := decodeCephFSBlockdiffExtra(first.Extra)
		if err != nil {
			t.Fatal(label, err)
		}
		pages = append(pages, page)
		if page.Rval != 1 {
			return pages, 0
		}
		scan = page.ScanIdx
	}
	t.Fatal("FILE_BLOCKDIFF did not end within 64 pages", label)
	return nil, 0
}

func (sc *consumerScenario) defaultSessionWithoutTheBits(t *testing.T) {
	connection, err := mds.Open(sc.ctx, sc.client, sc.target)
	if err != nil {
		t.Fatal(err)
	}
	if sc.session, err = connection.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
		t.Fatal(err)
	}
	sc.agent = startCephFSCapAgent(sc.ctx, sc.session)
	// The stock client sends each request only when the MDS advertises
	// its bit; a consumer gating the same way finds both here.
	advertised := sc.session.Status().Open.SupportedFeatures
	if !mds.FeatureBitsetHas(advertised, ceph.CephFSFeatureOpGetVxattr) || !mds.FeatureBitsetHas(advertised, ceph.CephFSFeatureBlockdiff) {
		t.Fatal("the MDS does not advertise op_getvxattr and blockdiff", advertised)
	}
	native := sc.observe(t)
	if err := checkNativeCephFSSession(native, sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	sc.facts["advertised_hex"], sc.facts["native_session"] = hex.EncodeToString(advertised), native
	first, trace := sc.submit(t, "mkdir owned directory", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.oracle.Plan.Directory}})
	if first.Result != 0 || trace.Target == nil {
		t.Fatal("owned directory mkdir differs", first.Result)
	}
	sc.dirIno = trace.Target.Ino
	first, trace = sc.submit(t, "mkdir blockdiff directory", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Dir}})
	if first.Result != 0 || trace.Target == nil || trace.DentryName != sc.plan.Dir {
		t.Fatal("blockdiff directory mkdir differs", first.Result)
	}
	sc.bdiffIno = trace.Target.Ino
	sc.facts["owned_dir_ino"], sc.facts["bdiff_ino"] = sc.dirIno, sc.bdiffIno
}

func (sc *consumerScenario) nativeFileAndSnapshots(t *testing.T) {
	prepared := sc.req(t, "consumer-prepare").Consumer
	size := sc.plan.Objects*sc.plan.ObjectSize + sc.plan.Append.Length
	want := [][2]uint64{{0, sc.plan.Objects * sc.plan.ObjectSize}, {sc.plan.Overwrite.Offset, sc.plan.Overwrite.Length}, {sc.plan.Append.Offset, sc.plan.Append.Length}}
	if prepared.Stat.Ino != sc.bdiffIno || prepared.FileStat.Size != size || !reflect.DeepEqual(prepared.Written, want) || len(prepared.Snapshots) != 2 ||
		prepared.Snapshots[0].Size != sc.plan.Objects*sc.plan.ObjectSize || prepared.Snapshots[1].Size != size {
		t.Fatal("native preparation differs", prepared.Stat, prepared.FileStat, prepared.Written, prepared.Snapshots)
	}
	first, trace := sc.submit(t, "lookup file", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.bdiffIno, Path: sc.plan.File}})
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != prepared.FileStat.Ino || trace.Target.Size != size {
		t.Fatal("Go lookup of the native file differs", first.Result)
	}
	sc.fileIno = trace.Target.Ino
	sc.nativeRead = sc.req(t, "consumer-read").Consumer
	if sc.nativeRead.Stat.Ino != sc.bdiffIno || sc.nativeRead.FileStat.Ino != sc.fileIno || len(sc.nativeRead.Vxattrs) != len(sc.plan.Vxattrs) {
		t.Fatal("native readback differs", sc.nativeRead.Stat, sc.nativeRead.FileStat)
	}
	sc.facts["file_ino"] = sc.fileIno
}

func (sc *consumerScenario) getvxattrEqualsNative(t *testing.T) {
	values := map[string]string{}
	for i, v := range sc.plan.Vxattrs {
		ino := sc.bdiffIno
		if v.Target == "file" {
			ino = sc.fileIno
		}
		value, result := sc.vxattr(t, ino, v.Name)
		n := sc.nativeRead.Vxattrs[i]
		nativeValue, err := hex.DecodeString(n.ValueHex)
		if err != nil || n.Name != v.Name || n.Target != v.Target {
			t.Fatal("native vxattr record differs", n)
		}
		switch {
		case n.Errno == 61 && result != cephfsErrNoData, n.Errno == 0 && (result != 0 || value != string(nativeValue)):
			t.Errorf("%s %s: Go %d %q, stock client errno %d %q", v.Target, v.Name, result, value, n.Errno, nativeValue)
		}
		values[v.Target+" "+v.Name] = value
	}
	// The plan's own controls: the MDS reports a charmap only on a
	// directory with one, and a directory vxattr only on a directory.
	if values["dir ceph.dir.charmap"] != "" || sc.nativeRead.Vxattrs[5].Errno != 61 || values["file ceph.dir.layout.json"] != "" || sc.nativeRead.Vxattrs[8].Errno != 61 {
		t.Error("the ENODATA controls of the plan did not answer ENODATA")
	}
	if !strings.Contains(values["dir ceph.dir.layout.json"], `"object_size": 65536`) || values["dir ceph.dir.subvolume"] != "0" || values["dir ceph.dir.layout.pool_name"] != sc.oracle.DataPoolName ||
		values["dir ceph.dir.layout.pool_id"] != fmt.Sprint(sc.oracle.DataPool) {
		t.Error("the directory layout vxattrs do not show the native layout", values)
	}
	// Names the stock client would not send to the MDS: a non-ceph name
	// and a ceph name the MDS does not know.
	for _, name := range []string{"user.ceph-msgr", "ceph.dir.ceph-msgr-unknown"} {
		if _, result := sc.vxattr(t, sc.bdiffIno, name); result != cephfsErrNoData {
			t.Errorf("GETVXATTR %s answered %d, not -ENODATA", name, result)
		}
	}
	sc.facts["vxattrs"] = values
}

func (sc *consumerScenario) blockdiffPagesEqualNative(t *testing.T) {
	pages, result := sc.blockdiff(t, "snapshots", sc.snapPath(0, true), sc.snapPath(1, true))
	if result != 0 || len(pages) != len(sc.nativeRead.Pages) {
		t.Fatal("Go blockdiff page count differs from the stock client", result, len(pages), len(sc.nativeRead.Pages))
	}
	var union [][2]uint64
	for i, page := range pages {
		n := sc.nativeRead.Pages[i]
		if int(page.Rval) != n.Return || !reflect.DeepEqual(page.Blocks, append([][2]uint64{}, n.Blocks...)) {
			t.Errorf("page %d: Go rval %d extents %v, stock client %d %v", i, page.Rval, page.Blocks, n.Return, n.Blocks)
		}
		if next := min(uint64(i+1)*sc.plan.MaxObjects, sc.plan.Objects); page.ScanIdx != next {
			t.Errorf("page %d: scan index %d, want %d", i, page.ScanIdx, next)
		}
		union = append(union, page.Blocks...)
	}
	want := [][2]uint64{{sc.plan.Overwrite.Offset, sc.plan.Overwrite.Length}, {sc.plan.Append.Offset, sc.plan.Append.Length}}
	if !reflect.DeepEqual(union, want) || len(pages) != 3 {
		t.Error("the diff is not exactly the overwritten range and the appended tail", union)
	}
	same, result := sc.blockdiff(t, "same snapshot", sc.snapPath(0, true), sc.snapPath(0, true))
	if result != 0 || len(same) != 1 || same[0].Rval != 0 || len(same[0].Blocks) != 0 || same[0].ScanIdx != 0 {
		t.Error("a diff of one snapshot with itself is not one empty final page", result, same)
	}
	if _, result := sc.blockdiff(t, "directories", sc.snapPath(0, false), sc.snapPath(1, false)); result != -22 {
		t.Error("a diff of the snapshotted directories is not -EINVAL", result)
	}
	sc.facts["blockdiff_pages"] = pages
	native := sc.observe(t)
	if err := checkNativeCephFSSession(native, sc.identity, sc.metadata); err != nil {
		t.Error("the session record changed after the requests", err)
	}
}

func (sc *consumerScenario) cleanupRemoveReleaseClose(t *testing.T) {
	removed := sc.req(t, "consumer-remove").Consumer
	if removed.Stat.Ino != sc.bdiffIno || removed.FileStat.Exists {
		t.Fatal("native removal differs", removed.Stat, removed.FileStat)
	}
	for _, step := range []struct {
		base uint64
		name string
	}{{sc.dirIno, sc.plan.Dir}, {1, sc.oracle.Plan.Directory}} {
		if first, _ := sc.submit(t, "rmdir "+step.name, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: step.base, Path: step.name}}); first.Result != 0 {
			t.Fatal("rmdir", step.name, first.Result)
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
		t.Fatal("consumer-request close unconfirmed", err)
	}
	if sc.observe(t) != nil {
		t.Fatal("consumer-request session remains in the native map")
	}
	if sc.dials.OSD.Load() != 0 {
		t.Fatal("the consumer-request test issued object I/O")
	}
}
