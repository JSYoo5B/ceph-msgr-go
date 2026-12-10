package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// nativeMDSCephFSInodePlan is the inode-request plan of the completion
// fixture (integration/fixture/mds_cephfs_inode_requests.go).
type nativeMDSCephFSInodePlan struct {
	Dir        string            `json:"dir"`
	Sub        string            `json:"sub"`
	File       string            `json:"file"`
	LayoutFile string            `json:"layout_file"`
	Xattr      string            `json:"xattr"`
	Snapshots  []string          `json:"snapshots"`
	Metadata   map[string]string `json:"metadata"`
	ObjectSize uint32            `json:"object_size"`
}

type nativeMDSCephFSInodeValue struct {
	Errno    int    `json:"errno"`
	ValueHex string `json:"value_hex"`
}

type nativeMDSCephFSInodeSnapshot struct {
	Name     string              `json:"name"`
	ID       uint64              `json:"id"`
	Metadata map[string]string   `json:"metadata"`
	BTime    string              `json:"btime"`
	Stat     nativeMDSCephFSStat `json:"stat"`
}

type nativeMDSCephFSInodeOutput struct {
	Action         string                         `json:"action"`
	Path           string                         `json:"path"`
	NativeGlobalID uint64                         `json:"native_global_id"`
	Stat           *nativeMDSCephFSStat           `json:"stat"`
	SubStat        *nativeMDSCephFSStat           `json:"sub_stat"`
	FileStat       *nativeMDSCephFSStat           `json:"file_stat"`
	LayoutFileStat *nativeMDSCephFSStat           `json:"layout_file_stat"`
	Xattr          *nativeMDSCephFSInodeValue     `json:"xattr"`
	DirLayout      *nativeMDSCephFSInodeValue     `json:"dir_layout"`
	FileLayout     *nativeMDSCephFSInodeValue     `json:"file_layout"`
	DefaultLayout  *nativeMDSCephFSInodeValue     `json:"default_layout"`
	Snapshots      []nativeMDSCephFSInodeSnapshot `json:"snapshots"`
}

// Test-only consumer constants and packers for the inode and snapshot
// requests (pinned include/ceph_fs.h and mds/mdstypes.h, v20.2.4, LGPL-2.1,
// no code copied).
const (
	cephSetattrMode = 1 << 0
	cephSetattrSize = 1 << 5

	cephfsErrNoEnt  = -2
	cephfsErrInval  = -22
	cephfsErrStale  = -116
	cephLeaseValid  = 1 | 2 // CEPH_LEASE_VALID: the old and new bit values
	cephMDSDirIno0  = 0x100 // MDS_INO_MDSDIR(0), a private inode
	cephReaddirEnd  = 1     // CEPH_READDIR_FRAG_END
	cephReaddirDone = 1 << 8
	cephfsNoSnap    = ^uint64(0) - 1 // CEPH_NOSNAP
)

// setattr: mode, uid, gid, mtime, atime, size, old_size, mask, btime.
func cephfsSetattrArgs(mask, mode uint32, size, oldSize uint64) (a [cephfsArgsBytes]byte) {
	binary.LittleEndian.PutUint32(a[0:], mode)
	binary.LittleEndian.PutUint64(a[28:], size)
	binary.LittleEndian.PutUint64(a[36:], oldSize)
	binary.LittleEndian.PutUint32(a[44:], mask)
	return a
}

// setlayout: ceph_file_layout (stripe_unit, stripe_count, object_size,
// cas_hash, object_stripe_unit, unused, pg_pool). Zero fields keep the
// current value.
func cephfsSetlayoutArgs(stripeUnit, stripeCount, objectSize uint32, pool int32) (a [cephfsArgsBytes]byte) {
	binary.LittleEndian.PutUint32(a[0:], stripeUnit)
	binary.LittleEndian.PutUint32(a[4:], stripeCount)
	binary.LittleEndian.PutUint32(a[8:], objectSize)
	binary.LittleEndian.PutUint32(a[24:], uint32(pool))
	return a
}

// cephfsSnapPayload is SnapPayload v1 (messages/MClientRequest.h): the
// snapshot metadata map a MKSNAP request carries in its data segment.
func cephfsSnapPayload(metadata map[string]string) []byte {
	var body []byte
	body = binary.LittleEndian.AppendUint32(body, uint32(len(metadata)))
	for _, k := range slices.Sorted(maps.Keys(metadata)) {
		for _, s := range []string{k, metadata[k]} {
			body = binary.LittleEndian.AppendUint32(body, uint32(len(s)))
			body = append(body, s...)
		}
	}
	out := []byte{1, 1}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(body)))
	return append(out, body...)
}

func TestCephFSSnapPayloadLayout(t *testing.T) {
	got := cephfsSnapPayload(map[string]string{"b": "2", "a": "1"})
	want := []byte{1, 1, 24, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 'a', 1, 0, 0, 0, '1', 1, 0, 0, 0, 'b', 1, 0, 0, 0, '2'}
	if !bytes.Equal(got, want) {
		t.Fatalf("snap payload %x, want %x", got, want)
	}
	a := cephfsSetattrArgs(cephSetattrMode|cephSetattrSize, 0o100600, 12345, 0)
	if binary.LittleEndian.Uint32(a[0:]) != 0o100600 || binary.LittleEndian.Uint64(a[28:]) != 12345 || binary.LittleEndian.Uint32(a[44:]) != 0x21 {
		t.Fatal("packed setattr args")
	}
	l := cephfsSetlayoutArgs(65536, 1, 65536, 3)
	if binary.LittleEndian.Uint32(l[8:]) != 65536 || binary.LittleEndian.Uint32(l[24:]) != 3 {
		t.Fatal("packed setlayout args")
	}
}

// cephfsNativeLayout is the part of a ceph.*.layout.json value the test
// compares. The stock client asks the MDS for it (GETVXATTR), which reports
// the nearest layout and where it came from (Server::handle_client_getvxattr).
type cephfsNativeLayout struct {
	StripeUnit  uint32 `json:"stripe_unit"`
	StripeCount uint32 `json:"stripe_count"`
	ObjectSize  uint32 `json:"object_size"`
	PoolID      int32  `json:"pool_id"`
	Inheritance string `json:"inheritance"`
}

func (v nativeMDSCephFSInodeValue) layout() (cephfsNativeLayout, error) {
	var l cephfsNativeLayout
	raw, err := hex.DecodeString(v.ValueHex)
	if err != nil || v.Errno != 0 {
		return l, errors.Join(err, fmt.Errorf("native layout absent (errno %d)", v.Errno))
	}
	return l, json.Unmarshal(raw, &l)
}

func sameLayout(native cephfsNativeLayout, wire cephmsgr.MDSFileLayout) bool {
	return native.StripeUnit == wire.StripeUnit && native.StripeCount == wire.StripeCount && native.ObjectSize == wire.ObjectSize && native.PoolID == wire.Pool
}

// cephfsSnapBTime prints a snapshot btime as Client::_vxattrcb_snap_btime.
func cephfsSnapBTime(t cephmsgr.MDSTime) string {
	return fmt.Sprintf("%d.%09d", t.Seconds, t.Nanoseconds)
}

// inodeReply is one Go request and its first reply as received.
type inodeReply struct {
	Name        string
	Op          uint32
	Transaction uint64
	Result      int32
	Safe        bool
	Error       string `json:",omitempty"`
}

// TestCephMDSCephFSInodeRequestsIntegration sends, from a default CephFS
// session through the raw Submit path, the inode and snapshot requests whose
// op codes the product exports and no other live test sends, against a live
// Tentacle MDS with the stock client as the independent oracle. The library
// adds nothing for any of them: the consumer packs the arguments, chooses the
// paths and decodes the replies with the product's trace, readdir and snap
// trace decoders.
//
// Inode lookups: LOOKUPINO and LOOKUPHASH of the Go file return its inode as
// the target; LOOKUPPARENT returns the parent directory; LOOKUPNAME with the
// parent as the second path returns the dentry and the file. The native
// oracle's inode numbers must match. LOOKUPPARENT of the root is -EINVAL,
// LOOKUPNAME with another parent is -ENOENT and LOOKUPINO of a private MDS
// inode is -ESTALE (Server::handle_client_lookup_ino). The pinned MDS answers
// LOOKUPHASH exactly as LOOKUPINO for a head inode and reads neither the
// second path nor the hash.
//
// Inode changes: RMXATTR removes a user xattr the stock client read before
// and finds absent after; SETATTR sets the mode and grows the size, and the
// reply and native statx agree; SETDIRLAYOUT gives a directory without a
// layout of its own (the MDS reports the inherited default) a 64 KiB object
// layout; SETLAYOUT gives an empty file the same layout and refuses a file
// with a size (-ENOTEMPTY). Each reply's layout equals the ceph.*.layout.json
// value the stock client reads, now marked as set, and the untouched file
// keeps the default layout its CREATE reply reported.
//
// Snapshots: MKSNAP of the layout directory, carrying SnapPayload metadata,
// replies with the snapshot inode (its snap id, metadata and btime) and no
// snap trace (Server::set_trace_dist writes one only for a head target); the
// directory's new realm, created at that snap id, arrives as a snap push to
// this cap holder. LSSNAP lists it
// with an infinite lease and a complete fragment, and LOOKUPSNAP finds it; the
// stock client's snapshot listing, ceph_get_snap_info and ceph.snap.btime
// agree on the name, id, metadata and btime. RENAMESNAP keeps the id and
// metadata under the new name (the old name is then -ENOENT) and RMSNAP
// leaves an empty listing for both. Snapshot replies are decoded directly,
// never applied to the test's capability agent, which keys head inodes;
// LSSNAP's head trace is, since it can issue the directory's cap anew.
// The session record is unchanged afterwards.
//
// Not exercised: LOOKUPINO of a snapped or uncached inode (open_ino),
// LOOKUPHASH by snap id, SETATTR of the owner, times, a shrinking size or
// fscrypt fields, SETLAYOUT and SETDIRLAYOUT of another pool or a pool
// namespace, a snapshot of a nonempty directory with data, nested or parent
// snapshots, the LSSNAP offset, the snapshot count limit and multiple ranks.
//
//scenario:row mds-cephfs-inode-requests.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-mdscephfsinoderequests key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-inode-requests
//scenario:row mds-cephfs-inode-requests.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdscephfsinoderequests key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-inode-requests
//scenario:covers CLIENT to MDS/CephFS
//fixture:isolated creates files, a directory layout and snapshots in the owned filesystem; a failed step leaves them
func TestCephMDSCephFSInodeRequestsIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION") != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION=1 for owned CephFS inode-request acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || os.Getenv("CEPH_MSGR_TEST_MDS_FRESH") != "1" || os.Getenv("CEPH_MSGR_TEST_OSD_PROFILE") != "legacy-v6" {
		t.Fatal("inode-request acceptance requires the owned completion fixture")
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(stop)
	var oracle nativeMDSCephFSCompletionOracle
	var fresh nativeMDSFresh
	var current nativeMDSCephFSTarget
	for _, read := range []struct {
		name   string
		target any
	}{{"mds-cephfs-completion-oracle.json", &oracle}, {"mds-fresh-oracle.json", &fresh}, {"mds-cephfs-completion-target.json", &current}} {
		if err := readMDSFreshJSON(filepath.Join(dir, read.name), read.target); err != nil {
			t.Fatal(err)
		}
	}
	identity, key := os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_COMPLETION_KEY_FILE")
	plan := oracle.Plan.Inode
	if oracle.Source != mdsFreshSource || oracle.Token != fresh.Token || len(oracle.Token) != 32 || oracle.FSID != fresh.FSID || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") ||
		oracle.FSCID != fresh.FSCID || oracle.FSName != fresh.FSName || identity != "client.mds-cephfs-completion-"+oracle.Token || oracle.ClientIdentity != identity ||
		oracle.ClientCaps["mds"] != "allow rwps fsname="+fresh.FSName || oracle.NativeCaps["mds"] != "allow rws fsname="+fresh.FSName ||
		oracle.Plan.Directory != "ceph-msgr-completion-"+oracle.Token || oracle.DataPool <= 0 ||
		plan.Dir != "inode" || plan.Sub != "layout" || plan.File != "file" || plan.LayoutFile != "layout-file" || plan.Xattr != "user.ceph-msgr-inode" ||
		len(plan.Snapshots) != 2 || len(plan.Metadata) != 1 || plan.ObjectSize != 64<<10 ||
		current.Source != mdsFreshSource || current.Token != oracle.Token || current.Adopted != 0 || current.MDS.GID != fresh.MDS.GID || current.MDS.Nonce != fresh.MDS.Nonce {
		t.Fatal("inode-request oracle, caps or closed plan differs")
	}
	nativeControl := &mdsCephFSCompletionControl{dir: dir, token: oracle.Token, fresh: fresh, mds: current.MDS, goGIDs: map[uint64]bool{}}
	target := cephmsgr.MDSTarget{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", current.MDS.Endpoint, current.MDS.Nonce)}
	dials := newRecoveryDials(false, current.MDS.Endpoint)
	client := recoveryClient(t, ctx, identity, key, dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS = true, true })
	snap := client.Snapshot()
	nativeControl.goGIDs[snap.GlobalID] = true
	metadata := map[string]string{"entity_id": strings.TrimPrefix(identity, "client."), "hostname": "ceph-msgr-go-" + oracle.Token[:8] + "-inode", "root": "/"}
	var session *cephmsgr.MDSSession
	var agent *cephfsCapAgent
	var epoch uint32
	var ownedIno, dirIno, subIno, fileIno, layoutIno uint64
	var defaultLayout cephmsgr.MDSFileLayout
	xattrValue := []byte("inode-request-" + oracle.Token[:8])
	facts := map[string]any{"global_id": snap.GlobalID}
	var replies []inodeReply
	t.Cleanup(func() {
		facts["mds_dials"], facts["osd_dials"] = dials.attempts(), dials.OSD.Load()
		if agent != nil {
			facts["agent"] = agent.snapshot()
		}
		data, err := json.Marshal(map[string]any{"source_commit": mdsFreshSource, "plan": plan, "facts": facts, "replies": replies, "native": nativeControl.receipts})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("inode-request evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-inode-requests-results.json"), data)
		}
		if err != nil {
			t.Error("preserve inode-request evidence", err)
		}
	})
	observe := func(t *testing.T) *nativeMDSSession {
		t.Helper()
		r, err := nativeControl.request(ctx, "observe", fmt.Sprint(snap.GlobalID))
		if err != nil {
			t.Fatal("inode-request observe", err)
		}
		epoch = r.Map.Epoch
		return r.session(snap.GlobalID)
	}
	read := func(t *testing.T) *nativeMDSCephFSInodeOutput {
		t.Helper()
		r, err := nativeControl.request(ctx, "inode-read")
		if err != nil {
			t.Fatal("inode-request native read", err)
		}
		n := r.Inode
		if n.Stat.Ino != dirIno || n.SubStat.Ino != subIno || n.FileStat.Ino != fileIno || n.LayoutFileStat.Ino != layoutIno {
			t.Fatal("native read names other inodes", n.Stat, n.SubStat, n.FileStat, n.LayoutFileStat)
		}
		return n
	}
	// send submits one request and returns its first reply, after a
	// successful unsafe reply its safe one too. The caller decodes it.
	send := func(t *testing.T, name string, r cephmsgr.MDSRequest) cephmsgr.MDSReply {
		t.Helper()
		r.MDSMapEpoch = epoch
		e := inodeReply{Name: name, Op: r.Op}
		call, err := session.Submit(ctx, r)
		if err != nil {
			e.Error = err.Error()
			replies = append(replies, e)
			t.Fatal("submit", name, err)
		}
		e.Transaction = call.Transaction()
		wait, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		first, err := call.Wait(wait)
		e.Result, e.Safe = first.Result, first.Safe
		if err != nil {
			e.Error = err.Error()
			replies = append(replies, e)
			t.Fatal("first reply", name, err)
		}
		replies = append(replies, e)
		if first.Op != r.Op || first.Transaction != call.Transaction() {
			t.Fatal("reply op or transaction differs", name, first.Op, first.Transaction)
		}
		if first.Result == 0 && !first.Safe {
			if err := session.FlushJournal(wait); err != nil {
				t.Fatal(err)
			}
			if safe, err := call.WaitSafe(wait); err != nil || safe.Result != 0 || !safe.Safe {
				t.Fatal("safe reply", name, safe.Result, err)
			}
		}
		return first
	}
	// head applies a reply of head inodes to the cap agent, as the native
	// client's insert_trace does.
	head := func(t *testing.T, name string, r cephmsgr.MDSRequest) (cephmsgr.MDSReply, cephmsgr.MDSTrace) {
		t.Helper()
		first := send(t, name, r)
		trace, _, err := agent.applyReply(name, first)
		if err != nil {
			t.Fatal("decode reply", name, err)
		}
		return first, trace
	}
	// snapped decodes a reply whose target is a snapshot inode without
	// applying it to the agent. Its reply cap is no grant: the pinned MDS
	// sets only caps and seq 0 for a snapped inode
	// (CInode::encode_inodestat), and the native client folds it into the
	// snapshot inode's snap_caps instead of add_update_cap.
	snapped := func(t *testing.T, name string, r cephmsgr.MDSRequest) (cephmsgr.MDSReply, cephmsgr.MDSTrace) {
		t.Helper()
		first := send(t, name, r)
		trace, err := first.DecodeTrace()
		if err != nil {
			t.Fatal("decode reply", name, err)
		}
		return first, trace
	}
	snapPath := func(name string) cephmsgr.MDSFilePath {
		// The stock client's snapdir path: the live directory inode, the
		// empty snapdir component and the snapshot name.
		return cephmsgr.MDSFilePath{Ino: subIno, Path: "/" + name}
	}
	lssnap := func(t *testing.T) cephmsgr.MDSReaddir {
		t.Helper()
		// The trace target is the live directory, whose cap the reply may
		// issue anew, so it goes to the agent like any head reply (a later
		// revoke names its issue sequence); the listed snapshot inodes do
		// not.
		first, trace := head(t, "lssnap", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLssnap, Args: cephfsReaddirArgs(0, 0, 0, 0, 0), Path: cephmsgr.MDSFilePath{Ino: subIno}})
		if first.Result != 0 || !first.Safe || !first.IsTarget || first.IsDentry {
			t.Fatal("LSSNAP reply differs", first.Result, first.Safe, first.IsTarget, first.IsDentry)
		}
		if trace.Target == nil || trace.Target.Ino != subIno || trace.Target.SnapID != cephfsNoSnap {
			t.Fatal("LSSNAP trace does not name the live directory")
		}
		listing, err := first.DecodeReaddir()
		if err != nil || listing.Flags != cephReaddirEnd|cephReaddirDone {
			t.Fatal("LSSNAP listing differs", err, listing.Flags)
		}
		return listing
	}
	lookupsnap := func(t *testing.T, name string) (int32, *cephmsgr.MDSInodeStat) {
		t.Helper()
		first, trace := snapped(t, "lookupsnap "+name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupSnap, Args: cephfsGetattrArgs(cephStatAll), Path: snapPath(name)})
		if first.Result != 0 {
			return first.Result, nil
		}
		if !first.IsTarget || trace.Target == nil || trace.Target.Ino != subIno {
			t.Fatal("LOOKUPSNAP target differs", name)
		}
		return 0, trace.Target
	}
	// checkSnapshot compares one snapshot inode with the native snapshot of
	// the same name.
	checkSnapshot := func(t *testing.T, what string, st *cephmsgr.MDSInodeStat, n nativeMDSCephFSInodeSnapshot) {
		t.Helper()
		if st.Ino != n.Stat.Ino || st.SnapID != n.ID || !maps.Equal(st.SnapMetadata, n.Metadata) || !maps.Equal(n.Metadata, plan.Metadata) ||
			cephfsSnapBTime(st.SnapBTime) != n.BTime || st.Mode != n.Stat.Mode || st.Mode&0o170000 != 0o040000 {
			t.Errorf("%s: Go ino %d snap %d metadata %v btime %s mode %o, stock client ino %d snap %d metadata %v btime %s mode %o", what, st.Ino, st.SnapID, st.SnapMetadata,
				cephfsSnapBTime(st.SnapBTime), st.Mode, n.Stat.Ino, n.ID, n.Metadata, n.BTime, n.Stat.Mode)
		}
	}

	if !t.Run("open_session_and_namespace", func(t *testing.T) {
		connection, err := cephmsgr.OpenMDS(ctx, client, target)
		if err != nil {
			t.Fatal(err)
		}
		if session, err = connection.OpenSession(ctx, cephmsgr.MDSSessionOptions{Metadata: metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
			t.Fatal(err)
		}
		agent = startCephFSCapAgent(ctx, session)
		native := observe(t)
		if err := checkNativeCephFSSession(native, identity, metadata); err != nil {
			t.Fatal(err)
		}
		facts["native_session"] = native
		mkdir := func(name string, base uint64, n string) uint64 {
			first, trace := head(t, name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpMkdir, Flags: cephmsgr.MDSRequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755),
				Path: cephmsgr.MDSFilePath{Ino: base, Path: n}})
			if first.Result != 0 || trace.Target == nil || trace.DentryName != n {
				t.Fatal(name, first.Result)
			}
			return trace.Target.Ino
		}
		ownedIno = mkdir("mkdir owned directory", 1, oracle.Plan.Directory)
		dirIno = mkdir("mkdir inode directory", ownedIno, plan.Dir)
		subIno = mkdir("mkdir layout directory", dirIno, plan.Sub)
		create := func(n string) *cephmsgr.MDSInodeStat {
			first, trace := head(t, "create "+n, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpCreate, Flags: cephmsgr.MDSRequestFlagWantDentry,
				Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmsgr.MDSFilePath{Ino: dirIno, Path: n}})
			if first.Result != 0 || trace.Target == nil || trace.DentryName != n || trace.Target.Size != 0 {
				t.Fatal("create", n, first.Result)
			}
			agent.open(trace.Target.Ino, cephFileModeRDWR)
			if _, _, err := agent.close(trace.Target.Ino, cephFileModeRDWR); err != nil {
				t.Fatal("close created file", n, err)
			}
			return trace.Target
		}
		file := create(plan.File)
		fileIno, defaultLayout = file.Ino, file.Layout
		layoutIno = create(plan.LayoutFile).Ino
		if first, _ := head(t, "setxattr", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetxattr, Args: cephfsSetxattrArgs(0, 0), Path: cephmsgr.MDSFilePath{Ino: fileIno},
			Path2: cephmsgr.MDSFilePath{Path: plan.Xattr}, Data: xattrValue}); first.Result != 0 {
			t.Fatal("setxattr", first.Result)
		}
		n := read(t)
		if n.Xattr.Errno != 0 || n.Xattr.ValueHex != hex.EncodeToString(xattrValue) || len(n.Snapshots) != 0 {
			t.Fatal("native read before the changes differs", n.Xattr, n.Snapshots)
		}
		// Neither the directory nor the files have a layout of their own
		// yet: the MDS reports the default for each.
		for _, v := range []*nativeMDSCephFSInodeValue{n.DirLayout, n.FileLayout, n.DefaultLayout} {
			native, err := v.layout()
			if err != nil || !sameLayout(native, defaultLayout) || native.Inheritance != "@default" {
				t.Fatal("the CREATE reply layout differs from the default the MDS reports", defaultLayout, native, err)
			}
		}
		facts["inodes"] = map[string]uint64{"owned": ownedIno, "dir": dirIno, "sub": subIno, "file": fileIno, "layout_file": layoutIno}
	}) {
		return
	}

	t.Run("inode_lookups_match_native", func(t *testing.T) {
		n := read(t)
		for _, tc := range []struct {
			name string
			r    cephmsgr.MDSRequest
		}{
			{"lookupino", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupIno, Path: cephmsgr.MDSFilePath{Ino: fileIno}}},
			// Client::_lookup_hash's shape; the pinned MDS reads only the
			// first path's inode for a head lookup.
			{"lookuphash", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupHash, Path: cephmsgr.MDSFilePath{Ino: fileIno}, Path2: cephmsgr.MDSFilePath{Ino: dirIno, Path: "0"}}},
		} {
			first, trace := head(t, tc.name, tc.r)
			if first.Result != 0 || !first.IsTarget || first.IsDentry || trace.Target == nil || trace.Target.Ino != n.FileStat.Ino || trace.Target.Mode != n.FileStat.Mode ||
				trace.Target.SnapID != cephfsNoSnap {
				t.Errorf("%s: result %d target %+v, stock client ino %d", tc.name, first.Result, trace.Target, n.FileStat.Ino)
			}
		}
		first, trace := head(t, "lookupparent", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupParent, Path: cephmsgr.MDSFilePath{Ino: fileIno}})
		if first.Result != 0 || !first.IsTarget || first.IsDentry || trace.Target == nil || trace.Target.Ino != n.Stat.Ino || trace.Target.Mode != n.Stat.Mode {
			t.Errorf("lookupparent: result %d target %+v, stock client parent ino %d", first.Result, trace.Target, n.Stat.Ino)
		}
		first, trace = head(t, "lookupname", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupName, Path: cephmsgr.MDSFilePath{Ino: fileIno}, Path2: cephmsgr.MDSFilePath{Ino: dirIno}})
		if first.Result != 0 || !first.IsTarget || !first.IsDentry || trace.DirInode == nil || trace.DirInode.Ino != n.Stat.Ino || trace.DentryName != plan.File ||
			trace.Target == nil || trace.Target.Ino != n.FileStat.Ino {
			t.Errorf("lookupname: result %d dentry %q", first.Result, trace.DentryName)
		}
		for _, tc := range []struct {
			name string
			r    cephmsgr.MDSRequest
			want int32
		}{
			{"lookupparent of the root", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupParent, Path: cephmsgr.MDSFilePath{Ino: 1}}, cephfsErrInval},
			{"lookupname with another parent", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupName, Path: cephmsgr.MDSFilePath{Ino: fileIno}, Path2: cephmsgr.MDSFilePath{Ino: 1}}, cephfsErrNoEnt},
			{"lookupino of a private inode", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpLookupIno, Path: cephmsgr.MDSFilePath{Ino: cephMDSDirIno0}}, cephfsErrStale},
		} {
			if first := send(t, tc.name, tc.r); first.Result != tc.want || !first.Safe || first.IsTarget {
				t.Errorf("%s: result %d target %v, want %d", tc.name, first.Result, first.IsTarget, tc.want)
			}
		}
	})

	t.Run("inode_changes_match_native", func(t *testing.T) {
		if first, trace := head(t, "rmxattr", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmxattr, Path: cephmsgr.MDSFilePath{Ino: fileIno}, Path2: cephmsgr.MDSFilePath{Path: plan.Xattr}}); first.Result != 0 ||
			trace.Target == nil || trace.Target.Ino != fileIno {
			t.Fatal("rmxattr", first.Result)
		}
		if first := send(t, "rmxattr absent", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmxattr, Path: cephmsgr.MDSFilePath{Ino: fileIno}, Path2: cephmsgr.MDSFilePath{Path: plan.Xattr}}); first.Result != cephfsErrNoData {
			t.Error("removing the absent xattr is not -ENODATA", first.Result)
		}
		const mode, size = 0o100600, 12345
		first, setattr := head(t, "setattr", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetattr, Args: cephfsSetattrArgs(cephSetattrMode|cephSetattrSize, mode, size, 0),
			Path: cephmsgr.MDSFilePath{Ino: fileIno}})
		if first.Result != 0 || setattr.Target == nil || setattr.Target.Ino != fileIno || setattr.Target.Mode != mode || setattr.Target.Size != size {
			t.Fatal("setattr reply differs", first.Result, summarizeInode(setattr.Target))
		}
		layout := cephfsSetlayoutArgs(plan.ObjectSize, 1, plan.ObjectSize, int32(oracle.DataPool))
		first, dirLayout := head(t, "setdirlayout", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetDirLayout, Args: layout, Path: cephmsgr.MDSFilePath{Ino: subIno}})
		if first.Result != 0 || dirLayout.Target == nil || dirLayout.Target.Ino != subIno {
			t.Fatal("setdirlayout", first.Result)
		}
		first, fileLayout := head(t, "setlayout", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetlayout, Args: layout, Path: cephmsgr.MDSFilePath{Ino: layoutIno}})
		if first.Result != 0 || fileLayout.Target == nil || fileLayout.Target.Ino != layoutIno {
			t.Fatal("setlayout", first.Result)
		}
		if first := send(t, "setlayout of a nonempty file", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetlayout, Args: layout, Path: cephmsgr.MDSFilePath{Ino: fileIno}}); first.Result != -39 {
			t.Error("setlayout of a file with a size is not -ENOTEMPTY", first.Result)
		}
		n := read(t)
		if n.Xattr.Errno != 61 {
			t.Error("the stock client still reads the removed xattr", n.Xattr)
		}
		if n.FileStat.Mode != mode || n.FileStat.Size != size {
			t.Errorf("native statx mode %o size %d, want %o %d", n.FileStat.Mode, n.FileStat.Size, mode, size)
		}
		want := cephmsgr.MDSFileLayout{StripeUnit: plan.ObjectSize, StripeCount: 1, ObjectSize: plan.ObjectSize, Pool: int32(oracle.DataPool)}
		for _, tc := range []struct {
			name        string
			native      nativeMDSCephFSInodeValue
			wire        cephmsgr.MDSFileLayout
			want        cephmsgr.MDSFileLayout
			inheritance string
		}{
			{"directory layout", *n.DirLayout, dirLayout.Target.Layout, want, "@set"},
			{"file layout", *n.FileLayout, fileLayout.Target.Layout, want, "@set"},
			{"untouched file layout", *n.DefaultLayout, setattr.Target.Layout, defaultLayout, "@default"},
		} {
			native, err := tc.native.layout()
			if err != nil || !sameLayout(native, tc.wire) || native.Inheritance != tc.inheritance || tc.wire.StripeUnit != tc.want.StripeUnit || tc.wire.StripeCount != tc.want.StripeCount ||
				tc.wire.ObjectSize != tc.want.ObjectSize || tc.wire.Pool != tc.want.Pool {
				t.Errorf("%s: Go %+v, stock client %+v %v, want %+v", tc.name, tc.wire, native, err, tc.want)
			}
		}
		facts["setattr"], facts["dir_layout"], facts["file_layout"] = summarizeInode(setattr.Target), dirLayout.Target.Layout, fileLayout.Target.Layout
	})

	t.Run("snapshots_match_native", func(t *testing.T) {
		a, b := plan.Snapshots[0], plan.Snapshots[1]
		first, made := snapped(t, "mksnap", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpMksnap, Args: cephfsMkdirArgs(0o40755), Path: snapPath(a), Data: cephfsSnapPayload(plan.Metadata)})
		if first.Result != 0 || !first.IsTarget || made.Target == nil || made.Target.Ino != subIno || made.Target.SnapID == cephfsNoSnap || made.Target.SnapID == 0 {
			t.Fatal("MKSNAP reply does not name the snapshot inode", first.Result)
		}
		snapID := made.Target.SnapID
		// Server::set_trace_dist writes a snap trace only for a head
		// target, so the snapshot reply has none; the directory's new realm
		// reaches this client in the snap push the MDS sends to the holders
		// of caps in it (do_realm_invalidate_and_update_notify).
		if len(first.SnapTrace) != 0 {
			t.Error("MKSNAP reply of a snapshot inode carries a snap trace", len(first.SnapTrace))
		}
		var realm cephmsgr.MDSSnapRealm
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			r, ok := agent.realm(subIno)
			if ok && slices.Contains(r.Snaps, snapID) {
				realm = r
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("no snap push names the directory's realm with the new snapshot", r, ok)
			}
		}
		if realm.Created != snapID || realm.Seq < snapID {
			t.Error("the pushed realm differs", realm)
		}
		listing := lssnap(t)
		if len(listing.Entries) != 1 || listing.Entries[0].Name != a || listing.Entries[0].Inode.SnapID != snapID || listing.Entries[0].Inode.Ino != subIno ||
			listing.Entries[0].Lease.Mask != cephLeaseValid || listing.Entries[0].Lease.DurationMS != ^uint32(0) {
			t.Fatal("LSSNAP does not list the snapshot", listing.Entries)
		}
		result, found := lookupsnap(t, a)
		if result != 0 || found.SnapID != snapID {
			t.Fatal("LOOKUPSNAP does not find the snapshot", result)
		}
		n := read(t)
		if len(n.Snapshots) != 1 || n.Snapshots[0].Name != a {
			t.Fatal("the stock client does not list the snapshot", n.Snapshots)
		}
		checkSnapshot(t, "mksnap reply", made.Target, n.Snapshots[0])
		checkSnapshot(t, "lssnap entry", &listing.Entries[0].Inode, n.Snapshots[0])
		checkSnapshot(t, "lookupsnap reply", found, n.Snapshots[0])
		facts["snapshot"] = map[string]any{"id": snapID, "btime": n.Snapshots[0].BTime, "realm": realm}

		if first := send(t, "renamesnap", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRenamesnap, Path: snapPath(b), Path2: snapPath(a)}); first.Result != 0 {
			t.Fatal("renamesnap", first.Result)
		}
		if result, _ := lookupsnap(t, a); result != cephfsErrNoEnt {
			t.Error("the old snapshot name still resolves", result)
		}
		result, renamed := lookupsnap(t, b)
		if result != 0 || renamed.SnapID != snapID {
			t.Fatal("the renamed snapshot does not keep its id", result)
		}
		listing = lssnap(t)
		n = read(t)
		if len(listing.Entries) != 1 || listing.Entries[0].Name != b || len(n.Snapshots) != 1 || n.Snapshots[0].Name != b {
			t.Fatal("the renamed snapshot is not listed by its new name", listing.Entries, n.Snapshots)
		}
		checkSnapshot(t, "renamed lookupsnap", renamed, n.Snapshots[0])
		checkSnapshot(t, "renamed lssnap entry", &listing.Entries[0].Inode, n.Snapshots[0])

		if first := send(t, "rmsnap", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmsnap, Path: snapPath(b)}); first.Result != 0 {
			t.Fatal("rmsnap", first.Result)
		}
		if first := send(t, "rmsnap absent", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmsnap, Path: snapPath(b)}); first.Result != cephfsErrNoEnt {
			t.Error("removing the absent snapshot is not -ENOENT", first.Result)
		}
		if listing := lssnap(t); len(listing.Entries) != 0 {
			t.Error("LSSNAP lists a removed snapshot", listing.Entries)
		}
		if n := read(t); len(n.Snapshots) != 0 {
			t.Error("the stock client lists a removed snapshot", n.Snapshots)
		}
		native := observe(t)
		if err := checkNativeCephFSSession(native, identity, metadata); err != nil {
			t.Error("the session record changed after the requests", err)
		}
	})

	t.Run("cleanup_remove_release_close", func(t *testing.T) {
		// A failed snapshot step may leave a plan snapshot behind.
		for _, name := range plan.Snapshots {
			if first := send(t, "cleanup rmsnap "+name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmsnap, Path: snapPath(name)}); first.Result != 0 && first.Result != cephfsErrNoEnt {
				t.Fatal("cleanup rmsnap", name, first.Result)
			}
		}
		for _, step := range []struct {
			op   uint32
			base uint64
			name string
		}{
			{cephmsgr.MDSOpUnlink, dirIno, plan.File}, {cephmsgr.MDSOpUnlink, dirIno, plan.LayoutFile}, {cephmsgr.MDSOpRmdir, dirIno, plan.Sub},
			{cephmsgr.MDSOpRmdir, ownedIno, plan.Dir}, {cephmsgr.MDSOpRmdir, 1, oracle.Plan.Directory},
		} {
			if first, _ := head(t, "remove "+step.name, cephmsgr.MDSRequest{Op: step.op, Path: cephmsgr.MDSFilePath{Ino: step.base, Path: step.name}}); first.Result != 0 {
				t.Fatal("remove", step.name, first.Result)
			}
		}
		native, err := nativeControl.stat(ctx, "dir")
		if err != nil || native.Exists || native.Errno != 2 {
			t.Fatal("native owned directory remained", native, err)
		}
		items, barrier := agent.releaseAll()
		if len(items) != 0 {
			if err := session.ReleaseCaps(ctx, items, barrier); err != nil {
				t.Fatal(err)
			}
		}
		closing, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = session.Close(closing)
		cancel()
		if err != nil || session.Status().State != cephmsgr.MDSSessionClosed {
			t.Fatal("inode-request close unconfirmed", err)
		}
		if observe(t) != nil {
			t.Fatal("inode-request session remains in the native map")
		}
		if dials.OSD.Load() != 0 {
			t.Fatal("the inode-request test issued object I/O")
		}
	})
}
