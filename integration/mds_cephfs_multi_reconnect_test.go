package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephMDSCephFSMultiReconnectIntegration restores only real retained
// capabilities, with no request replay or pending metadata flush. The small
// frame bound makes this a split-wire acceptance rather than a scale test. The
// proof of splitting is the replacement's Server::handle_client_reconnect log:
// every nonfinal message ends "(more)" and only the final one opens the
// session; OPEN alone is not evidence. Not verified: connection loss between
// fragments, large state and a split across several ranks.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_completion=1 capabilities=exclusive-mds-cephfs-completion
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_completion=1 capabilities=exclusive-mds-cephfs-completion
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSMultiReconnectIntegration(t *testing.T) {
	if nativeProfile().MDSCephFSCompletion != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION=1 for owned split reconnect acceptance")
	}
	runCephFSSplitReconnect(t, nil)
}

// runCephFSSplitReconnect is the split reconnect recipe. With held set it
// also holds one exclusive whole-file FLOCK on each of the plan's
// predetermined split files that held names across the restart.
func runCephFSSplitReconnect(t *testing.T, held *splitHeldFlock) {
	sc := &splitScenario{held: held}

	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() {
		t.Fatal("split reconnect requires the owned completion fixture")
	}
	var stop context.CancelFunc
	sc.ctx, stop = context.WithTimeout(context.Background(), 6*time.Minute)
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
	sc.names = make([]string, 32)
	for i := range sc.names {
		sc.names[i] = fmt.Sprintf("split-%03d-%s", i, strings.Repeat("s", 215))
	}
	if !sc.fresh.matchesSources(t, sc.oracle.Source) || sc.oracle.Token != sc.fresh.Token || len(sc.oracle.Token) != 32 || sc.oracle.FSID != sc.fresh.FSID || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") ||
		sc.oracle.FSCID != sc.fresh.FSCID || sc.oracle.FSName != sc.fresh.FSName || sc.identity != "client.mds-cephfs-completion-"+sc.oracle.Token || sc.oracle.ClientIdentity != sc.identity ||
		sc.oracle.ClientCaps["mds"] != "allow rw fsname="+sc.fresh.FSName || sc.oracle.Plan.Directory != "ceph-msgr-completion-"+sc.oracle.Token || !slices.Equal(sc.oracle.Plan.SplitFiles, sc.names) ||
		sc.current.Source != sc.oracle.Source || sc.current.Token != sc.oracle.Token || sc.current.Adopted != 0 || sc.current.MDS.GID != sc.fresh.MDS.GID || sc.current.MDS.Nonce != sc.fresh.MDS.Nonce {
		t.Fatal("split reconnect oracle or closed file plan differs")
	}
	sc.frameLimit, sc.minFragments = uint32(8<<10), 2
	if sc.held != nil && sc.held.FrameLimit != 0 {
		sc.frameLimit = sc.held.FrameLimit
	}
	if sc.held != nil && sc.held.MinFragments != 0 {
		sc.minFragments = sc.held.MinFragments
	}
	sc.nativeControl = &mdsCephFSCompletionControl{dir: dir, token: sc.oracle.Token, fresh: sc.fresh, mds: sc.current.MDS, goGIDs: map[uint64]bool{}}

	sc.dials = newRecoveryDials(false, sc.current.MDS.Endpoint)

	if sc.held != nil && sc.held.Cut != nil {
		// The connection-loss cell dials MDS endpoints through its own cut,
		// not through the relay, so that it sees whole frames.
		sc.cut = newSplitCut(sc.held.Cut, nativeProfile().ConnectionMode == "crc")
		sc.client = splitCutClient(t, sc.ctx, sc.identity, sc.key, sc.dials, sc.cut)
	} else {
		sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.key, sc.dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS = true, true })
	}
	sc.snap = sc.client.Snapshot()
	if sc.snap.Address != (ceph.Address{}) {
		t.Fatal("the state has an address before the first OSD or MDS connection", sc.snap.Address)
	}
	sc.nativeControl.goGIDs[sc.snap.GlobalID] = true
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-split", "root": "/"}
	sc.options = mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}

	// A failed case leaves its session open. The fixture verifies the
	// namespace, and removes its private files, only once the MDS no longer
	// lists that session.
	t.Cleanup(func() {
		if sc.session == nil || sc.session.Status().State != mds.SessionOpen {
			return
		}
		closing, cancel := context.WithTimeout(context.WithoutCancel(sc.ctx), 15*time.Second)
		defer cancel()
		if err := sc.session.Close(closing); err != nil {
			t.Error("close the split session of a failed case", err)
		}
	})

	sc.inodes = map[string]uint64{}
	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.results, sc.debugOn, sc.debugOff = "mds-cephfs-multi-reconnect-results.json", "debug-on", "debug-off"
	if sc.held != nil {
		// Level 15 adds the native per-capability reconnect lines.
		sc.results, sc.debugOn, sc.debugOff = sc.held.Results, "debug-caps-on", "debug-caps-off"
	}
	sc.facts = map[string]any{"reconnect_message_limit": sc.frameLimit, "frame_limit": 1 << 20, "files": sc.names, "global_id": sc.snap.GlobalID, "shared_nonce": sc.snap.AddressNonce, "request_resubmissions": 0, "pending_cap_flushes": 0}

	// submitted is the common ledger of every request Submit accepted.

	caseTimes := map[string]int64{}
	t.Cleanup(func() {
		sc.facts["mds_dials"], sc.facts["osd_dials"] = sc.dials.attempts(), sc.dials.OSD.Load()
		if sc.agent != nil {
			sc.facts["agent"] = sc.agent.snapshot()
		}
		data, err := json.Marshal(map[string]any{"source_commit": testcluster.ReleaseOf(t, "mds").Commit, "facts": sc.facts, "requests": sc.requests, "submitted": sc.submitted, "native": sc.nativeControl.receipts, "native_reconnect_lines": sc.nativeLines, "case_ms": caseTimes})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("split reconnect evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, sc.results), data)
		}
		if err != nil {
			t.Error("preserve split reconnect evidence", err)
		}
	})

	leaf := func(name string, run func(*testing.T)) bool {
		at := time.Now()
		ok := t.Run(name, run)
		caseTimes[name] = time.Since(at).Milliseconds()
		if sc.agent != nil {
			if s := sc.agent.snapshot(); len(s.Errors) != 0 {
				t.Error("split cap agent", s.Errors)
				ok = false
			}
		}
		return ok
	}
	if !leaf("retain_real_capabilities_beyond_one_frame", sc.retainRealCapabilitiesBeyondOneFrame) {
		return
	}

	if sc.held != nil {
		sc.facts["held_flock"] = sc.held
		if !leaf("hold_flock_on_split_member", sc.holdFlockOnSplitMember) {
			return
		}
	}
	if !leaf("split_reconnect_to_new_incarnation", sc.splitReconnectToNewIncarnation) {
		return
	}
	if sc.held != nil && !leaf("held_flock_restored_then_released", sc.heldFlockRestoredThenReleased) {
		return
	}
	if !leaf("native_namespace_and_go_lookups_after_split", sc.nativeNamespaceAndGoLookupsAfterSplit) {
		return
	}
	leaf("cleanup_unlink_release_close", sc.cleanupUnlinkReleaseClose)
}

type splitScenario struct {
	held          *splitHeldFlock
	ctx           context.Context
	oracle        nativeMDSCephFSCompletionOracle
	fresh         nativeMDSFresh
	current       nativeMDSCephFSTarget
	identity      string
	key           string
	names         []string
	frameLimit    uint32
	minFragments  int
	nativeControl *mdsCephFSCompletionControl
	dials         *recoveryDials
	client        *control.Client
	cut           *splitCut
	snap          control.State
	metadata      map[string]string
	options       mds.SessionOptions
	connection    *mds.Connection
	session       *mds.Session
	agent         *cephfsCapAgent
	epoch         uint32
	dirIno        uint64
	inodes        map[string]uint64
	realms        map[uint64]cephmds.SnapRealm
	results       string
	debugOn       string
	debugOff      string
	facts         map[string]any
	requests      []completionReply
	submitted     []splitSubmission
	nativeLines   []string
}

func (sc *splitScenario) target(d nativeMDSCephFSDaemon) mds.Target {
	return mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", d.Endpoint, d.Nonce)}
}

func (sc *splitScenario) req(t *testing.T, action string, args ...string) nativeMDSCephFSCompletionReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, action, args...)
	if err != nil {
		t.Fatal("split reconnect control", action, err)
	}
	return r
}

func (sc *splitScenario) observe(t *testing.T) *nativeMDSSession {
	t.Helper()
	r := sc.req(t, "observe", strconv.FormatUint(sc.snap.GlobalID, 10))
	sc.epoch = r.Map.Epoch
	return r.session(sc.snap.GlobalID)
}

// submitWith reports an accepted call to accepted before it awaits the
// first reply, and the outcome of that wait to settled before any check
// on it can fail.
func (sc *splitScenario) submitWith(t *testing.T, name string, r mds.Request, accepted func(uint64), settled func(mds.Reply, error)) (mds.Reply, cephmds.Trace) {
	t.Helper()
	r.MDSMapEpoch = sc.epoch
	at := time.Now()
	call, err := sc.session.Submit(sc.ctx, r)
	if err != nil {
		t.Fatal("submit", name, err)
	}
	sc.submitted = append(sc.submitted, splitSubmission{Name: name, Op: r.Op, TID: call.Transaction()})
	wait, cancel := context.WithTimeout(sc.ctx, 30*time.Second)
	defer cancel()
	first, err := awaitAcceptedMDSCall(wait, call, accepted, settled)
	sc.requests = append(sc.requests, describeCompletionReply(name, call, first, err, at))
	if err != nil || first.Result != 0 {
		t.Fatal("first reply", name, first.Result, err)
	}
	out := cephfsResponse{call: call, first: first}
	if err := out.apply(cephfsConsumer{agent: sc.agent, realms: sc.realms}, name, r.Op); err != nil {
		t.Fatal(name, err)
	}
	trace := out.trace
	if !first.Safe {
		err := out.complete(wait, sc.session, r.Op)
		sc.requests = append(sc.requests, describeCompletionReply(name+" safe", call, out.safe, err, at))
		if err != nil {
			t.Fatal(name, err)
		}
	}
	return first, trace
}

func (sc *splitScenario) submit(t *testing.T, name string, r mds.Request) (mds.Reply, cephmds.Trace) {
	t.Helper()
	return sc.submitWith(t, name, r, nil, nil)
}

// getFlock asks with an exclusive whole-file test lock of another owner
// which lock of the lock's rule is in the way on the lock's inode: the
// first one of that rule the file still holds (heldLockGetCheck), or
// none.
func (sc *splitScenario) getFlock(t *testing.T, name string, l *splitHeldLock) cephfsFilelock {
	t.Helper()
	first, _ := sc.submit(t, name, mds.Request{Op: cephmds.OpGetFileLock, Path: cephmds.FilePath{Ino: l.Ino}, Args: heldLockGetTest(l.rule())})
	got, err := cephfsDecodeFilelock(first.Extra)
	_, still := sc.held.fileLocks(l.Member)
	var stillHeld []heldLock
	for _, s := range still {
		stillHeld = append(stillHeld, s.held())
	}
	if err == nil {
		err = heldLockGetCheck(l.rule(), got, stillHeld, sc.snap.GlobalID)
	}
	if err != nil {
		t.Fatalf("GETFILELOCK (%s) does not identify the first owned Go lock still held: %+v %v", name, got, err)
	}
	return got
}

func (sc *splitScenario) retainRealCapabilitiesBeyondOneFrame(t *testing.T) {
	var err error
	sc.connection, err = mds.Open(sc.ctx, sc.client, sc.target(sc.current.MDS))
	if err != nil {
		t.Fatal(err)
	}
	sc.session, err = sc.connection.OpenSession(sc.ctx, sc.options)
	if err != nil {
		t.Fatal(err)
	}
	sc.agent = startCephFSCapAgent(sc.ctx, sc.session)
	if err := checkNativeCephFSSession(sc.observe(t), sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	_, tr := sc.submit(t, "split mkdir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.oracle.Plan.Directory}})
	if tr.Target == nil {
		t.Fatal("mkdir trace missing")
	}
	sc.dirIno = tr.Target.Ino
	for _, name := range sc.names {
		first, tr := sc.submit(t, "split create "+name, mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry, Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: sc.dirIno, Path: name}})
		if tr.Target == nil || !cephfsCreated(first.Extra, tr.Target.Ino) {
			t.Fatal("real create inode differs", name)
		}
		sc.inodes[name] = tr.Target.Ino
		sc.agent.open(tr.Target.Ino, cephFileModeRDWR)
	}
	listing := sc.req(t, "list").Native
	if listing == nil || len(listing.Entries) != len(sc.names) {
		t.Fatal("native initial listing differs", listing)
	}
	for _, e := range listing.Entries {
		if sc.inodes[e.Name] != e.Stat.Ino || e.DIno != e.Stat.Ino || e.Stat.Size != 0 {
			t.Fatal("native initial inode differs", e)
		}
	}
	sc.facts["native_before"], sc.facts["inodes"] = listing, sc.inodes
}

func (sc *splitScenario) holdFlockOnSplitMember(t *testing.T) {
	// The create handles of the lock files are still open read-write.
	sc.held.Directory, sc.held.MDSBefore = sc.oracle.Plan.Directory, sc.nativeControl.mds
	for _, l := range sc.held.Locks {
		l.File = sc.oracle.Plan.SplitFiles[l.Member]
		l.Ino, l.Lock = sc.inodes[l.File], l.filelock(sc.snap.GlobalID)
	}
	for _, l := range sc.held.Locks {
		sc.submitWith(t, "split flock acquire "+l.Name, mds.Request{Op: cephmds.OpSetFileLock, Path: cephmds.FilePath{Ino: l.Ino}, Args: l.args(l.kind())},
			func(tid uint64) { sc.held.acceptFlock(l, false, tid) }, func(r mds.Reply, err error) { l.settleFlock(false, r, err) })
	}
	errnos, err := splitFlockProbeAll(sc.ctx, sc.nativeControl, sc.held, false)
	if err != nil {
		t.Fatal("native nonblocking probes do not see every Go lock on its split file: errnos ", errnos, ": ", err)
	}
	for _, l := range sc.held.Locks {
		lock := sc.getFlock(t, "split flock get "+l.Name+" before restart", l)
		l.GetBefore = &lock
		t.Logf("held-lock split: %s lock, inode %#x locked by Go owner %#x TID %d; native probes %v", l.Name, l.Ino, l.Owner, l.AcquireTID, errnos)
	}
}

func (sc *splitScenario) splitReconnectToNewIncarnation(t *testing.T) {
	armed := sc.req(t, "restart-arm").Restart
	sc.facts["armed"] = armed
	sc.req(t, "restart-fire")
	select {
	case <-sc.session.Done():
	case <-time.After(45 * time.Second):
		t.Fatal("split session did not end after restart")
	}
	lost := sc.session
	if lost.Status().State != mds.SessionLost || !describeRecoveryError(lost.Err()).SessionReset {
		t.Fatal("split session did not become Lost with RESET", lost.Status())
	}
	select {
	case <-sc.agent.done:
	case <-time.After(10 * time.Second):
		t.Fatal("old split cap agent did not stop")
	}
	caps, rs, err := sc.agent.reconnectState(sc.realms)
	if err != nil {
		t.Fatal(err)
	}
	for name, ino := range sc.inodes {
		if !slices.ContainsFunc(caps, func(c cephmds.CapReconnect) bool { return c.Ino == ino && c.PathBase == sc.dirIno && c.Path == name }) {
			t.Fatal("reconnect omitted a real held cap", name, ino)
		}
	}
	if sc.held != nil {
		// Each caller-built native-layout blob goes on exactly its locked
		// inode's capability; SETFILELOCK is not submitted again.
		if sc.held.SentInodes, err = splitHeldFlockAttach(caps, sc.held); err != nil {
			t.Fatal(err)
		}
	}
	full, err := mdsproto.EncodeReconnect(caps, rs, false)
	if err != nil {
		t.Fatal(err)
	}
	fullBytes := 41 + len(full.Front) + len(full.Middle) + len(full.Data)
	if fullBytes <= int(sc.frameLimit) {
		t.Fatal("real reconnect state fits in one frame", fullBytes)
	}
	sc.facts["reconnect_caps"], sc.facts["reconnect_realms"], sc.facts["unsplit_bytes"], sc.facts["lost"] = caps, rs, fullBytes, lost.Status()
	if sc.held != nil && sc.held.FrameLimit != 0 {
		sc.facts["reconnect_message_limit"] = sc.frameLimit
	}
	status := restartStatus(func() *nativeMDSCephFSRankStatus { return sc.req(t, "restart-status").RankStatus })
	next := status.replacement(t, armed.Armed, sc.fresh)
	sc.facts["replacement"] = next
	sc.req(t, sc.debugOn)
	sc.req(t, "mds-log-mark")
	if err := sc.connection.Close(); err != nil {
		t.Fatal(err)
	}
	sc.dials.allowMDS(next.Endpoint)
	if sc.cut != nil {
		// The next dial of the replacement's endpoint carries the
		// reconnect and ends after its first fragment.
		plan, err := planSplitCut(caps, rs, sc.frameLimit)
		if err == nil {
			err = sc.cut.arm(next.Endpoint, plan)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	reconnect := cephfsReconnect{client: sc.client, target: sc.target(*next), lost: lost, state: mds.ReconnectState{MaxMessageSize: sc.frameLimit, Caps: caps, Realms: rs}, options: sc.options}
	reopened, calls, err := reconnect.open(sc.ctx, &sc.connection)
	if err != nil || len(calls) != 0 || reopened == nil || reopened.Status().State != mds.SessionOpen || reopened.Status().ReconnectedFrom != lost.Status().Generation || reopened.Status().GlobalID != sc.snap.GlobalID {
		t.Fatal("split reconnect did not OPEN without replay", err)
	}
	sc.session = reopened
	sc.agent = startCephFSCapAgentFrom(sc.ctx, reopened, sc.agent)
	sc.facts["reconnected"] = sc.session.Status()
	status.awaitActive(t, next, 60*time.Second)
	sc.req(t, "restart-adopt")
	log := sc.req(t, "reconnect-log", strconv.FormatUint(sc.snap.GlobalID, 10), strconv.FormatUint(uint64(sc.snap.AddressNonce), 10)).Log
	if log == nil || log.Dropped != 0 {
		t.Fatal("native split reconnect log missing or truncated", log)
	}
	prefix := fmt.Sprintf("handle_client_reconnect client.%d", sc.snap.GlobalID)
	for _, line := range log.Lines {
		if strings.Contains(line, prefix) {
			sc.nativeLines = append(sc.nativeLines, line)
		}
	}
	if len(sc.nativeLines) < sc.minFragments {
		t.Fatalf("native MDS handled %d reconnect fragments, fewer than %d: %v", len(sc.nativeLines), sc.minFragments, sc.nativeLines)
	}
	for i, line := range sc.nativeLines {
		if strings.HasSuffix(strings.TrimSpace(line), " (more)") != (i < len(sc.nativeLines)-1) {
			t.Fatal("native nonfinal/final reconnect ordering differs", sc.nativeLines)
		}
	}
	sc.facts["fragment_count"] = len(sc.nativeLines)
	if sc.held != nil {
		// Which fragment carried the locked inode's capability, from the
		// replacement MDS's own per-capability lines.
		capLog := sc.req(t, "reconnect-cap-log", strconv.FormatUint(sc.snap.GlobalID, 10), strconv.FormatUint(uint64(sc.snap.AddressNonce), 10)).Log
		if capLog == nil || capLog.Dropped != 0 {
			t.Fatal("native per-capability reconnect log missing or truncated", capLog)
		}
		sc.held.CapLines = capLog.Lines
		if sc.held.Fragments, err = splitReconnectCapFragments(capLog.Lines, sc.snap.GlobalID); err != nil {
			t.Fatal(err)
		}
		if err = splitHeldFlockFragments(sc.held, len(sc.nativeLines)); err != nil {
			t.Fatal(err)
		}
		var perFragment []int
		for _, f := range sc.held.Fragments {
			perFragment = append(perFragment, len(f.Inodes))
		}
		if sc.held.SharedFragment {
			if err := splitHeldLocksShareFragment(sc.held); err != nil {
				t.Fatal(err)
			}
		}
		if sc.cut != nil {
			if err := sc.cut.check(sc.connection.Resumes()); err != nil {
				t.Fatal(err)
			}
			if err := sc.cut.checkFragments(sc.held.Fragments); err != nil {
				t.Fatal(err)
			}
			t.Logf("held-lock split: cut after the %d-byte first fragment (shared write %v), %d bytes withheld, %d bytes sent first after %d resume(s)",
				sc.held.Cut.PassedFragmentBytes, sc.held.Cut.SharedWrite, sc.held.Cut.WithheldBytes, sc.held.Cut.Resent.Bytes, sc.held.Cut.Resumes)
		}
		t.Logf("held-lock split: %d caps and %d unsplit bytes in %d fragments; native capability lines per fragment %v", len(caps), fullBytes, len(sc.held.Fragments), perFragment)
		for _, l := range sc.held.Locks {
			t.Logf("held-lock split: %s lock, inode %#x with a %d-byte blob in fragment %d of %d (more=%v)", l.Name, l.Ino, len(l.ReconnectBlobHex)/2, *l.Fragment, len(sc.held.Fragments), sc.held.Fragments[*l.Fragment].More)
		}
	}
	sc.req(t, sc.debugOff)
	native := sc.observe(t)
	if err := checkNativeCephFSSession(native, sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	// The new MDS incarnation names the client by the address that the
	// state reports, IP included.
	if address := sc.client.Snapshot().Address; address.Nonce != sc.snap.AddressNonce || native.Address != blocklistAddress(address) || native.Caps < int64(len(sc.names)) {
		t.Fatal("split reconnect changed native identity or lost held caps", native, address)
	}
}

func (sc *splitScenario) heldFlockRestoredThenReleased(t *testing.T) {
	sc.held.MDSAfter = sc.nativeControl.mds
	if sc.held.MDSAfter.GID == sc.held.MDSBefore.GID || sc.held.MDSAfter.Nonce == sc.held.MDSBefore.Nonce || sc.held.MDSAfter.Rank != 0 || sc.held.MDSBefore.Rank != 0 {
		t.Fatal("held-lock split recovery did not cross to a new rank-0 MDS incarnation", sc.held.MDSBefore, sc.held.MDSAfter)
	}
	// The one bounded historic-ops snapshot read after adoption holds no
	// client request for an original lock TID. An aged-out entry would
	// look the same, so this is not proof that the new incarnation never
	// received it.
	ops := sc.req(t, "historic-ops", strconv.FormatUint(sc.snap.GlobalID, 10)).Ops
	for _, l := range sc.held.Locks {
		prefix := fmt.Sprintf("client_request(client.%d:%d ", sc.snap.GlobalID, l.AcquireTID)
		found := slices.ContainsFunc(ops, func(op nativeMDSCephFSHistoricOp) bool { return strings.HasPrefix(op.Description, prefix) })
		l.AcquireTIDInHistoricOps = &found
		if found {
			t.Fatal("the new incarnation tracked a client request for the original SETFILELOCK TID", l.AcquireTID)
		}
	}
	// Every lock file is probed before any check fails, so a lock that
	// was not restored is reported beside the state of the others.
	errnos, err := splitFlockProbeAll(sc.ctx, sc.nativeControl, sc.held, true)
	if err != nil {
		t.Fatal("native nonblocking probes do not see every restored lock on its split file: errnos ", errnos, ": ", err)
	}
	for _, l := range sc.held.Locks {
		restored := sc.getFlock(t, "split flock get "+l.Name+" after restart", l)
		l.GetAfter = &restored
	}
	t.Logf("held-lock split: MDS GID %d to %d; native probe errnos after restart %v", sc.held.MDSBefore.GID, sc.held.MDSAfter.GID, errnos)
	// One explicit unlock at a time: the native probe then acquires that
	// file and is still refused on every file whose lock is still held.
	for i, l := range sc.held.Locks {
		sc.submitWith(t, "split flock unlock "+l.Name+" after restart", mds.Request{Op: cephmds.OpSetFileLock, Path: cephmds.FilePath{Ino: l.Ino}, Args: l.args(cephFlockUnlock)},
			func(tid uint64) { sc.held.acceptFlock(l, true, tid) }, func(r mds.Reply, err error) { l.settleFlock(true, r, err) })
		l.released = true
		errnos, err := splitFlockProbeAll(sc.ctx, sc.nativeControl, sc.held, true)
		if err != nil {
			t.Fatal("native probes after the explicit unlock of the ", l.Name, " lock differ: errnos ", errnos, ": ", err)
		}
		for _, other := range sc.held.Locks[i+1:] {
			sc.getFlock(t, "split flock get "+other.Name+" after unlock of "+l.Name, other)
		}
		t.Logf("held-lock split: %s lock restored for owner %#x client %d, unlock TID %d; native probe errnos afterwards %v", l.Name, l.GetAfter.Owner, l.GetAfter.Client, l.UnlockTID, errnos)
	}
	// Exactly one acquire and one unlock per lock were submitted, by any
	// call site of the recipe.
	if err := splitHeldFlockLedgerMatches(sc.submitted, sc.held); err != nil {
		t.Fatal(err)
	}
}

func (sc *splitScenario) nativeNamespaceAndGoLookupsAfterSplit(t *testing.T) {
	listing := sc.req(t, "list").Native
	if listing == nil || len(listing.Entries) != len(sc.names) {
		t.Fatal("native post-reconnect listing differs", listing)
	}
	for _, e := range listing.Entries {
		if sc.inodes[e.Name] != e.Stat.Ino || e.DIno != e.Stat.Ino || e.Stat.Size != 0 {
			t.Fatal("native post-reconnect inode differs", e)
		}
	}
	sc.facts["native_after"] = listing
	for _, name := range sc.names {
		_, tr := sc.submit(t, "split lookup "+name, mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.dirIno, Path: name}})
		if tr.Target == nil || tr.Target.Ino != sc.inodes[name] {
			t.Fatal("Go lookup changed native inode after split", name)
		}
	}
	if sc.dials.OSD.Load() != 0 || sc.client.Snapshot().GlobalID != sc.snap.GlobalID || sc.client.Snapshot().AddressNonce != sc.snap.AddressNonce {
		t.Fatal("split reconnect issued object I/O or changed client identity")
	}
}

func (sc *splitScenario) cleanupUnlinkReleaseClose(t *testing.T) {
	for _, name := range sc.names {
		if _, _, err := sc.agent.close(sc.inodes[name], cephFileModeRDWR); err != nil {
			t.Fatal(err)
		}
		sc.submit(t, "split unlink "+name, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.dirIno, Path: name}})
	}
	sc.submit(t, "split rmdir", mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: 1, Path: sc.oracle.Plan.Directory}})
	native, err := sc.nativeControl.stat(sc.ctx, "dir")
	if err != nil || native.Exists || native.Errno != 2 {
		t.Fatal("native split directory remained", native, err)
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
		t.Fatal("split close unconfirmed", err)
	}
	if sc.observe(t) != nil {
		t.Fatal("split session remains in native map")
	}
}
