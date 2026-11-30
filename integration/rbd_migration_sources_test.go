package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// Test-only encodings of the migration-sources acceptance, restating the
// pinned ceph/ceph/blob/v20.2.4/src/cls/rbd/cls_rbd_types.cc
// (ParentImageSpec, ChildImageSpec, MirrorImage) and
// ceph/ceph/blob/v20.2.4/src/cls/rbd/cls_rbd.cc (parent_get,
// parent_overlap_get, children_list, mirror_image_get); LGPL-2.1
// references, no code copied.

const (
	rbdFeatureJournaling        = 1 << 6 // RBD_FEATURE_JOURNALING
	rbdMirrorImageStateEnabled  = 1      // cls::rbd::MIRROR_IMAGE_STATE_ENABLED
	rbdMirrorImageModeJournal   = 0      // cls::rbd::MIRROR_IMAGE_MODE_JOURNAL
	rbdMigrationSourcesOverflow = 16     // the children and journal clients a page lists at most
)

// rbdMirrorImage is one cls::rbd::MirrorImage: ENCODE_START(2, 1), the
// global image ID, the u8 state and the u8 mode.
type rbdMirrorImage struct {
	GlobalID    string
	State, Mode uint8
}

func decodeRBDMirrorImage(data []byte) (rbdMirrorImage, error) {
	var m rbdMirrorImage
	d := &rbdDecoder{data: data}
	v, body := d.header(1)
	if v != 2 && d.err == nil {
		return m, fmt.Errorf("MirrorImage version %d differs", v)
	}
	m.GlobalID, m.State, m.Mode = body.str(), body.u8(), body.u8()
	return m, errors.Join(body.done(), d.done())
}

// rbdMigrationSourcesPattern is the native driver's pattern for one image's
// write.
func rbdMigrationSourcesPattern(token, key string, offset, length uint64) []byte {
	var data []byte
	for counter := 0; uint64(len(data)) < length; counter++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "ceph-msgr-rbd-migration-sources:%s:%s:%d:%d", token, key, offset, counter))
		data = append(data, sum[:]...)
	}
	return data[:length]
}

// TestRBDMigrationSourcesTestOnlyEncodings checks the decoders against
// hand-built encodings.
func TestRBDMigrationSourcesTestOnlyEncodings(t *testing.T) {
	mirror := append(binary.LittleEndian.AppendUint32([]byte{2, 1}, 10), append(rbdGroupString(nil, "g-id"), 1, 0)...)
	if m, err := decodeRBDMirrorImage(mirror); err != nil || m != (rbdMirrorImage{"g-id", 1, 0}) {
		t.Fatal("MirrorImage", m, err)
	}
	if _, err := decodeRBDMirrorImage(mirror[:len(mirror)-1]); err == nil {
		t.Fatal("short MirrorImage accepted")
	}
}

// Mirrors of the fixture's migration-sources driver output
// (integration/fixture/rbd_migration_sources.go).
type nativeRBDMigrationSourcesPlan struct {
	Pool            string            `json:"pool"`
	SecondPool      string            `json:"second_pool"`
	BaseImage       string            `json:"base_image"`
	Parent          string            `json:"parent"`
	ParentSnapshot  string            `json:"parent_snapshot"`
	Clone           string            `json:"clone"`
	CloneDest       string            `json:"clone_destination"`
	Journaled       string            `json:"journaled"`
	JournaledDest   string            `json:"journaled_destination"`
	Order           int               `json:"order"`
	Size            uint64            `json:"size"`
	Features        uint64            `json:"features"`
	JournalFeatures uint64            `json:"journal_features"`
	ParentWrites    []nativeRBDExtent `json:"parent_writes"`
	CloneWrites     []nativeRBDExtent `json:"clone_writes"`
	JournalWrites   []nativeRBDExtent `json:"journal_writes"`
}

type nativeRBDMigrationSourcesImage struct {
	Key         string               `json:"key"`
	Name        string               `json:"name"`
	Pool        string               `json:"pool"`
	PoolID      int64                `json:"pool_id"`
	ImageID     string               `json:"image_id"`
	IDSource    string               `json:"id_source"`
	HeaderErrno int                  `json:"header_errno"`
	Calls       []nativeRBDGroupCall `json:"calls"`
	Objects     []struct {
		Index  uint64 `json:"index"`
		Errno  int    `json:"errno"`
		Size   uint64 `json:"size"`
		SHA256 string `json:"sha256"`
	} `json:"objects"`
	Native struct {
		Errno      int    `json:"errno"`
		Features   uint64 `json:"features"`
		HeadSHA256 string `json:"head_sha256"`
		Parent     *struct {
			Pool    string `json:"pool"`
			ImageID string `json:"image_id"`
			SnapID  uint64 `json:"snap_id"`
		} `json:"parent"`
		Children []string `json:"children"`
		Mirror   *struct {
			State    int    `json:"state"`
			GlobalID string `json:"global_id"`
			Primary  bool   `json:"primary"`
		} `json:"mirror"`
	} `json:"native"`
}

type nativeRBDMigrationSources struct {
	Action         string `json:"action"`
	RequestID      int64  `json:"request_id"`
	PoolID         int64  `json:"pool_id"`
	SecondPoolID   int64  `json:"second_pool_id"`
	NativeGlobalID uint64 `json:"native_global_id"`
	ParentSnapID   uint64 `json:"parent_snap_id"`
	Writes         []struct {
		Image  string `json:"image"`
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
		SHA256 string `json:"sha256"`
	} `json:"writes"`
	Images  []nativeRBDMigrationSourcesImage `json:"images"`
	Removed []struct {
		Key         string `json:"key"`
		ImageID     string `json:"image_id"`
		HeaderErrno int    `json:"header_errno"`
		IDErrno     int    `json:"id_errno"`
	} `json:"removed"`
	MirrorModes  []int    `json:"mirror_modes"`
	ImagesListed []string `json:"images_listed"`
}

// rbdMigrationSourcesState is what the Go reads of one image established
// in one observation.
type rbdMigrationSourcesState struct {
	ImageID, IDSource string
	HeaderExists      bool
	Migration         *rbdMigrationSpec `json:",omitempty"`
	Features          uint64
	Parent            *rbdParentSpec  `json:",omitempty"`
	Overlap           *uint64         `json:",omitempty"`
	Children          []rbdChildSpec  `json:",omitempty"`
	Mirror            *rbdMirrorImage `json:",omitempty"`
	MirrorCode        int32
	JournalClients    string
	Objects           []string
}

type rbdMigrationSourcesEvidence struct {
	Token, Pool, SecondPool string
	PoolID, SecondPoolID    int64
	GoGlobalID              uint64
	ParentSnapID            uint64
	States                  map[string]map[string]rbdMigrationSourcesState
	Requests                []rbdGroupRequestEvidence
	NativeActions           []rbdGroupNativeActionEvidence
	Timings                 map[string]string
}

// TestCephRBDMigrationSourcesIntegration follows native RBD migration of a
// clone and of a journaling image mirrored in journal mode, with the
// explicit OSD API; every mutation stays with native librbd. In the
// fixture's RBD pool native librbd creates the parent p (layering,
// exclusive-lock, object-map, fast-diff) with writes and one snapshot, its
// clone c (clone format 2) with writes of its own, both owned pools in the
// image mirror mode, and the image j (layering, exclusive-lock, journaling)
// with writes and journal-mode mirroring enabled. It then migrates c to c2
// and j to j2 in the second owned pool, each by prepare, execute and commit.
//
// After every native step the Go client sends, in the pool of each image,
// rbd.dir_get_id for its name to rbd_directory and, to its header,
// rbd.migration_get, rbd.get_features, rbd.parent_get and
// rbd.parent_overlap_get; to p's header rbd.children_list for the snapshot;
// for j and j2 rbd.mirror_image_get to rbd_mirroring and journal.client_list
// to the image's journal header; and stat and read to every head data
// object. Every raw class input, result code and output is compared with
// native librados exec of the same input, and every data object with native
// librados reads. The decoded records are judged, at
// ceph/ceph/blob/v20.2.4/src/librbd/api/Migration.cc:
//
//   - setup: c's parent is p's snapshot with an overlap of the image size,
//     and p's snapshot lists c alone as its child, as native librbd reports;
//     j's mirror record is ENABLED in journal mode with the global ID native
//     librbd reports, and j has the journaling feature.
//   - prepare-clone: c2's parent is p's snapshot too, c2 holds a destination
//     MigrationSpec naming c, and p's snapshot lists c and c2: prepare
//     attaches the destination as a second child. c has left its directory.
//   - execute-clone and commit-clone: after execute c2 is the EXECUTED
//     destination of c with p's snapshot as its parent, and its data
//     objects are c's; after commit c2 has no MigrationSpec and
//     keeps its parent, c's header is gone and p's snapshot lists c2 alone.
//     Native librbd reads c2 as the parent's bytes under the clone's own
//     writes.
//   - prepare-mirror: j's mirror record is gone (prepare disables mirroring
//     of the source and removes the record) and j2's MigrationSpec records
//     mirroring in journal mode; j2 has no mirror record yet.
//   - execute-mirror: j2's state is EXECUTED with the mirroring record of
//     the prepare and j's data objects, while neither image has a mirror
//     record: enabling is the commit's.
//   - commit-mirror: after commit j2's mirror record is
//     ENABLED in journal mode with a new global ID, j's header is gone and j2
//     keeps the journaling feature; native librbd reads j2 as j's bytes.
//
// Finally native librbd removes j2, c2, the parent snapshot and p and
// disables both pools' mirror mode, and the Go reads of the removed headers
// answer ENOENT.
//
// Transport and consumer stay apart here: the Go client carries the class
// calls and the object reads; the parent attachment of the destination, the
// order of the child records, the mirror disable and enable around the
// migration and the journal of the destination are librbd's choices,
// observed through those reads. Not covered: a flattening migration, a
// migration of a clone whose parent is itself migrating, snapshot-mode
// mirroring, a mirrored image whose journal has a registered peer, and
// migration with rbd-mirror running.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-rbdmigrationsources key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 rbd=1 capabilities=rbd-migration-sources
//scenario:row rbd.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-rbdmigrationsources key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 rbd=1 capabilities=rbd-migration-sources
//scenario:covers RBD underlying I/O
//fixture:isolated adds a second owned pool and mirror modes; natively migrates a clone and a journal-mirrored image
func TestCephRBDMigrationSourcesIntegration(t *testing.T) {
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if os.Getenv("CEPH_MSGR_TEST_RBD") != "1" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" || dir == "" {
		t.Skip("requires the opt-in disposable RBD fixture (CEPH_MSGR_TEST_RBD=1)")
	}
	var oracle nativeRBDOracle
	var groupOracle nativeRBDGroupOracle
	if err := errors.Join(readMDSFreshJSON(filepath.Join(dir, "rbd-base-oracle.json"), &oracle), readMDSFreshJSON(filepath.Join(dir, "rbd-base-oracle.json"), &groupOracle)); err != nil {
		t.Fatal(err)
	}
	token, identity := oracle.Token, os.Getenv("CEPH_MSGR_RBD_BASE_IDENTITY")
	second := groupOracle.SecondPool
	if second == nil || second.Name != "ceph-msgr-rbd2-"+token || second.ID == oracle.Pool.ID || second.Flags&1 != 0 {
		t.Fatal("native RBD oracle lacks the second owned pool", second)
	}
	if oracle.Source != mdsFreshSource || len(token) != 32 || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.Plan.Pool != "ceph-msgr-rbd-"+token || oracle.Pool.Name != oracle.Plan.Pool ||
		oracle.Pool.Flags&1 != 0 || identity != "client.rbd-base-"+token || oracle.ClientIdentity != identity || oracle.Caps["mon"] != "profile rbd" ||
		oracle.Caps["osd"] != "profile rbd pool="+oracle.Plan.Pool+", profile rbd pool="+second.Name {
		t.Fatal("native RBD oracle scope differs", oracle.Source, oracle.Pool, identity, oracle.Caps)
	}
	options := integrationOptions(t)
	encoded, err := os.ReadFile(os.Getenv("CEPH_MSGR_RBD_BASE_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	private, err := cephx.ParseKey(strings.TrimSpace(string(encoded)))
	wantType, profileErr := mdsFreshExpectedKeyType(os.Getenv("CEPH_MSGR_TEST_KEY_TYPE"))
	if err != nil || profileErr != nil || private.Type() != wantType {
		t.Fatal("RBD credential does not match the selected key profile")
	}
	if options.Key, err = cephmsgr.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		t.Fatal(err)
	}
	clear(encoded)
	options.Identity, options.EnableOSD = identity, true
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	started := time.Now()
	c, err := cephmsgr.Dial(ctx, options)
	if err != nil {
		t.Fatal("authenticate the RBD-profile Go client", err)
	}
	defer c.Close()
	gid := c.Snapshot().GlobalID
	poolID, secondID := oracle.Pool.ID, second.ID
	poolNames := map[int64]string{poolID: oracle.Plan.Pool, secondID: second.Name}
	evidence := rbdMigrationSourcesEvidence{Token: token, Pool: oracle.Plan.Pool, PoolID: poolID, SecondPool: second.Name, SecondPoolID: secondID, GoGlobalID: gid,
		States: map[string]map[string]rbdMigrationSourcesState{}, Timings: map[string]string{}}
	defer func() {
		evidence.Timings["total"] = time.Since(started).String()
		data, err := json.Marshal(evidence)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "rbd-migration-sources-results.json"), data)
		}
		if err != nil {
			t.Error("RBD migration-sources evidence", err)
		}
	}()

	// Native control: one closed action at a time, each journaled by the
	// fixture and answered with its own receipt.
	var plan nativeRBDMigrationSourcesPlan
	native := func(t *testing.T, action string) *nativeRBDMigrationSources {
		t.Helper()
		receipt := filepath.Join(dir, "rbd-migration-sources-"+action+".json")
		if err := os.Remove(receipt); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		begun := time.Now()
		if err := testcluster.RequestControl(ctx, dir, "rbd-migration-sources", "rbd-migration-sources-completed", token, action); err != nil {
			t.Fatal("native RBD migration-sources", action, err)
		}
		evidence.Timings["native_"+action] = time.Since(begun).String()
		var result struct {
			Source    string                        `json:"source_commit"`
			Token     string                        `json:"token"`
			RequestID int64                         `json:"request_id"`
			Action    string                        `json:"action"`
			Plan      nativeRBDMigrationSourcesPlan `json:"plan"`
			Native    *nativeRBDMigrationSources    `json:"native"`
			Process   *struct {
				Stderr   []byte
				ExitCode int
				TimedOut bool
			} `json:"native_process"`
			Mutation *struct {
				Kind      string `json:"kind"`
				RequestID int64  `json:"request_id"`
				ReadOnly  bool   `json:"read_only"`
				State     string `json:"state"`
			} `json:"mutation"`
			Complete  bool   `json:"complete"`
			Error     string `json:"error"`
			ElapsedMS int64  `json:"elapsed_ms"`
		}
		if err := readMDSFreshJSON(receipt, &result); err != nil {
			t.Fatal(err)
		}
		n := result.Native
		if result.Source != mdsFreshSource || result.Token != token || result.Action != action || !result.Complete || result.Error != "" || result.Mutation == nil ||
			result.Mutation.Kind != "native-migration-sources-"+action || result.Mutation.State != "applied" || result.Mutation.ReadOnly || result.Mutation.RequestID != result.RequestID ||
			result.Process == nil || result.Process.ExitCode != 0 || result.Process.TimedOut || n == nil || n.Action != action || n.RequestID != result.RequestID ||
			n.NativeGlobalID == 0 || n.NativeGlobalID == gid || n.PoolID != poolID || n.SecondPoolID != secondID || plan.Pool != "" && !reflect.DeepEqual(result.Plan, plan) {
			t.Fatal("native RBD migration-sources receipt differs", action, result.Error)
		}
		if !rbdGroupStderrAllowed(result.Process.Stderr, nil) {
			t.Fatalf("native RBD migration-sources %s logged unexpected errors: %q", action, result.Process.Stderr)
		}
		if plan.Pool == "" {
			plan = result.Plan
		}
		evidence.NativeActions = append(evidence.NativeActions, rbdGroupNativeActionEvidence{Action: action, RequestID: result.RequestID, NativeGlobalID: n.NativeGlobalID,
			ElapsedMS: result.ElapsedMS, StderrLines: strings.Count(string(result.Process.Stderr), "\n")})
		return n
	}
	setup := native(t, "setup")
	short := "-" + token[:8]
	if plan.Pool != oracle.Plan.Pool || plan.SecondPool != second.Name || plan.Parent != "ceph-msgr-mpar-"+token || plan.ParentSnapshot != "ceph-msgr-mpsnap"+short ||
		plan.Clone != "ceph-msgr-mcln-"+token || plan.CloneDest != "ceph-msgr-mclnd-"+token || plan.Journaled != "ceph-msgr-mjnl-"+token ||
		plan.JournaledDest != "ceph-msgr-mjnld-"+token || plan.Order != 16 || plan.Size != 192<<10 || plan.Features != 1|4|8|16 || plan.JournalFeatures != 1|4|rbdFeatureJournaling {
		t.Fatal("RBD migration-sources plan differs", plan)
	}
	// The native writes are the test's pattern; the expected images are built
	// from them.
	i := 0
	for _, w := range []struct {
		key     string
		extents []nativeRBDExtent
	}{{"p", plan.ParentWrites}, {"c", plan.CloneWrites}, {"j", plan.JournalWrites}} {
		for _, e := range w.extents {
			sum := sha256.Sum256(rbdMigrationSourcesPattern(token, w.key, e.Offset, e.Length))
			if i >= len(setup.Writes) || setup.Writes[i].Image != w.key || setup.Writes[i].Offset != e.Offset || setup.Writes[i].Length != e.Length ||
				setup.Writes[i].SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatal("test-only RBD migration-sources pattern differs from the native driver", i)
			}
			i++
		}
	}
	if i != len(setup.Writes) {
		t.Fatal("native RBD migration-sources writes differ from the plan")
	}
	image := func(keys ...string) string {
		view := make([]byte, plan.Size)
		for _, key := range keys {
			for _, e := range map[string][]nativeRBDExtent{"p": plan.ParentWrites, "c": plan.CloneWrites, "j": plan.JournalWrites}[key] {
				copy(view[e.Offset:], rbdMigrationSourcesPattern(token, key, e.Offset, e.Length))
			}
		}
		sum := sha256.Sum256(view)
		return hex.EncodeToString(sum[:])
	}
	cloneImage, journalImage := image("p", "c"), image("j")
	if setup.ParentSnapID == 0 {
		t.Fatal("native RBD migration-sources parent snapshot is unknown")
	}
	evidence.ParentSnapID = setup.ParentSnapID

	addresses := osdDumpAddresses(t, ctx, c)
	connections := map[int32]*cephmsgr.OSDConnection{}
	defer func() {
		for _, o := range connections {
			o.Close()
		}
	}()
	route := func(t *testing.T, pool int64, object string) (rbdRoute, *cephmsgr.OSDConnection) {
		t.Helper()
		name, owned := poolNames[pool]
		if !owned {
			t.Fatal("RBD migration-sources object is outside the owned pools", pool, object)
		}
		p, err := recoveryObjectPlacement(ctx, c, name, object)
		if err != nil {
			t.Fatal(err)
		}
		r := rbdRoute{Object: object, Pool: p.PoolID, Hash: p.Hash, Epoch: p.Epoch, RawPGID: p.RawPGID, PGID: p.PGID, Primary: p.Primary, Address: addresses[p.Primary]}
		if r.Pool != pool || r.Primary < 0 || r.Address == "" || p.Acting[0] != p.Primary {
			t.Fatal("caller-side RBD object placement differs", r)
		}
		if connections[r.Primary] == nil {
			o, err := c.OpenOSD(ctx, cephmsgr.OSDTarget{ID: r.Primary, Address: r.Address})
			if err != nil {
				t.Fatal("explicit OSD connection", err)
			}
			connections[r.Primary] = o
		}
		return r, connections[r.Primary]
	}
	send := func(t *testing.T, label string, pool int64, object string, readSnap uint64, ops ...cephmsgr.OSDOperation) (cephmsgr.OSDReply, error) {
		t.Helper()
		r, o := route(t, pool, object)
		req := cephmsgr.OSDRequest{MapEpoch: r.Epoch, Object: cephmsgr.OSDObject{Pool: r.Pool, Name: r.Object, Hash: r.Hash}, Operations: ops, ReadSnapshot: readSnap}
		reply, err := o.Request(ctx, req)
		e := rbdGroupRequestEvidence{Label: label, Route: r, Submission: reply.Submission, Transaction: reply.Transaction, GlobalID: reply.GlobalID, MapEpoch: reply.MapEpoch, PG: reply.PG,
			Code: reply.Code, Flags: reply.Flags, UserVersion: reply.UserVersion}
		if len(ops) == 1 && ops[0].Code == cephmsgr.OSDCall {
			e.InputHex = hex.EncodeToString(ops[0].Data)
		}
		if err != nil {
			e.Error = err.Error()
		}
		evidence.Requests = append(evidence.Requests, e)
		if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.GlobalID != gid || reply.Object != r.Object || reply.PG.Pool != uint64(r.Pool) ||
			reply.PG.Seed != r.Hash || reply.MapEpoch < r.Epoch || reply.RetryAttempt != 0 {
			t.Fatalf("%s: OSD reply identity differs: %v", label, err)
		}
		return reply, err
	}
	// call sends one read-mode CALL with the test's own input and requires
	// native librados exec's result code and output for the same input.
	call := func(t *testing.T, label string, pool int64, n nativeRBDGroupCall, object, class, method string, input []byte) []byte {
		t.Helper()
		if n.Object != object || n.Class != class || n.Method != method || n.InputHex != hex.EncodeToString(input) {
			t.Fatalf("%s: native exec of %s.%s names another object or input: %+v (want %s, %x)", label, class, method, n, object, input)
		}
		reply, err := send(t, label, pool, object, 0, cephmsgr.OSDOperation{Code: cephmsgr.OSDCall, Data: input,
			Class: cephmsgr.OSDClassInput{Class: class, Method: method, Mode: cephmsgr.OSDCallRead, MaxOutputBytes: 8192}})
		if n.Code != 0 {
			var server *cephmsgr.OSDError
			if !errors.As(err, &server) || server.Code != n.Code || reply.Code != n.Code {
				t.Fatalf("%s: Go CALL %s.%s: native result %d, Go %v", label, class, method, n.Code, err)
			}
			return nil
		}
		if err != nil || reply.Code != 0 || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
			t.Fatalf("%s: Go CALL %s.%s: %v (native answered 0)", label, class, method, err)
		}
		if got := reply.Operations[0].Data; hex.EncodeToString(got) != n.OutputHex {
			t.Fatalf("%s: Go CALL %s.%s output differs from native librados exec: native=%s go=%x", label, class, method, n.OutputHex, got)
		}
		return reply.Operations[0].Data
	}
	ids := map[string]string{}
	keys := []string{"p", "c", "c2", "j", "j2"}
	poolOfKey := map[string]int64{"p": poolID, "c": poolID, "c2": secondID, "j": poolID, "j2": secondID}
	nameOf := map[string]string{"p": plan.Parent, "c": plan.Clone, "c2": plan.CloneDest, "j": plan.Journaled, "j2": plan.JournaledDest}
	objectSize := uint64(1) << plan.Order
	// observe repeats every native read of one observation and returns what
	// the Go reads established, by key.
	observe := func(t *testing.T, phase string, n *nativeRBDMigrationSources) map[string]rbdMigrationSourcesState {
		t.Helper()
		if len(n.Images) != len(keys) || n.ParentSnapID != setup.ParentSnapID {
			t.Fatal("native RBD migration-sources observation differs", phase)
		}
		states := map[string]rbdMigrationSourcesState{}
		for k, v := range n.Images {
			key, pool := keys[k], poolOfKey[keys[k]]
			label := phase + "_" + key
			if v.Key != key || v.Name != nameOf[key] || v.PoolID != pool || len(v.Calls) == 0 {
				t.Fatal("native RBD migration-sources image view differs", label)
			}
			st := rbdMigrationSourcesState{IDSource: v.IDSource}
			out := call(t, label+"_dir_get_id", pool, v.Calls[0], "rbd_directory", "rbd", "dir_get_id", rbdGroupString(nil, nameOf[key]))
			if out != nil {
				d := &rbdDecoder{data: out}
				st.ImageID = d.str()
				if err := d.done(); err != nil || st.ImageID != v.ImageID || v.IDSource != "directory" {
					t.Fatal("dir_get_id output differs from the native image ID", label, err)
				}
			} else if v.IDSource == "directory" {
				t.Fatal("native librbd found a directory entry Go did not", label)
			}
			st.ImageID = v.ImageID
			if v.ImageID == "" {
				states[key] = st
				continue
			}
			if ids[key] != "" && ids[key] != v.ImageID {
				t.Fatal("image ID changed", label)
			}
			ids[key] = v.ImageID
			header := "rbd_header." + v.ImageID
			calls := v.Calls[1:]
			next := func(object, class, method string, input []byte) []byte {
				t.Helper()
				if len(calls) == 0 {
					t.Fatalf("%s: native observation lacks %s.%s", label, class, method)
				}
				n := calls[0]
				calls = calls[1:]
				return call(t, label+"_"+method, pool, n, object, class, method, input)
			}
			st.HeaderExists = v.HeaderErrno == 0
			if st.HeaderExists {
				if out := next(header, "rbd", "migration_get", nil); out != nil {
					spec, err := decodeRBDMigrationSpec(out)
					if err != nil {
						t.Fatal(label, err)
					}
					st.Migration = &spec
				}
				if out := next(header, "rbd", "get_features", binary.LittleEndian.AppendUint64(nil, rbdNoSnap)); out != nil {
					d := &rbdDecoder{data: out}
					st.Features, _ = d.u64(), d.u64()
					if err := d.done(); err != nil {
						t.Fatal(label, err)
					}
				}
				if out := next(header, "rbd", "parent_get", nil); out != nil {
					spec, err := decodeRBDParentSpec(out)
					if err != nil {
						t.Fatal(label, err)
					}
					if spec.PoolID != -1 {
						st.Parent = &spec
					}
				}
				if out := next(header, "rbd", "parent_overlap_get", binary.LittleEndian.AppendUint64(nil, rbdNoSnap)); out != nil {
					if st.Overlap, err = decodeRBDOptionalU64(out); err != nil {
						t.Fatal(label, err)
					}
				}
				if key == "p" {
					if out := next(header, "rbd", "children_list", binary.LittleEndian.AppendUint64(nil, setup.ParentSnapID)); out != nil {
						if st.Children, err = decodeRBDChildren(out); err != nil {
							t.Fatal(label, err)
						}
					}
				}
			}
			if key == "j" || key == "j2" {
				mirrorCall := calls[0]
				st.MirrorCode = mirrorCall.Code
				if out := next("rbd_mirroring", "rbd", "mirror_image_get", rbdGroupString(nil, v.ImageID)); out != nil {
					m, err := decodeRBDMirrorImage(out)
					if err != nil {
						t.Fatal(label, err)
					}
					st.Mirror = &m
				}
				if out := next("journal."+v.ImageID, "journal", "client_list", binary.LittleEndian.AppendUint64(rbdGroupString(nil, ""), rbdMigrationSourcesOverflow)); out != nil {
					st.JournalClients = hex.EncodeToString(out)
				}
			}
			if len(calls) != 0 {
				t.Fatalf("%s: native observation lists %d class calls the test does not send", label, len(calls))
			}
			// The head data objects, each against native librados.
			for j, o := range v.Objects {
				object := fmt.Sprintf("rbd_data.%s.%016x", v.ImageID, j)
				reply, err := send(t, fmt.Sprintf("%s_read_%d", label, j), pool, object, 0, cephmsgr.OSDOperation{Code: cephmsgr.OSDStat},
					cephmsgr.OSDOperation{Code: cephmsgr.OSDRead, Length: objectSize})
				if o.Errno == 2 {
					var server *cephmsgr.OSDError
					if !errors.As(err, &server) || server.Code != -2 {
						t.Fatalf("%s object %d: native librados reports ENOENT, Go %v", label, j, err)
					}
					st.Objects = append(st.Objects, "")
					continue
				}
				if err != nil || len(reply.Operations) != 2 || len(reply.Operations[0].Data) != 16 || binary.LittleEndian.Uint64(reply.Operations[0].Data) != o.Size {
					t.Fatalf("%s object %d stat differs from native librados (%d bytes): %v", label, j, o.Size, err)
				}
				sum := sha256.Sum256(reply.Operations[1].Data)
				if uint64(len(reply.Operations[1].Data)) != o.Size || hex.EncodeToString(sum[:]) != o.SHA256 {
					t.Fatalf("%s object %d bytes differ from native librados", label, j)
				}
				st.Objects = append(st.Objects, o.SHA256)
			}
			states[key] = st
		}
		evidence.States[phase] = states
		return states
	}
	check := func(phase string, ok bool, format string, args ...any) {
		t.Helper()
		if !ok {
			t.Fatalf("%s: %s", phase, fmt.Sprintf(format, args...))
		}
	}
	nativeView := func(n *nativeRBDMigrationSources, key string) nativeRBDMigrationSourcesImage {
		return n.Images[slices.Index(keys, key)]
	}
	child := func(pool int64, id string) rbdChildSpec { return rbdChildSpec{PoolID: pool, ImageID: id} }
	nativeChildren := func(n *nativeRBDMigrationSources) []string { return nativeView(n, "p").Native.Children }
	parentOf := func(phase string, st rbdMigrationSourcesState, v nativeRBDMigrationSourcesImage) {
		t.Helper()
		check(phase, st.Parent != nil && *st.Parent == rbdParentSpec{PoolID: poolID, ImageID: ids["p"], SnapID: setup.ParentSnapID} && st.Overlap != nil && *st.Overlap == plan.Size,
			"%s's parent is not p's snapshot with the image size as overlap: %+v %v", v.Key, st.Parent, st.Overlap)
		np := v.Native.Parent
		check(phase, v.Native.Errno != 0 || np != nil && np.Pool == plan.Pool && np.ImageID == ids["p"] && np.SnapID == setup.ParentSnapID,
			"native librbd reports another parent of %s: %+v", v.Key, np)
	}

	// setup
	st := observe(t, "setup", setup)
	check("setup", st["p"].HeaderExists && st["c"].HeaderExists && st["j"].HeaderExists && st["c2"].ImageID == "" && st["j2"].ImageID == "", "images differ from the plan: %+v", st)
	parentOf("setup", st["c"], nativeView(setup, "c"))
	check("setup", reflect.DeepEqual(st["p"].Children, []rbdChildSpec{child(poolID, ids["c"])}) && slices.Equal(nativeChildren(setup), []string{plan.Pool + "/" + ids["c"]}),
		"p's snapshot does not list c alone: %+v, native %v", st["p"].Children, nativeChildren(setup))
	jm, nj := st["j"].Mirror, nativeView(setup, "j").Native
	check("setup", jm != nil && jm.State == rbdMirrorImageStateEnabled && jm.Mode == rbdMirrorImageModeJournal && jm.GlobalID != "" && nj.Mirror != nil &&
		nj.Mirror.GlobalID == jm.GlobalID && nj.Mirror.State == rbdMirrorImageStateEnabled && nj.Mirror.Primary, "j's mirror record is not ENABLED in journal mode as native librbd reports: %+v %+v",
		jm, nj.Mirror)
	check("setup", st["j"].Features&rbdFeatureJournaling != 0 && st["j"].JournalClients != "" && nj.HeadSHA256 == journalImage && nativeView(setup, "c").Native.HeadSHA256 == cloneImage,
		"j lacks journaling or a journal, or a native image read differs")
	firstGlobalID := jm.GlobalID

	// The clone.
	n := native(t, "prepare-clone")
	st = observe(t, "prepare-clone", n)
	parentOf("prepare-clone", st["c2"], nativeView(n, "c2"))
	m := st["c2"].Migration
	check("prepare-clone", m != nil && m.HeaderType == rbdMigrationHeaderDestination && m.PoolID == poolID && m.ImageName == plan.Clone && m.ImageID == ids["c"] &&
		m.State == rbdMigrationStatePrepared && st["c"].Migration != nil && st["c"].Migration.HeaderType == rbdMigrationHeaderSource && st["c"].IDSource == "trash",
		"the clone's migration records differ: c2 %+v, c %+v", m, st["c"].Migration)
	wantChildren := []rbdChildSpec{child(poolID, ids["c"]), child(secondID, ids["c2"])}
	nativeWant := []string{plan.Pool + "/" + ids["c"], second.Name + "/" + ids["c2"]}
	slices.Sort(nativeWant)
	check("prepare-clone", reflect.DeepEqual(st["p"].Children, wantChildren) && slices.Equal(nativeChildren(n), nativeWant),
		"p's snapshot does not list c and c2: %+v, native %v", st["p"].Children, nativeChildren(n))
	cloneObjects := st["c"].Objects
	n = native(t, "execute-clone")
	st = observe(t, "execute-clone", n)
	m = st["c2"].Migration
	parentOf("execute-clone", st["c2"], nativeView(n, "c2"))
	check("execute-clone", m != nil && m.HeaderType == rbdMigrationHeaderDestination && m.PoolID == poolID && m.ImageName == plan.Clone && m.ImageID == ids["c"] && !m.Mirroring &&
		m.State == rbdMigrationStateExecuted && st["c"].Migration != nil && st["c"].Migration.HeaderType == rbdMigrationHeaderSource && st["c"].IDSource == "trash" &&
		slices.Equal(st["c2"].Objects, cloneObjects),
		"c2 is not the EXECUTED destination of c with c's data objects: c2 %+v, c %+v", m, st["c"].Migration)
	n = native(t, "commit-clone")
	st = observe(t, "commit-clone", n)
	parentOf("commit-clone", st["c2"], nativeView(n, "c2"))
	check("commit-clone", st["c2"].Migration == nil && !st["c"].HeaderExists && reflect.DeepEqual(st["p"].Children, []rbdChildSpec{child(secondID, ids["c2"])}) &&
		slices.Equal(nativeChildren(n), []string{second.Name + "/" + ids["c2"]}) && nativeView(n, "c2").Native.HeadSHA256 == cloneImage && slices.Equal(st["c2"].Objects, cloneObjects),
		"after commit c2 is not the only child, with c's bytes and no migration record: children %+v, native %v", st["p"].Children, nativeChildren(n))

	// The journal-mirrored image.
	n = native(t, "prepare-mirror")
	st = observe(t, "prepare-mirror", n)
	m = st["j2"].Migration
	check("prepare-mirror", st["j"].Mirror == nil && st["j"].MirrorCode == -2 && st["j2"].Mirror == nil && st["j2"].MirrorCode == -2 && m != nil &&
		m.HeaderType == rbdMigrationHeaderDestination && m.ImageID == ids["j"] && m.Mirroring && m.MirrorImageMode == rbdMirrorImageModeJournal && m.State == rbdMigrationStatePrepared,
		"the source's mirroring was not disabled and recorded in j2's migration record: j %+v (%d), j2 %+v, record %+v", st["j"].Mirror, st["j"].MirrorCode, st["j2"].Mirror, m)
	journalObjects := st["j"].Objects
	n = native(t, "execute-mirror")
	st = observe(t, "execute-mirror", n)
	m = st["j2"].Migration
	// Executed, the copy is complete while mirroring stays deferred to the
	// commit: neither image has a mirror record yet.
	check("execute-mirror", m != nil && m.HeaderType == rbdMigrationHeaderDestination && m.PoolID == poolID && m.ImageName == plan.Journaled && m.ImageID == ids["j"] &&
		m.Mirroring && m.MirrorImageMode == rbdMirrorImageModeJournal && m.State == rbdMigrationStateExecuted && st["j"].Migration != nil &&
		st["j"].Migration.HeaderType == rbdMigrationHeaderSource && st["j"].IDSource == "trash" && st["j"].Mirror == nil && st["j"].MirrorCode == -2 && st["j2"].Mirror == nil &&
		st["j2"].MirrorCode == -2 && st["j2"].Features&rbdFeatureJournaling != 0 && slices.Equal(st["j2"].Objects, journalObjects),
		"j2 is not the EXECUTED destination of j with j's data objects and mirroring deferred: j2 %+v, j %+v, mirror records %+v (%d) %+v (%d)", m, st["j"].Migration,
		st["j"].Mirror, st["j"].MirrorCode, st["j2"].Mirror, st["j2"].MirrorCode)
	n = native(t, "commit-mirror")
	st = observe(t, "commit-mirror", n)
	jm, nj = st["j2"].Mirror, nativeView(n, "j2").Native
	check("commit-mirror", jm != nil && jm.State == rbdMirrorImageStateEnabled && jm.Mode == rbdMirrorImageModeJournal && jm.GlobalID != "" && jm.GlobalID != firstGlobalID &&
		nj.Mirror != nil && nj.Mirror.GlobalID == jm.GlobalID && nj.Mirror.Primary && st["j2"].Migration == nil && !st["j"].HeaderExists &&
		st["j2"].Features&rbdFeatureJournaling != 0 && nj.HeadSHA256 == journalImage && slices.Equal(st["j2"].Objects, journalObjects),
		"j2 is not mirrored in journal mode with a new global ID and j's bytes after commit: %+v, native %+v", jm, nj.Mirror)

	// cleanup
	n = native(t, "cleanup")
	if len(n.Removed) != 3 || !slices.Equal(n.MirrorModes, []int{0, 0}) || !slices.Equal(n.ImagesListed, []string{plan.Pool + "/" + oracle.Plan.Image}) {
		t.Fatal("native RBD migration-sources cleanup differs", n.MirrorModes, n.ImagesListed)
	}
	for _, r := range n.Removed {
		if r.ImageID != ids[r.Key] || r.HeaderErrno != 2 || r.IDErrno != 2 {
			t.Fatal("native RBD migration-sources removal left an object", r)
		}
		pool := poolOfKey[r.Key]
		call(t, "cleanup_"+r.Key+"_get_features", pool, nativeRBDGroupCall{Object: "rbd_header." + r.ImageID, Class: "rbd", Method: "get_features",
			InputHex: hex.EncodeToString(binary.LittleEndian.AppendUint64(nil, rbdNoSnap)), Code: -2}, "rbd_header."+r.ImageID, "rbd", "get_features",
			binary.LittleEndian.AppendUint64(nil, rbdNoSnap))
	}
	t.Logf("go rbd migration sources parent=%s clone=%s->%s journaled=%s->%s mirror_global_ids=%s,%s requests=%d", ids["p"], ids["c"], ids["c2"], ids["j"], ids["j2"], firstGlobalID,
		jm.GlobalID, len(evidence.Requests))
}
