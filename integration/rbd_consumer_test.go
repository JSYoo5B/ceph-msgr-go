package integration_test

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// The native drivers return ordered exec results. Keep the positions here,
// including the distinct inputs of repeated methods on the same object.
// Base and write share the first six calls.
const (
	rbdExecID = iota
	rbdExecHeadSize
	rbdExecSnapSize
	rbdExecPrefix
	rbdExecFeatures
	rbdExecSnapContext
	rbdBaseExecSnapName
	rbdBaseExecSnapshot
	rbdBaseExecCount
)

const (
	rbdWriteExecMetadata = rbdExecSnapContext + 1 + iota
	rbdWriteExecLock
	rbdWriteExecCount
)

const (
	rbdLockExecID = iota
	rbdLockExecSize
	rbdLockExecPrefix
	rbdLockExecFeatures
	rbdLockExecSnapContext
	rbdLockExecHeaderLock
	rbdLockExecMapLock
	rbdLockExecMapLoad
)

const (
	rbdCloneExecID = iota
	rbdCloneExecSize
	_ // get_features
	_ // get_flags
	rbdCloneExecSnapContext
	_ // lock.get_info
	rbdCloneExecParent
	rbdCloneExecOverlap
	rbdCloneExecLegacyParent
	rbdCloneExecPrefix
	rbdCloneExecOpFeatures
)

const (
	rbdCloneSnapExecSnapshot = iota
	rbdCloneSnapExecOverlap
	_ // get_flags
	_ // get_protection_status
	rbdCloneSnapExecLegacyParent
)

const (
	rbdParentExecID = iota
	rbdParentExecPrefix
)

const (
	rbdJournalExecOrder = iota
	rbdJournalExecSplay
	rbdJournalExecPool
	rbdJournalExecMinimum
	rbdJournalExecActive
	rbdJournalExecClients
	rbdJournalExecImage
	rbdJournalExecGo
	rbdJournalExecOracle
	rbdJournalExecNextTag
	rbdJournalExecTags
	rbdJournalExecCount
)

func checkRBDNativeCall(t *testing.T, label string, native nativeRBDWriteClassCall, object, class, method string, input, output []byte) {
	t.Helper()
	if native.Object != object || native.Class != class || native.Method != method || native.InputHex != hex.EncodeToString(input) || native.Code != 0 || native.OutputHex != hex.EncodeToString(output) {
		t.Fatalf("%s: Go CALL %s.%s differs from native librados exec: native=%+v go_input=%x go_output=%x", label, class, method, native, input, output)
	}
}

func readRBDOracle(t *testing.T, dir string, secondPool bool) nativeRBDOracle {
	t.Helper()
	var oracle nativeRBDOracle
	if err := readMDSFreshJSON(filepath.Join(dir, "rbd-base-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}

	token, identity := oracle.Token, os.Getenv("CEPH_MSGR_RBD_BASE_IDENTITY")
	wantCaps := "profile rbd pool=" + oracle.Plan.Pool
	if secondPool {
		second := oracle.SecondPool
		if second == nil || second.Name != "ceph-msgr-rbd2-"+token || second.ID == oracle.Pool.ID || second.Flags&1 != 0 {
			t.Fatal("native RBD oracle lacks the second owned pool", second)
		}
		wantCaps += ", profile rbd pool=" + second.Name
	}
	if !testcluster.FixtureSource(oracle.Source) || len(token) != 32 || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.Plan.Pool != "ceph-msgr-rbd-"+token || oracle.Pool.Name != oracle.Plan.Pool ||
		oracle.Pool.Flags&1 != 0 || identity != "client.rbd-base-"+token || oracle.ClientIdentity != identity || oracle.Caps["mon"] != "profile rbd" || oracle.Caps["osd"] != wantCaps {
		t.Fatal("native RBD oracle scope differs", oracle.Source, oracle.Pool, identity, oracle.Caps)
	}

	return oracle
}

func rbdOptions(t *testing.T, identity string) control.Options {
	t.Helper()
	options := integrationOptions(t)
	encoded, err := os.ReadFile(os.Getenv("CEPH_MSGR_RBD_BASE_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	private, err := cephx.ParseKey(strings.TrimSpace(string(encoded)))
	wantType, profileErr := mdsFreshExpectedKeyType(nativeProfile().KeyType)
	if err != nil || profileErr != nil || private.Type() != wantType {
		t.Fatal("RBD credential does not match the selected key profile")
	}
	if options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		t.Fatal(err)
	}
	clear(encoded)
	options.Identity, options.EnableOSD = identity, true

	return options
}

// The caller supplies the owned pools. Recompute placement for each request
// and reuse only the connection to its current primary.
type rbdRouter struct {
	ctx         context.Context
	client      *control.Client
	poolNames   map[int64]string
	addresses   map[int32]string
	connections map[int32]*osd.Connection
}

func newRBDRouter(t *testing.T, ctx context.Context, c *control.Client, pools map[int64]string) *rbdRouter {
	t.Helper()
	return &rbdRouter{ctx: ctx, client: c, poolNames: pools, addresses: osdDumpAddresses(t, ctx, c), connections: make(map[int32]*osd.Connection)}
}

func (router *rbdRouter) close() {
	for _, o := range router.connections {
		_ = o.Close()
	}
}

func (router *rbdRouter) inPool(pool int64) func(*testing.T, string) (rbdRoute, *osd.Connection) {
	return func(t *testing.T, object string) (rbdRoute, *osd.Connection) {
		t.Helper()
		return router.route(t, pool, object)
	}
}

func (router *rbdRouter) route(t *testing.T, pool int64, object string) (rbdRoute, *osd.Connection) {
	t.Helper()
	name, owned := router.poolNames[pool]
	if !owned {
		t.Fatal("RBD object is outside the owned pools", pool, object)
	}
	p, err := recoveryObjectPlacement(router.ctx, router.client, name, object)
	if err != nil {
		t.Fatal(err)
	}
	r := rbdRoute{Object: object, Pool: p.PoolID, Hash: p.Hash, Epoch: p.Epoch, RawPGID: p.RawPGID, PGID: p.PGID, Primary: p.Primary, Address: router.addresses[p.Primary]}
	if r.Pool != pool || r.Primary < 0 || r.Address == "" || p.Acting[0] != p.Primary {
		t.Fatal("caller-side RBD object placement differs", r)
	}
	if router.connections[r.Primary] == nil {
		o, err := osd.Open(router.ctx, router.client, osd.Target{ID: r.Primary, Address: r.Address})
		if err != nil {
			t.Fatal("explicit OSD connection", err)
		}
		router.connections[r.Primary] = o
	}
	return r, router.connections[r.Primary]
}

func rbdRequest(r rbdRoute, ops ...osd.Operation) osd.Request {
	return osd.Request{MapEpoch: r.Epoch, Object: osd.Object{Pool: r.Pool, Name: r.Object, Hash: r.Hash}, Operations: ops}
}

func rbdNow() osd.Time {
	t := time.Now()
	return osd.Time{Seconds: uint32(t.Unix()), Nanoseconds: uint32(t.Nanosecond())}
}

func rbdJournalClassOp(class, method string, mode osd.CallMode, input []byte) osd.Operation {
	return osd.Operation{Code: osd.Call, Data: input, Class: osd.ClassInput{Class: class, Method: method, Mode: mode, MaxOutputBytes: 65536}}
}

func checkRBDReply(t *testing.T, gid uint64, r rbdRoute, reply osd.Reply, code int32, mutation bool) {
	t.Helper()
	if reply.Code != code || reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.GlobalID != gid || reply.Submission.MapEpoch != r.Epoch ||
		reply.Object != r.Object || reply.PG.Pool != uint64(r.Pool) || reply.PG.Seed != r.Hash || reply.MapEpoch < r.Epoch || reply.RetryAttempt != 0 ||
		mutation && code == 0 && (reply.Flags&cephosd.FlagOnDisk == 0 || reply.UserVersion == 0) {
		t.Fatalf("OSD reply identity differs: code=%d tid=%d gid=%d pg=%+v epoch=%d flags=%#x version=%d", reply.Code, reply.Transaction, reply.GlobalID, reply.PG, reply.MapEpoch, reply.Flags, reply.UserVersion)
	}
}

type rbdReceipt struct {
	Source    string `json:"source_commit"`
	Token     string `json:"token"`
	RequestID int64  `json:"request_id"`
	Action    string `json:"action"`

	Process *struct {
		Stdout, Stderr []byte
		ExitCode       int
		TimedOut       bool
	} `json:"native_process"`
	Mutation *struct {
		Kind      string `json:"kind"`
		RequestID int64  `json:"request_id"`
		Target    string `json:"target"`
		ReadOnly  bool   `json:"read_only"`
		State     string `json:"state"`
	} `json:"mutation"`
	Complete  bool   `json:"complete"`
	Error     string `json:"error"`
	ElapsedMS int64  `json:"elapsed_ms"`
}

// The driver checks the image and plan. The fixture envelope must
// identify the action and the process that ran it.
func (r rbdReceipt) matches(driver, token, action string, readOnly bool, exit int) bool {
	return testcluster.FixtureSource(r.Source) && r.Token == token && r.Action == action && r.Complete && r.Error == "" &&
		r.Mutation != nil && r.Mutation.Kind == "native-"+driver+"-"+action && r.Mutation.State == "applied" &&
		r.Mutation.ReadOnly == readOnly && r.Mutation.RequestID == r.RequestID &&
		r.Process != nil && r.Process.ExitCode == exit && !r.Process.TimedOut
}

func (r rbdReceipt) evidence(globalID uint64) rbdNativeActionEvidence {
	return rbdNativeActionEvidence{Action: r.Action, RequestID: r.RequestID, NativeGlobalID: globalID, ElapsedMS: r.ElapsedMS, StderrBytes: len(r.Process.Stderr)}
}

func (r rbdReceipt) groupEvidence(globalID uint64) rbdGroupNativeActionEvidence {
	return rbdGroupNativeActionEvidence{Action: r.Action, RequestID: r.RequestID, NativeGlobalID: globalID, ElapsedMS: r.ElapsedMS, StderrLines: strings.Count(string(r.Process.Stderr), "\n")}
}

func clearRBDReceipt(t *testing.T, dir, driver, action string) string {
	t.Helper()
	receipt := filepath.Join(dir, "rbd-"+driver+"-"+action+".json")
	if err := os.Remove(receipt); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return receipt
}

func requestRBDAction(t *testing.T, ctx context.Context, dir, driver, token, action string) time.Time {
	t.Helper()
	begun := time.Now()
	if err := testcluster.RequestControl(ctx, dir, "rbd-"+driver, "rbd-"+driver+"-completed", token, action); err != nil {
		t.Fatal("native RBD", driver, action, err)
	}
	return begun
}
