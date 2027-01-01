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
	return rbdClassOp(class, method, mode, input, 65536)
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

// Preserve the evidence selected by each driver. In particular, the lost
// append record keeps digests without embedding the bytes under test.
type rbdEvidenceKind int

const (
	rbdBaseRecord rbdEvidenceKind = iota
	rbdGroupRecord
	rbdWriteRecord
	rbdCloneRecord
	rbdMetadataRecord
	rbdOwnerLossRecord
	rbdLostAppendRecord
)

func (kind rbdEvidenceKind) outputs(reply osd.Reply) []rbdOperationEvidence {
	var outputs []rbdOperationEvidence
	for _, op := range reply.Operations {
		o := rbdOperationEvidence{Code: uint16(op.Code), Result: op.Result, Length: op.Length, DataLength: len(op.Data), DataSHA256: rbdDigest(op.Data)}
		if kind != rbdLostAppendRecord {
			if len(op.Data) <= 512 {
				o.DataHex = hex.EncodeToString(op.Data)
			}
			if op.Code == osd.Call && kind != rbdOwnerLossRecord {
				o.ClassOutput = op.Class.OutputLength
			}
			if kind != rbdGroupRecord && kind != rbdCloneRecord {
				o.Watchers = op.Watchers
			}
		}
		if kind == rbdBaseRecord || kind == rbdCloneRecord || kind == rbdWriteRecord {
			o.Extents = op.SparseRead.Extents
			if op.Code == osd.ListSnapshots {
				list := op.Snapshots
				o.Snapshots = &list
			}
		}
		outputs = append(outputs, o)
	}
	return outputs
}

func rbdDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (kind rbdEvidenceKind) writeEvidence(label string, r rbdRoute, req osd.Request, reply osd.Reply, err error) rbdWriteRequestEvidence {
	e := rbdWriteRequestEvidence{Label: label, Route: r, Submission: reply.Submission, Transaction: reply.Transaction, GlobalID: reply.GlobalID,
		MapEpoch: reply.MapEpoch, PG: reply.PG, Code: reply.Code, Flags: reply.Flags, UserVersion: reply.UserVersion, LegacyVersion: reply.LegacyVersion, ReplayVersion: reply.ReplayVersion,
		Operations: kind.outputs(reply)}
	if kind == rbdWriteRecord || kind == rbdCloneRecord {
		e.ReadSnapshot = req.ReadSnapshot
		if req.SnapContext.Sequence != 0 || len(req.SnapContext.Snapshots) != 0 {
			snapc := req.SnapContext
			e.SnapContext = &snapc
		}
	}
	if req.ModificationTime != (osd.Time{}) {
		mtime := req.ModificationTime
		e.ModificationTime = &mtime
	}
	for _, op := range req.Operations {
		in := rbdOperationInputEvidence{Code: uint16(op.Code), Offset: op.Offset, Length: op.Length, DataLength: len(op.Data), DataSHA256: rbdDigest(op.Data),
			Class: op.Class.Class, Method: op.Class.Method, Mode: uint8(op.Class.Mode)}
		if kind != rbdLostAppendRecord {
			in.Flags = uint32(op.Flags)
			if len(op.Data) <= 512 {
				in.DataHex = hex.EncodeToString(op.Data)
			} else if kind == rbdCloneRecord && op.Code == osd.Call {
				// Keep the copy-up extent map and data length prefix.
				in.DataHex = hex.EncodeToString(op.Data[:min(len(op.Data), 4+16*int(binary.LittleEndian.Uint32(op.Data))+4)])
			}
			if op.Code == osd.SetAllocHint && kind != rbdOwnerLossRecord {
				hint := op.AllocHint
				in.AllocHint = &hint
			}
		}
		e.Inputs = append(e.Inputs, in)
	}
	if err != nil {
		e.Error = err.Error()
	}
	return e
}

func rbdGroupRequestRecord(label string, r rbdRoute, req osd.Request, reply osd.Reply, err error) rbdGroupRequestEvidence {
	e := rbdGroupRequestEvidence{Label: label, Route: r, ReadSnapshot: req.ReadSnapshot, Submission: reply.Submission, Transaction: reply.Transaction, GlobalID: reply.GlobalID,
		MapEpoch: reply.MapEpoch, PG: reply.PG, Code: reply.Code, Flags: reply.Flags, UserVersion: reply.UserVersion, Operations: rbdGroupRecord.outputs(reply)}
	if len(req.Operations) == 1 && req.Operations[0].Code == osd.Call {
		e.InputHex = hex.EncodeToString(req.Operations[0].Data)
	}
	if err != nil {
		e.Error = err.Error()
	}
	return e
}

func rbdPattern(seed string, offset, length uint64) []byte {
	var data []byte
	for counter := 0; uint64(len(data)) < length; counter++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "ceph-msgr-rbd-%s:%d:%d", seed, offset, counter))
		data = append(data, sum[:]...)
	}
	return data[:length]
}

func rbdClassOp(class, method string, mode osd.CallMode, input []byte, limit uint32) osd.Operation {
	return osd.Operation{Code: osd.Call, Data: input, Class: osd.ClassInput{Class: class, Method: method, Mode: mode, MaxOutputBytes: limit}}
}

type rbdIO struct {
	ctx    context.Context
	gid    uint64
	record func(string, rbdRoute, osd.Request, osd.Reply, error)
}

// Keep the request and the raw reply before checking the expected outcome.
func (c rbdIO) send(label string, r rbdRoute, o *osd.Connection, req osd.Request) (osd.Reply, error) {
	reply, err := o.Request(c.ctx, req)
	c.record(label, r, req, reply, err)
	return reply, err
}

// Send a single metadata CALL without a snapshot context. Writes carry a
// modification time and must report an on-disk version.
func (c rbdIO) call(t *testing.T, label string, r rbdRoute, o *osd.Connection, op osd.Operation, code int32) osd.Reply {
	t.Helper()
	req := rbdRequest(r, op)
	write := op.Class.Mode == osd.CallWrite
	if write {
		req.ModificationTime = rbdNow()
	}
	reply, err := c.send(label, r, o, req)
	var server *osd.Error
	if code == 0 && err != nil || code != 0 && (!errors.As(err, &server) || server.Code != code) {
		t.Fatalf("Go CALL %s.%s (%s): want %d, got %v", op.Class.Class, op.Class.Method, label, code, err)
	}
	checkRBDReply(t, c.gid, r, reply, code, write)
	if code != 0 {
		return reply
	}
	got := reply.Operations[0]
	if got.Result != 0 || got.Class.ClassLength != uint8(len(op.Class.Class)) || got.Class.MethodLength != uint8(len(op.Class.Method)) ||
		got.Class.InputLength != uint32(len(op.Data)) || got.Class.OutputLength != uint64(len(got.Data)) || write && len(got.Data) != 0 {
		t.Fatalf("CALL %s.%s per-op result or union echo differs: %+v", op.Class.Class, op.Class.Method, got.Class)
	}
	return reply
}

func (c rbdIO) readRaw(t *testing.T, label string, r rbdRoute, o *osd.Connection, limit uint64) []byte {
	t.Helper()
	req := rbdRequest(r, osd.Operation{Code: osd.Stat}, osd.Operation{Code: osd.Read, Length: limit})
	reply, err := c.send(label, r, o, req)
	var server *osd.Error
	if errors.As(err, &server) && server.Code == -2 {
		checkRBDReply(t, c.gid, r, reply, -2, false)
		return nil
	}
	if err != nil {
		t.Fatal(label, err)
	}
	checkRBDReply(t, c.gid, r, reply, 0, false)
	data := reply.Operations[1].Data
	if binary.LittleEndian.Uint64(reply.Operations[0].Data) != uint64(len(data)) {
		t.Fatal(label, "STAT size differs from the READ length")
	}
	return data
}

func (c rbdIO) listWatchers(t *testing.T, label string, r rbdRoute, o *osd.Connection) []cephosd.Watcher {
	t.Helper()
	req := rbdRequest(r, osd.Operation{Code: osd.ListWatchers, ListWatchers: osd.ListWatchersInput{MaxOutputBytes: 4096}})
	reply, err := c.send(label, r, o, req)
	if err != nil {
		t.Fatal(label, err)
	}
	checkRBDReply(t, c.gid, r, reply, 0, false)
	return reply.Operations[0].Watchers
}

type rbdBlocklistDump[V any] struct {
	Epoch     uint32       `json:"epoch"`
	Blocklist map[string]V `json:"blocklist"`
	Range     map[string]V `json:"range_blocklist"`
}

func readRBDBlocklist[V any](t *testing.T, ctx context.Context, c *control.Client, label string) rbdBlocklistDump[V] {
	t.Helper()
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd dump","format":"json"}`)})
	if err != nil {
		t.Fatal("MON osd dump", label, err)
	}
	var dump rbdBlocklistDump[V]
	if err := json.Unmarshal(result.Data, &dump); err != nil || dump.Epoch == 0 {
		t.Fatal("MON osd dump decoding", label, err)
	}
	return dump
}
