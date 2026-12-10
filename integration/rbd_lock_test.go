package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephRBDExclusiveLockIntegration checks that the explicit OSD API
// carries librbd's exclusive-lock protocol, against a third image created by
// native librbd in the RBD base fixture's owned pool with the exclusive-lock,
// object-map and fast-diff features. Native librbd holds the image open
// read-write and owns the lock; Go reads the owner from lock.get_info and
// LIST_WATCHERS, asks for the lock with a RequestLock notify on its own header
// watch, takes the lock in librbd's managed-lock format once native librbd
// releases it, announces itself with AcquiredLock, updates the object map and
// writes a data object as librbd's writer would, and releases the lock
// (object-map unlock, header unlock, ReleasedLock) when native librbd's next
// write asks for it. Native librbd, librados and `rbd object-map check`
// observe every step independently. Native librbd runs its default
// exclusive_lock::AutomaticPolicy, which releases the lock on RequestLock
// (StandardPolicy, after a manual lock, would answer -EROFS). Pinned
// NotifyLockOwner::handle_notify tolerates an aggregate notify timeout when
// exactly one non-empty acknowledgement is present and treats a missing or
// empty owner acknowledgement as -ETIMEDOUT; the request_lock_release and
// native_requests_lock_back cells omit, empty and answer acknowledgements
// accordingly, and the native notifier's own logical result is not observed.
// librbd's object-map update is one vector [lock.assert_locked,
// rbd.object_map_update] (librbd/object_map/UpdateRequest.cc), sent as such.
// Not covered: forced RequestLock or lock_break of a live owner,
// duplicate-owner or error responses, more than two contenders, shared locks,
// object maps with snapshots, and watch pings.
//
// Everything RBD-specific below is test-only consumer logic: the watch-notify
// payloads, the lock-owner rules, the lock and object-map class encodings,
// the BitVector decoding and the image layout. The product carries raw class
// names, inputs and outputs, raw notify payloads and acknowledgements and raw
// object bytes only. Encodings restate the pinned
// librbd/WatchNotifyTypes.{h,cc}, librbd/watcher/Types.cc,
// librbd/ImageWatcher.cc, librbd/image_watcher/NotifyLockOwner.cc,
// librbd/ExclusiveLock.cc, librbd/managed_lock/{AcquireRequest,BreakRequest,
// GetLockerRequest,ReleaseRequest}.cc, librbd/object_map/{LockRequest,
// UnlockRequest,UpdateRequest,RefreshRequest}.cc, librbd/io/ObjectRequest.cc,
// cls/lock/cls_lock_ops.h, cls/lock/cls_lock.cc, cls/rbd/cls_rbd.cc,
// cls/rbd/cls_rbd_client.cc, common/bit_vector.hpp and include/rbd/
// object_map_types.h (LGPL-2.1 references; no code copied).

const (
	// librbd watch_notify::NotifyOp.
	rbdNotifyAcquiredLock = 0
	rbdNotifyReleasedLock = 1
	rbdNotifyRequestLock  = 2
	rbdNotifyHeaderUpdate = 3
	// include/rbd/object_map_types.h.
	rbdObjectNonexistent = 0
	rbdObjectExists      = 1
	// RBD_FEATURE_LAYERING | EXCLUSIVE_LOCK | OBJECT_MAP | FAST_DIFF.
	rbdLockImageFeatures = 1 | 4 | 8 | 16
	// librbd's client_notify_timeout default: a lock owner that acknowledged
	// a RequestLock but released nothing is asked again after it.
	rbdRequestLockRetry = 10 * time.Second
	// RBD_LOCK_MODE_EXCLUSIVE as lock_get_owners reports it.
	rbdLockModeExclusive = 0
	// The Go header watch pings at least this often (its timeout is 30 s).
	rbdLockPingInterval = 5 * time.Second
)

type nativeRBDLockPlan struct {
	Pool            string            `json:"pool"`
	BaseImage       string            `json:"base_image"`
	WriteImage      string            `json:"write_image"`
	Image           string            `json:"image"`
	Order           int               `json:"order"`
	Size            uint64            `json:"size"`
	Features        uint64            `json:"features"`
	SetupWrites     []nativeRBDExtent `json:"setup_writes"`
	OwnerWrites     []nativeRBDExtent `json:"owner_writes"`
	GoWrites        []nativeRBDExtent `json:"go_writes"`
	ReacquireWrites []nativeRBDExtent `json:"reacquire_writes"`
}

type nativeRBDLockWrite struct {
	Phase     string `json:"phase"`
	Offset    uint64 `json:"offset"`
	Length    uint64 `json:"length"`
	Written   uint64 `json:"written"`
	SHA256    string `json:"sha256"`
	ElapsedNS int64  `json:"elapsed_ns"`
}

type nativeRBDLockRaw struct {
	Object string `json:"object"`
	Exists bool   `json:"exists"`
	Hex    string `json:"hex"`
}

type nativeRBDLockDiff struct {
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
	Exists bool   `json:"exists"`
}

type nativeRBDLockOwner struct {
	Mode  int    `json:"mode"`
	Owner string `json:"owner"`
}

type nativeRBDLockPhase struct {
	Phase      string                  `json:"phase"`
	IsOwner    bool                    `json:"is_owner"`
	Owners     []nativeRBDLockOwner    `json:"owners"`
	Watchers   []nativeRBDWatcher      `json:"watchers"`
	Lockers    nativeRBDWriteLockers   `json:"lockers"`
	Flags      uint64                  `json:"flags"`
	Size       uint64                  `json:"size"`
	Diff       []nativeRBDLockDiff     `json:"diff"`
	HeaderLock nativeRBDWriteClassCall `json:"header_lock"`
	MapLock    nativeRBDWriteClassCall `json:"map_lock"`
	MapRaw     nativeRBDLockRaw        `json:"map_raw"`
	WaitNS     int64                   `json:"wait_ns"`
	Writes     []nativeRBDLockWrite    `json:"writes"`
	WriteNS    int64                   `json:"write_ns"`
	GoExtents  []struct {
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
		SHA256 string `json:"sha256"`
	} `json:"go_extents"`
	CloseNS  int64                  `json:"close_ns"`
	Negative *nativeRBDLockCompound `json:"negative_compound"`
	// The lock-owner-loss takeover only: the native `osd blocklist ls` before
	// the image was opened and after the write returned.
	BlocklistBefore *[]nativeRBDLockBlock `json:"blocklist_before"`
	Blocklist       *[]nativeRBDLockBlock `json:"blocklist"`
}

// nativeRBDLockBlock is one entry of the native `osd blocklist ls`.
type nativeRBDLockBlock struct {
	Address string `json:"addr"`
	Until   string `json:"until"`
}

// nativeRBDLockCompound is the native owner's object-map update vector with
// a non-matching lock cookie (python rados: aggregate only).
type nativeRBDLockCompound struct {
	Object    string           `json:"object"`
	InputsHex []string         `json:"inputs_hex"`
	Code      int32            `json:"code"`
	MapBefore nativeRBDLockRaw `json:"map_before"`
	MapAfter  nativeRBDLockRaw `json:"map_after"`
}

type nativeRBDLockVersioned struct {
	Object  string `json:"object"`
	Exists  bool   `json:"exists"`
	Hex     string `json:"hex"`
	Version uint64 `json:"version"`
}

// nativeRBDLockSetID is the native setup's librbd-form id-object creation
// (create(exclusive) then rbd.set_id), sent twice.
type nativeRBDLockSetID struct {
	Object     string                  `json:"object"`
	ImageID    string                  `json:"image_id"`
	InputHex   string                  `json:"input_hex"`
	First      int32                   `json:"first"`
	FirstView  nativeRBDLockVersioned  `json:"first_view"`
	Second     int32                   `json:"second"`
	SecondView nativeRBDLockVersioned  `json:"second_view"`
	GetID      nativeRBDWriteClassCall `json:"get_id"`
}

type nativeRBDLockSetIDGo struct {
	Object string                  `json:"object"`
	View   nativeRBDLockVersioned  `json:"view"`
	GetID  nativeRBDWriteClassCall `json:"get_id"`
}

type nativeRBDLockCheck struct {
	Argv       []string `json:"argv"`
	ReturnCode int      `json:"returncode"`
	Stdout     string   `json:"stdout"`
	Stderr     string   `json:"stderr"`
	ElapsedNS  int64    `json:"elapsed_ns"`
}

type nativeRBDLock struct {
	Action         string `json:"action"`
	Token          string `json:"token"`
	RequestID      int64  `json:"request_id"`
	Pool           string `json:"pool"`
	PoolID         int64  `json:"pool_id"`
	Image          string `json:"image"`
	NativeGlobalID uint64 `json:"native_global_id"`
	ImageID        string `json:"image_id"`
	HeaderObject   string `json:"header_object"`
	IDObject       string `json:"id_object"`
	MapObject      string `json:"map_object"`
	Stat           struct {
		Size       uint64 `json:"size"`
		ObjectSize uint64 `json:"obj_size"`
		Objects    uint64 `json:"num_objs"`
		Order      int    `json:"order"`
		Prefix     string `json:"block_name_prefix"`
	} `json:"stat"`
	Features   uint64                    `json:"features"`
	Flags      uint64                    `json:"flags"`
	Snapshots  []json.RawMessage         `json:"snapshots"`
	Lockers    nativeRBDWriteLockers     `json:"lockers"`
	Watchers   []nativeRBDWatcher        `json:"watchers"`
	Diff       []nativeRBDLockDiff       `json:"diff"`
	ClassCalls []nativeRBDWriteClassCall `json:"class_calls"`
	MapRaw     nativeRBDLockRaw          `json:"map_raw"`
	Writes     []nativeRBDLockWrite      `json:"writes"`
	Objects    []struct {
		Index uint64              `json:"index"`
		Name  string              `json:"name"`
		Head  nativeRBDObjectView `json:"head"`
	} `json:"objects"`
	Blobs   map[string]nativeRBDBlob `json:"blobs"`
	Phases  []nativeRBDLockPhase     `json:"phases"`
	Check   *nativeRBDLockCheck      `json:"check"`
	SetID   *nativeRBDLockSetID      `json:"set_id"`
	SetIDGo *nativeRBDLockSetIDGo    `json:"set_id_go"`
	// The lock-owner-loss sequence only.
	Blocklist *[]nativeRBDLockBlock `json:"blocklist"`
	GoExtents []struct {
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
		SHA256 string `json:"sha256"`
	} `json:"go_extents"`
}

type nativeRBDLockResult struct {
	Source    string            `json:"source_commit"`
	Token     string            `json:"token"`
	RequestID int64             `json:"request_id"`
	Action    string            `json:"action"`
	Plan      nativeRBDLockPlan `json:"plan"`
	Native    *nativeRBDLock    `json:"native"`
	Process   *struct {
		Stdout, Stderr []byte
		ExitCode       int
		TimedOut       bool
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

type nativeRBDLockState struct {
	Token          string               `json:"token"`
	RequestID      int64                `json:"request_id"`
	NativeGlobalID uint64               `json:"native_global_id"`
	Phase          string               `json:"phase"`
	Phases         []nativeRBDLockPhase `json:"phases"`
}

// Test-only watch-notify encodings.

// rbdClientID is librbd's watcher::ClientId: the client's global ID and its
// header watch handle (the watch cookie), both u64 without an envelope.
type rbdClientID struct{ GID, Handle uint64 }

func (c rbdClientID) encode() []byte {
	return binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, c.GID), c.Handle)
}

// rbdNotifyMessage is NotifyMessage: ENCODE_START(7, 1), u32 notify op and
// the payload.
func rbdNotifyMessage(op uint32, payload []byte) []byte {
	return rbdEnvelopeV(7, append(binary.LittleEndian.AppendUint32(nil, op), payload...))
}

// rbdEnvelopeV is ENCODE_START(version, 1) around payload.
func rbdEnvelopeV(version uint8, payload []byte) []byte {
	return append(binary.LittleEndian.AppendUint32([]byte{version, 1}, uint32(len(payload))), payload...)
}

// rbdLockNotify is AcquiredLockPayload or ReleasedLockPayload: the ClientId.
func rbdLockNotify(op uint32, id rbdClientID) []byte { return rbdNotifyMessage(op, id.encode()) }

// rbdRequestLockNotify is RequestLockPayload: the ClientId and a bool force.
func rbdRequestLockNotify(id rbdClientID, force bool) []byte {
	flag := byte(0)
	if force {
		flag = 1
	}
	return rbdNotifyMessage(rbdNotifyRequestLock, append(id.encode(), flag))
}

// rbdResponseMessage is ResponseMessage: ENCODE_START(1, 1) and an int32.
func rbdResponseMessage(result int32) []byte {
	return rbdEnvelope(binary.LittleEndian.AppendUint32(nil, uint32(result)))
}

type rbdNotifyDecoded struct {
	Version uint8
	Op      uint32
	Client  rbdClientID
	Force   bool
	Known   bool
}

// decodeRBDNotifyMessage restates NotifyMessage::decode for the lock and
// header-update payloads (DECODE_START(1): compat 1). An empty notification
// is librbd's legacy header update. Payload fields are present from version
// 2 (ClientId) and 3 (force); other notify ops are reported as unknown.
func decodeRBDNotifyMessage(data []byte) (rbdNotifyDecoded, error) {
	if len(data) == 0 {
		return rbdNotifyDecoded{Op: rbdNotifyHeaderUpdate, Known: true}, nil
	}
	var m rbdNotifyDecoded
	d := &rbdDecoder{data: data}
	version, body := d.header(1)
	m.Version, m.Op = version, body.u32()
	switch m.Op {
	case rbdNotifyAcquiredLock, rbdNotifyReleasedLock, rbdNotifyRequestLock:
		if version >= 2 {
			m.Client = rbdClientID{GID: body.u64(), Handle: body.u64()}
		}
		if m.Op == rbdNotifyRequestLock && version >= 3 {
			switch body.u8() {
			case 0:
			case 1:
				m.Force = true
			default:
				body.err = errors.New("RequestLock force is not a bool")
			}
		}
		m.Known = true
	case rbdNotifyHeaderUpdate:
		m.Known = true
	default:
		body.data = nil
	}
	d.adopt(body)
	return m, d.done()
}

func decodeRBDResponseMessage(data []byte) (int32, error) {
	d := &rbdDecoder{data: data}
	_, body := d.header(1)
	result := int32(body.u32())
	d.adopt(body)
	return result, d.done()
}

// rbdNotifyLockOwnerResult restates NotifyLockOwner::handle_notify (pinned
// librbd/image_watcher/NotifyLockOwner.cc): an aggregate notify code other
// than 0 or -ETIMEDOUT is the result; otherwise the single non-empty
// acknowledgement is the lock owner's ResponseMessage, none gives
// -ETIMEDOUT (an empty submitted acknowledgement counts as none), two give
// -EINVAL and an undecodable one -EINVAL. A missed watcher alone, with one
// valid owner response, therefore still yields the owner's result.
func rbdNotifyLockOwnerResult(notifyResult int32, acks [][]byte) int32 {
	const etimedout, einval = -110, -22
	if notifyResult < 0 && notifyResult != etimedout {
		return notifyResult
	}
	var response []byte
	responded := false
	for _, a := range acks {
		if len(a) == 0 {
			continue
		}
		if responded {
			return einval
		}
		responded, response = true, a
	}
	if !responded {
		return etimedout
	}
	result, err := decodeRBDResponseMessage(response)
	if err != nil {
		return einval
	}
	return result
}

// rbdRequestLockNextStep restates ImageWatcher::handle_request_lock (pinned
// librbd/ImageWatcher.cc) for the requester's logical result.
func rbdRequestLockNextStep(result int32) string {
	switch {
	case result == -110:
		return "reattempt-acquire-now"
	case result == -30:
		return "peer-refused"
	case result < 0:
		return "schedule-request-lock"
	}
	return "retry-after-client-notify-timeout"
}

// Test-only lock and object-map class encodings.

// rbdLockLockInputFor is cls_lock_lock_op for the exclusive rbd_lock with
// the given cookie and tag, an empty description, zero duration and flags:
// librbd's managed lock uses "auto <handle>" and "internal" on the header,
// its object-map LockRequest an empty cookie and tag on the object map.
func rbdLockLockInputFor(cookie, tag string) []byte {
	p := append(rbdString(rbdLockName), rbdLockExclusive)
	p = append(append(append(p, rbdString(cookie)...), rbdString(tag)...), rbdString("")...)
	return rbdEnvelope(append(p, make([]byte, 9)...))
}

// rbdLockWrongCookie is the cookie of the negative object-map update: librbd
// locks the object map with an empty cookie (integration/fixture/rbd_lock.go
// sends the same native vector).
const rbdLockWrongCookie = "ceph-msgr-wrong-cookie"

// rbdLockSetIDNames are the id objects and image ids of the librbd-form
// id-object creation by native setup ("native") and by Go ("go"); neither
// names an image (integration/fixture/rbd_lock.go).
func rbdLockSetIDNames(token, who string) (object, id string) {
	prefix := map[string]string{"native": "f00d", "go": "beef"}[who]
	return "rbd_id.ceph-msgr-setid-" + who + "-" + token, prefix + token[:8]
}

// rbdLockAssertInput is cls_lock_assert_op: name, u8 type, cookie and tag.
func rbdLockAssertInput(cookie, tag string) []byte {
	p := append(rbdString(rbdLockName), rbdLockExclusive)
	return rbdEnvelope(append(append(p, rbdString(cookie)...), rbdString(tag)...))
}

// rbdObjectMapUpdateInput is cls_rbd object_map_update's input: start and
// end object numbers, the new state and a boost::optional current state
// (a u8 presence flag, then the value).
func rbdObjectMapUpdateInput(start, end uint64, state uint8, current *uint8) []byte {
	p := append(binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, start), end), state)
	if current == nil {
		return append(p, 0)
	}
	return append(p, 1, *current)
}

var rbdCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// rbdCRC32C is ceph_crc32c(0, data): the reflected Castagnoli CRC without the
// initial and final inversion.
func rbdCRC32C(data []byte) uint32 { return ^crc32.Update(^uint32(0), rbdCastagnoli, data) }

type rbdObjectMap struct {
	Size      uint64
	States    []uint8
	CRC       bool
	HeaderCRC uint32
	DataCRCs  []uint32
}

// decodeRBDObjectMap restates BitVector<2>::decode: a bufferlist-wrapped
// header (ENCODE_START(1, 1) with the u64 element count), the data bytes (four
// two-bit elements per byte, the first in the high bits) and a
// bufferlist-wrapped footer that is empty without CRCs or holds the header
// CRC, the block count and one CRC per 4 KiB data block. CRCs are verified as
// BitVector does.
func decodeRBDObjectMap(raw []byte) (rbdObjectMap, error) {
	var m rbdObjectMap
	d := &rbdDecoder{data: raw}
	headerBL := d.take(int(d.u32()))
	h := &rbdDecoder{data: headerBL}
	_, body := h.header(1)
	m.Size = body.u64()
	h.adopt(body)
	if err := h.done(); err != nil || d.err != nil {
		return m, errors.Join(err, d.err)
	}
	if m.Size > 1<<16 {
		return m, errors.New("object map exceeds its bound")
	}
	data := d.take(int((m.Size + 3) / 4))
	footer := &rbdDecoder{data: d.take(int(d.u32()))}
	if err := d.done(); err != nil {
		return m, err
	}
	for i := uint64(0); i < m.Size; i++ {
		m.States = append(m.States, data[i/4]>>((3-i%4)*2)&3)
	}
	if len(footer.data) == 0 {
		return m, nil
	}
	m.CRC, m.HeaderCRC = true, footer.u32()
	n := footer.u32()
	for i := uint32(0); i < n && i < 64 && footer.err == nil; i++ {
		m.DataCRCs = append(m.DataCRCs, footer.u32())
	}
	if err := footer.done(); err != nil {
		return m, err
	}
	if m.HeaderCRC != rbdCRC32C(headerBL) {
		return m, errors.New("object map header CRC differs")
	}
	if len(m.DataCRCs) != (len(data)+4095)/4096 {
		return m, errors.New("object map data CRC count differs")
	}
	for i, crc := range m.DataCRCs {
		if crc != rbdCRC32C(data[i*4096:min(len(data), (i+1)*4096)]) {
			return m, fmt.Errorf("object map data block %d CRC differs", i)
		}
	}
	return m, nil
}

// rbdLockPattern restates the native lock driver's token-bound data stream.
func rbdLockPattern(token, phase string, offset, length uint64) []byte {
	var data []byte
	for counter := 0; uint64(len(data)) < length; counter++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "ceph-msgr-rbd-lock:%s:%s:%d:%d", token, phase, offset, counter))
		data = append(data, sum[:]...)
	}
	return data[:length]
}

// rbdDiffObjects lists the objects a whole-object diff reports as data.
func rbdDiffObjects(extents []nativeRBDLockDiff, order int) ([]uint64, bool) {
	var objects []uint64
	for _, e := range extents {
		if !e.Exists || e.Offset%(1<<order) != 0 {
			return nil, false
		}
		for o := e.Offset >> order; o<<order < e.Offset+e.Length; o++ {
			objects = append(objects, o)
		}
	}
	return objects, true
}

func TestRBDLockTestOnlyEncodings(t *testing.T) {
	// ceph_crc32c known values from the pinned src/test/common/test_crc32c.cc.
	if rbdCRC32C([]byte("foo bar baz")) != 4119623852 || rbdCRC32C([]byte("whiz bang boom")) != 2360230088 {
		t.Fatal("ceph_crc32c restatement differs")
	}
	gid, handle := uint64(4764), uint64(0x55d48bcef190)
	id := rbdClientID{gid, handle}
	ident := hex.EncodeToString(id.encode())
	if ident != "9c12000000000000"+"90f1ce8bd4550000" {
		t.Fatal("ClientId encoding differs", ident)
	}
	for _, tc := range []struct {
		payload []byte
		want    string
		op      uint32
		force   bool
	}{
		{rbdLockNotify(rbdNotifyAcquiredLock, id), "0701" + "14000000" + "00000000" + ident, rbdNotifyAcquiredLock, false},
		{rbdLockNotify(rbdNotifyReleasedLock, id), "0701" + "14000000" + "01000000" + ident, rbdNotifyReleasedLock, false},
		{rbdRequestLockNotify(id, false), "0701" + "15000000" + "02000000" + ident + "00", rbdNotifyRequestLock, false},
		{rbdRequestLockNotify(id, true), "0701" + "15000000" + "02000000" + ident + "01", rbdNotifyRequestLock, true},
	} {
		if hex.EncodeToString(tc.payload) != tc.want {
			t.Fatalf("NotifyMessage encoding differs: %x", tc.payload)
		}
		m, err := decodeRBDNotifyMessage(tc.payload)
		if err != nil || !m.Known || m.Version != 7 || m.Op != tc.op || m.Client != id || m.Force != tc.force {
			t.Fatal("NotifyMessage decoding differs", m, err)
		}
		for cut := 1; cut < len(tc.payload); cut++ {
			if _, err := decodeRBDNotifyMessage(tc.payload[:cut]); err == nil {
				t.Fatal("truncated NotifyMessage admitted", cut)
			}
		}
		if _, err := decodeRBDNotifyMessage(append(bytes.Clone(tc.payload), 0)); err == nil {
			t.Fatal("trailing NotifyMessage byte admitted")
		}
	}
	if m, err := decodeRBDNotifyMessage(rbdHeaderUpdateNotify); err != nil || m.Op != rbdNotifyHeaderUpdate || !m.Known {
		t.Fatal("HeaderUpdate decoding differs", m, err)
	}
	if m, err := decodeRBDNotifyMessage(nil); err != nil || m.Op != rbdNotifyHeaderUpdate || m.Version != 0 {
		t.Fatal("legacy empty notification is librbd's header update", m, err)
	}
	// Version 1 lock payloads carried no ClientId; an unknown op keeps its
	// number; compat 2 is refused like DECODE_START(1).
	if m, err := decodeRBDNotifyMessage(rbdEnvelopeV(1, []byte{0, 0, 0, 0})); err != nil || m.Client != (rbdClientID{}) || m.Op != rbdNotifyAcquiredLock {
		t.Fatal("version 1 AcquiredLock decoding differs", m, err)
	}
	if m, err := decodeRBDNotifyMessage(rbdNotifyMessage(20, []byte{9, 9})); err != nil || m.Known || m.Op != 20 {
		t.Fatal("unknown notify op decoding differs", m, err)
	}
	if _, err := decodeRBDNotifyMessage([]byte{7, 2, 4, 0, 0, 0, 0, 0, 0, 0}); err == nil {
		t.Fatal("NotifyMessage with compat 2 admitted")
	}
	if _, err := decodeRBDNotifyMessage(append(rbdNotifyMessage(rbdNotifyRequestLock, id.encode()), 2)); err == nil {
		t.Fatal("non-bool force admitted")
	}
	if !bytes.Equal(rbdResponseMessage(0), rbdResponseAck) || hex.EncodeToString(rbdResponseMessage(-30)) != "010104000000e2ffffff" {
		t.Fatal("ResponseMessage encoding differs")
	}
	if r, err := decodeRBDResponseMessage(rbdResponseMessage(-16)); err != nil || r != -16 {
		t.Fatal("ResponseMessage decoding differs", r, err)
	}
	if _, err := decodeRBDResponseMessage(rbdResponseAck[:9]); err == nil {
		t.Fatal("truncated ResponseMessage admitted")
	}
	name := "08000000" + hex.EncodeToString([]byte(rbdLockName))
	if got := hex.EncodeToString(rbdLockLockInputFor("", "")); got != "0101"+"22000000"+name+"01"+"00000000"+"00000000"+"00000000"+"0000000000000000"+"00" {
		t.Fatal("object-map cls_lock_lock_op encoding differs", got)
	}
	if !bytes.Equal(rbdLockLockInputFor("auto 38", rbdLockTag), rbdLockLockInput("auto 38")) {
		t.Fatal("managed-lock cls_lock_lock_op differs from the write acceptance's")
	}
	if got := hex.EncodeToString(rbdLockAssertInput("", "")); got != "0101"+"15000000"+name+"01"+"00000000"+"00000000" {
		t.Fatal("cls_lock_assert_op encoding differs", got)
	}
	exists := uint8(rbdObjectExists)
	if got := hex.EncodeToString(rbdObjectMapUpdateInput(2, 3, rbdObjectExists, nil)); got != "0200000000000000"+"0300000000000000"+"01"+"00" {
		t.Fatal("object_map_update input differs", got)
	}
	if got := hex.EncodeToString(rbdObjectMapUpdateInput(2, 3, rbdObjectNonexistent, &exists)); got != "0200000000000000"+"0300000000000000"+"00"+"0101" {
		t.Fatal("object_map_update input with a current state differs", got)
	}
	// BitVector<2> of five objects [1 1 1 0 0] with and without CRCs.
	headerBL := rbdEnvelope(rbdLE64(5))
	data := []byte{0x54, 0x00}
	footer := binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, rbdCRC32C(headerBL)), 1), rbdCRC32C(data))
	raw := append(append(append(binary.LittleEndian.AppendUint32(nil, uint32(len(headerBL))), headerBL...), data...), append(binary.LittleEndian.AppendUint32(nil, uint32(len(footer))), footer...)...)
	m, err := decodeRBDObjectMap(raw)
	if err != nil || m.Size != 5 || !reflect.DeepEqual(m.States, []uint8{1, 1, 1, 0, 0}) || !m.CRC || len(m.DataCRCs) != 1 {
		t.Fatal("object map decoding differs", m, err)
	}
	loaded := append(append(append(binary.LittleEndian.AppendUint32(nil, uint32(len(headerBL))), headerBL...), data...), 0, 0, 0, 0)
	if m, err := decodeRBDObjectMap(loaded); err != nil || m.CRC || !reflect.DeepEqual(m.States, []uint8{1, 1, 1, 0, 0}) {
		t.Fatal("CRC-less object map decoding differs", m, err)
	}
	for cut := 0; cut < len(raw); cut++ {
		if _, err := decodeRBDObjectMap(raw[:cut]); err == nil {
			t.Fatal("truncated object map admitted", cut)
		}
	}
	for _, i := range []int{6, 18, 19, len(raw) - 1} {
		damaged := bytes.Clone(raw)
		damaged[i] ^= 0x40
		if _, err := decodeRBDObjectMap(damaged); err == nil {
			t.Fatal("object map with a damaged byte admitted", i)
		}
	}
	if _, err := decodeRBDObjectMap(append(bytes.Clone(raw), 0)); err == nil {
		t.Fatal("trailing object map byte admitted")
	}
	if objects, ok := rbdDiffObjects([]nativeRBDLockDiff{{0, 128 << 10, true}, {192 << 10, 64 << 10, true}}, 16); !ok || !reflect.DeepEqual(objects, []uint64{0, 1, 3}) {
		t.Fatal("whole-object diff mapping differs", objects)
	}
	if _, ok := rbdDiffObjects([]nativeRBDLockDiff{{0, 64 << 10, false}}, 16); ok {
		t.Fatal("hole extent admitted in a diff from the beginning of time")
	}
}

// TestRBDLockAckDispositionClassification checks the test-only restatements
// of NotifyLockOwner::handle_notify and ImageWatcher::handle_request_lock and
// the responder's acknowledgement dispositions with synthetic inputs. It is
// a source restatement, not live lock-fault evidence.
func TestRBDLockAckDispositionClassification(t *testing.T) {
	ok, refuse := rbdResponseMessage(0), rbdResponseMessage(-30)
	for _, tc := range []struct {
		name   string
		notify int32
		acks   [][]byte
		want   int32
		step   string
	}{
		{"owner ACK omitted, others answered empty, notify timed out", -110, [][]byte{{}}, -110, "reattempt-acquire-now"},
		{"owner ACK submitted empty, notify completed", 0, [][]byte{{}, {}}, -110, "reattempt-acquire-now"},
		{"owner response with a missed non-owner watch", -110, [][]byte{ok, {}}, 0, "retry-after-client-notify-timeout"},
		{"owner response, all watches answered", 0, [][]byte{ok, {}}, 0, "retry-after-client-notify-timeout"},
		{"owner refuses", 0, [][]byte{refuse, {}}, -30, "peer-refused"},
		{"two non-empty responses", 0, [][]byte{ok, ok}, -22, "schedule-request-lock"},
		{"undecodable owner response", 0, [][]byte{{1, 2}, {}}, -22, "schedule-request-lock"},
		{"notify failure other than timeout beats a response", -5, [][]byte{ok}, -5, "schedule-request-lock"},
	} {
		got := rbdNotifyLockOwnerResult(tc.notify, tc.acks)
		if got != tc.want || rbdRequestLockNextStep(got) != tc.step {
			t.Errorf("%s: result %d next %q, want %d %q", tc.name, got, rbdRequestLockNextStep(got), tc.want, tc.step)
		}
	}
	failed := errors.New("submission failed")
	for _, tc := range []struct {
		omitted bool
		ack     []byte
		err     error
		want    string
	}{
		{true, nil, nil, rbdAckOmitted}, {true, ok, nil, rbdAckOmitted},
		{false, nil, nil, rbdAckSubmittedEmpty}, {false, ok, nil, rbdAckSubmittedResponse},
		{false, ok, failed, rbdAckSubmissionFailed}, {false, nil, failed, rbdAckSubmissionFailed},
	} {
		if got := rbdAckDispositionOf(tc.omitted, tc.ack, tc.err); got != tc.want {
			t.Errorf("disposition of omitted=%v ack=%x err=%v is %q, want %q", tc.omitted, tc.ack, tc.err, got, tc.want)
		}
	}
	r := &rbdLockResponder{}
	r.inject("owner-request", "omit", "empty")
	r.inject("own-request", "omit")
	var got []string
	for i := 0; i < 4; i++ {
		got = append(got, r.nextPolicy("owner-request"))
	}
	if !slices.Equal(got, []string{"omit", "empty", "default", "default"}) || r.nextPolicy("own-request") != "omit" || r.scriptRemaining("own-request") != 0 || r.nextPolicy("other") != "default" {
		t.Fatal("responder script order differs", got)
	}
}

type rbdLockNotification struct {
	Index            int
	AfterMS          float64
	NotifyID         uint64
	NotifierGlobalID uint64
	Cookie           uint64
	PayloadHex       string
	Version          uint8
	Op               uint32
	Client           rbdClientID
	Force            bool
	Own              bool
	AnsweredAsOwner  bool
	Unexpected       bool
	// Role is the Go watch's lock role when the notification was handled:
	// "owner" while Go holds the lock, otherwise "non-owner".
	Role string
	// Injected names the scripted ACK policy applied ("omit" or "empty"),
	// empty for the default librbd-form answer.
	Injected string `json:",omitempty"`
	// AckDisposition distinguishes an omitted acknowledgement from a
	// submitted empty one (AckHex is empty for both), a submitted
	// ResponseMessage, and a failed submission.
	AckDisposition string
	AckHex         string
	AckError       string `json:",omitempty"`
	DecodeError    string `json:",omitempty"`
	RawFrontHex    string
	RawDataHex     string
}

// rbdLockResponder answers the Go header watch's notifications as librbd's
// ImageWatcher would (handle_payload): AcquiredLock and ReleasedLock with an
// empty acknowledgement; RequestLock with ResponseMessage(0) while Go owns
// the lock (its automatic-policy answer, after which Go releases) and an
// empty acknowledgement otherwise or for its own request; HeaderUpdate with
// ResponseMessage(0). It pings the watch while idle.
//
// A script injects deviations for the next notifications of one kind:
// "owner-request" is a RequestLock from another client while Go owns the
// lock, "own-request" is Go's own RequestLock reaching its watch. A policy is
// "omit" (no acknowledgement is submitted), "empty" (an empty one is) or
// "default".
//
// A notification is recorded only after its acknowledgement returned, which
// can be after the notifier's notify completed (rbdWatchLedger). A verdict
// on the notifications of a native action that returned therefore settles
// on the notify IDs received since its mark first (settleSince).
type rbdLockResponder struct {
	mu         sync.Mutex
	events     []rbdLockNotification
	ledger     rbdWatchLedger
	changed    chan struct{}
	owning     bool
	failure    error
	pings      int
	pingErrors []string
	script     map[string][]string
}

const (
	rbdAckOmitted           = "omitted"
	rbdAckSubmittedEmpty    = "submitted-empty"
	rbdAckSubmittedResponse = "submitted-response"
	rbdAckSubmissionFailed  = "submission-failed"
)

// rbdAckDispositionOf classifies one acknowledgement decision.
func rbdAckDispositionOf(omitted bool, ack []byte, submitErr error) string {
	switch {
	case omitted:
		return rbdAckOmitted
	case submitErr != nil:
		return rbdAckSubmissionFailed
	case len(ack) == 0:
		return rbdAckSubmittedEmpty
	}
	return rbdAckSubmittedResponse
}

func (r *rbdLockResponder) inject(kind string, policies ...string) {
	r.mu.Lock()
	if r.script == nil {
		r.script = map[string][]string{}
	}
	r.script[kind] = append(r.script[kind], policies...)
	r.mu.Unlock()
}

func (r *rbdLockResponder) nextPolicy(kind string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if q := r.script[kind]; len(q) > 0 {
		r.script[kind] = q[1:]
		return q[0]
	}
	return "default"
}

func (r *rbdLockResponder) scriptRemaining(kind string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.script[kind])
}

func (r *rbdLockResponder) setOwning(owning bool) {
	r.mu.Lock()
	r.owning = owning
	r.mu.Unlock()
}

func (r *rbdLockResponder) fail(err error) {
	r.mu.Lock()
	if r.failure == nil {
		r.failure = err
	}
	r.mu.Unlock()
}

// snapshot returns the notifications recorded so far. A verdict after a
// native action uses settleSince instead.
func (r *rbdLockResponder) snapshot() ([]rbdLockNotification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events), r.failure
}

// mark is the number of notifications received so far, recorded or not.
func (r *rbdLockResponder) mark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ledger.mark()
}

// settleSince waits, bounded by rbdNotifySettleTimeout, until the exact
// notifications received since mark are recorded and nothing else is in
// flight. It returns every recorded notification and those received since
// mark, in receipt order.
func (r *rbdLockResponder) settleSince(ctx context.Context, mark int) (all, since []rbdLockNotification, err error) {
	settleCtx, cancel := context.WithTimeout(ctx, rbdNotifySettleTimeout)
	defer cancel()
	r.mu.Lock()
	ids := r.ledger.since(mark)
	r.mu.Unlock()
	all, err = settleRBDWatch(settleCtx, &r.mu, &r.ledger, func() ([]rbdLockNotification, <-chan struct{}, error) {
		return slices.Clone(r.events), r.changed, r.failure
	}, ids)
	if err != nil {
		return all, nil, err
	}
	// One handler at a time: records are in receipt order.
	for _, n := range all {
		if slices.Contains(ids, n.NotifyID) {
			since = append(since, n)
		}
	}
	if len(since) != len(ids) {
		return all, since, fmt.Errorf("notify IDs %v received since mark %d were recorded as %d notifications", ids, mark, len(since))
	}
	return all, since, nil
}

// begin opens the record of one received notification: it is in flight
// until finish records it.
func (r *rbdLockResponder) begin(started time.Time, event cephmsgr.OSDWatchEvent) rbdLockNotification {
	r.mu.Lock()
	r.ledger.receive(event.NotifyID)
	r.mu.Unlock()
	return rbdLockNotification{AfterMS: float64(time.Since(started).Microseconds()) / 1000, NotifyID: event.NotifyID, NotifierGlobalID: event.NotifierGlobalID, Cookie: event.Cookie,
		PayloadHex: hex.EncodeToString(event.Payload), RawFrontHex: hex.EncodeToString(event.RawFront), RawDataHex: hex.EncodeToString(event.RawData)}
}

// finish records a received notification with its acknowledgement.
func (r *rbdLockResponder) finish(n rbdLockNotification) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n.Index = len(r.events)
	r.events = append(r.events, n)
	r.ledger.record(n.NotifyID)
	if r.changed == nil {
		r.changed = make(chan struct{})
	}
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *rbdLockResponder) handle(ctx context.Context, w *cephmsgr.OSDWatch, epoch uint32, self rbdClientID, started time.Time, event cephmsgr.OSDWatchEvent) {
	n := r.begin(started, event)
	defer func() { r.finish(n) }()
	if event.Opcode != cephmsgr.OSDWatchNotification || event.Cookie != w.Cookie() {
		n.Unexpected = true
		r.fail(fmt.Errorf("unexpected header watch event opcode %d cookie %d", event.Opcode, event.Cookie))
		return
	}
	m, err := decodeRBDNotifyMessage(event.Payload)
	if err != nil {
		// librbd logs an undecodable notification and does not acknowledge it.
		n.DecodeError, n.Unexpected = err.Error(), true
		r.fail(fmt.Errorf("undecodable header notification: %w", err))
		return
	}
	n.Version, n.Op, n.Client, n.Force = m.Version, m.Op, m.Client, m.Force
	n.Own = m.Client == self
	r.mu.Lock()
	owning := r.owning
	r.mu.Unlock()
	n.Role = "non-owner"
	if owning {
		n.Role = "owner"
	}
	var ack []byte
	kind := ""
	switch {
	case !m.Known:
		n.Unexpected = true
		if owning {
			ack = rbdResponseMessage(-95) // UnknownPayload: -EOPNOTSUPP from a lock owner
		}
	case m.Op == rbdNotifyRequestLock && !n.Own && owning:
		ack, kind = rbdResponseMessage(0), "owner-request"
	case m.Op == rbdNotifyRequestLock && n.Own:
		kind = "own-request"
	case m.Op == rbdNotifyHeaderUpdate:
		ack, n.Unexpected = rbdResponseMessage(0), true
	}
	omitted := false
	if kind != "" {
		switch policy := r.nextPolicy(kind); policy {
		case "omit":
			omitted, ack, n.Injected = true, nil, policy
		case "empty":
			ack, n.Injected = nil, policy
		}
	}
	n.AnsweredAsOwner = kind == "owner-request" && !omitted && len(ack) != 0
	n.AckHex = hex.EncodeToString(ack)
	var submitErr error
	if !omitted {
		_, submitErr = w.Acknowledge(ctx, epoch, event, ack)
	}
	n.AckDisposition = rbdAckDispositionOf(omitted, ack, submitErr)
	if submitErr != nil {
		n.AckError = submitErr.Error()
		r.fail(fmt.Errorf("acknowledge header notification %d: %w", event.NotifyID, submitErr))
	}
	if n.Unexpected {
		r.fail(fmt.Errorf("unexpected header notification op %d from client.%d", m.Op, event.NotifierGlobalID))
	}
}

// settleRBDLockCloseCheck settles the Go header watch's notifications
// received since mark, once the native close and the `rbd object-map check`
// returned, and judges them: the native owner's ReleasedLock, then the
// check's own client acquiring and releasing the lock, each acknowledged
// empty without error.
func settleRBDLockCloseCheck(ctx context.Context, r *rbdLockResponder, mark int, nativeOwner rbdClientID, gid, nativeGID uint64) ([]rbdLockNotification, error) {
	_, after, err := r.settleSince(ctx, mark)
	if err != nil {
		return after, fmt.Errorf("header watch responder: %w", err)
	}
	if len(after) != 3 || after[0].Op != rbdNotifyReleasedLock || after[0].Client != nativeOwner || after[1].Op != rbdNotifyAcquiredLock || after[2].Op != rbdNotifyReleasedLock ||
		after[1].Client != after[2].Client || after[1].Client.GID == gid || after[1].Client.GID == nativeGID || after[1].NotifierGlobalID != after[1].Client.GID ||
		slices.ContainsFunc(after, func(n rbdLockNotification) bool {
			return n.AckHex != "" || n.AckError != "" || n.AckDisposition != rbdAckSubmittedEmpty || n.Unexpected
		}) {
		return after, fmt.Errorf("notifications of the native close and the object-map check differ: %+v", after)
	}
	return after, nil
}

// TestRBDLockResponderSettlement checks the close-and-check verdict against
// a Go watcher that records acknowledgements only after the native actions
// returned: the verdict waits for the exact notify IDs received since its
// mark, sees an acknowledgement error recorded late, refuses an extra
// notification still in flight, and fails within its bound on a
// notification that never settles. A snapshot taken at the same moment
// misses the late records.
func TestRBDLockResponderSettlement(t *testing.T) {
	const gid, nativeGID, checkGID = 4100, 4200, 4300
	owner, check := rbdClientID{GID: nativeGID, Handle: 7}, rbdClientID{GID: checkGID, Handle: 9}
	type step struct {
		op       uint32
		client   rbdClientID
		late     bool // recorded only after the native actions returned
		never    bool // received but never recorded
		ackError string
	}
	closeCheck := func() []step {
		return []step{{op: rbdNotifyReleasedLock, client: owner}, {op: rbdNotifyAcquiredLock, client: check}, {op: rbdNotifyReleasedLock, client: check}}
	}
	late := func(steps []step, from int) []step {
		for i := from; i < len(steps); i++ {
			steps[i].late = true
		}
		return steps
	}
	for _, tc := range []struct {
		name  string
		steps []step
		ok    bool
	}{
		{"recorded before return", closeCheck(), true},
		{"check notifications recorded after return", late(closeCheck(), 1), true},
		{"late acknowledgement error", func() []step { s := late(closeCheck(), 1); s[2].ackError = "acknowledge: connection reset"; return s }(), false},
		{"extra notification in flight", late(append(closeCheck(), step{op: rbdNotifyAcquiredLock, client: check}), 1), false},
		{"release never recorded", func() []step { s := closeCheck(); s[2].never = true; return s }(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &rbdLockResponder{changed: make(chan struct{})}
			started := time.Now()
			// A notification of an earlier phase, recorded before the mark.
			r.finish(r.begin(started, cephmsgr.OSDWatchEvent{Opcode: cephmsgr.OSDWatchNotification, NotifyID: 1, NotifierGlobalID: nativeGID}))
			mark := r.mark()
			var later []rbdLockNotification
			for i, s := range tc.steps {
				n := r.begin(started, cephmsgr.OSDWatchEvent{Opcode: cephmsgr.OSDWatchNotification, NotifyID: uint64(20 + i), NotifierGlobalID: s.client.GID})
				n.Op, n.Client, n.Role, n.AckDisposition, n.AckError = s.op, s.client, "non-owner", rbdAckSubmittedEmpty, s.ackError
				if s.ackError != "" {
					n.AckDisposition = rbdAckSubmissionFailed
				}
				switch {
				case s.never:
				case s.late:
					later = append(later, n)
				default:
					r.finish(n)
				}
			}
			// The native actions have returned here.
			if events, _ := r.snapshot(); len(later) != 0 && len(events)-1 == len(tc.steps) {
				t.Fatal("a snapshot taken on return already holds the late records")
			}
			go func() {
				time.Sleep(50 * time.Millisecond)
				for _, n := range later {
					r.finish(n)
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			after, err := settleRBDLockCloseCheck(ctx, r, mark, owner, gid, nativeGID)
			if tc.ok && (err != nil || len(after) != 3) {
				t.Fatal("settled close and check refused", err, after)
			}
			if !tc.ok && err == nil {
				t.Fatalf("close and check verdict admitted %+v", after)
			}
		})
	}
}

// rbdBlocklistView is the MON's OSDMap blocklist (osd dump) at one epoch.
type rbdBlocklistView struct {
	Label   string
	Epoch   uint32
	Entries []string
}

type rbdLockGoNotify struct {
	Label            string
	PayloadHex       string
	Cookie, NotifyID uint64
	ReplyDataHex     string
	Opcode           uint8
	CompletionID     uint64
	ReturnCode       int32
	Replies          []rbdNotifyReplyEvidence
	Missed           []cephmsgr.OSDNotifyIdentity
	RawFrontHex      string
	RawDataHex       string
	CompletedAfterMS float64
}

type rbdLockObjectMapEvidence struct {
	Label  string
	RawHex string
	CRC    bool
	States []int // one entry per object (a []uint8 would marshal as base64)
}

type rbdLockStepEvidence struct {
	Label string
	Value any
}

type rbdLockTestEvidence struct {
	Token, Pool           string
	PoolID                int64
	GoIdentity            string
	GoGlobalID            uint64
	GoWatchCookie         uint64
	GoCookie              string
	Image, ImageID        string
	NativeGlobalID        uint64
	NativeHandle          uint64
	Requests              []rbdWriteRequestEvidence
	ClassOutputs          map[string]string
	LockInfo              map[string]string
	ObjectMaps            []rbdLockObjectMapEvidence
	GoNotifies            []*rbdLockGoNotify
	Notifications         []rbdLockNotification
	Pings                 int
	PingErrors            []string
	Steps                 []rbdLockStepEvidence
	NativeActions         []rbdNativeActionEvidence
	LockState             *nativeRBDLockState
	Check                 *nativeRBDLockCheck
	CompoundObjectMapCall string
	NegativeCompound      map[string]any
	SetIDCompound         map[string]any
	Timings               map[string]string
	ExpectedHeadSHA       string
}

// waitRBDLockState polls the lock driver's published state until it holds
// the named phase, or the control action ended.
func waitRBDLockState(ctx context.Context, path, phase string, finished <-chan struct{}, finishedErr *error) (nativeRBDLockState, nativeRBDLockPhase, error) {
	read := func() (nativeRBDLockState, nativeRBDLockPhase, bool) {
		var state nativeRBDLockState
		data, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(data, &state) != nil {
			return state, nativeRBDLockPhase{}, false
		}
		i := slices.IndexFunc(state.Phases, func(p nativeRBDLockPhase) bool { return p.Phase == phase })
		if i < 0 {
			return state, nativeRBDLockPhase{}, false
		}
		return state, state.Phases[i], true
	}
	for {
		if state, p, ok := read(); ok {
			return state, p, nil
		}
		select {
		case <-finished:
			if state, p, ok := read(); ok {
				return state, p, nil
			}
			return nativeRBDLockState{}, nativeRBDLockPhase{}, fmt.Errorf("native RBD lock action ended before %s: %v", phase, *finishedErr)
		case <-ctx.Done():
			return nativeRBDLockState{}, nativeRBDLockPhase{}, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

//scenario:covers RBD underlying I/O
//fixture:isolated creates an image and a Go set_id object in the fixture's RBD pool; leaves both, only lock/watch released
func TestCephRBDExclusiveLockIntegration(t *testing.T) {
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if os.Getenv("CEPH_MSGR_TEST_RBD") != "1" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" || dir == "" {
		t.Skip("requires the opt-in disposable RBD fixture (CEPH_MSGR_TEST_RBD=1)")
	}
	var oracle nativeRBDOracle
	if err := readMDSFreshJSON(filepath.Join(dir, "rbd-base-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}
	token, identity := oracle.Token, os.Getenv("CEPH_MSGR_RBD_BASE_IDENTITY")
	if oracle.Source != mdsFreshSource || len(token) != 32 || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.Plan.Pool != "ceph-msgr-rbd-"+token || oracle.Pool.Name != oracle.Plan.Pool ||
		oracle.Pool.Flags&1 != 0 || identity != "client.rbd-base-"+token || oracle.ClientIdentity != identity || oracle.Caps["mon"] != "profile rbd" || oracle.Caps["osd"] != "profile rbd pool="+oracle.Plan.Pool {
		t.Fatal("native RBD oracle scope differs", oracle.Source, oracle.Pool, identity)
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
	if options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		t.Fatal(err)
	}
	clear(encoded)
	options.Identity, options.EnableOSD = identity, true
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	started := time.Now()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("authenticate the RBD-profile Go client", err)
	}
	defer c.Close()
	if c.Snapshot().OSDTicket.Expires.IsZero() {
		t.Fatal("OSD service ticket missing")
	}
	gid := c.Snapshot().GlobalID
	evidence := rbdLockTestEvidence{Token: token, Pool: oracle.Plan.Pool, PoolID: oracle.Pool.ID, GoIdentity: identity, GoGlobalID: gid, ClassOutputs: map[string]string{},
		LockInfo: map[string]string{}, Timings: map[string]string{}}
	var responder *rbdLockResponder
	defer func() {
		if responder != nil {
			evidence.Notifications, _ = responder.snapshot()
			responder.mu.Lock()
			evidence.Pings, evidence.PingErrors = responder.pings, slices.Clone(responder.pingErrors)
			responder.mu.Unlock()
		}
		evidence.Timings["total"] = time.Since(started).String()
		data, err := json.Marshal(evidence)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "rbd-lock-results.json"), data)
		}
		if err != nil {
			t.Error("RBD lock evidence", err)
		}
	}()
	step := func(label string, value any) {
		evidence.Steps = append(evidence.Steps, rbdLockStepEvidence{Label: label, Value: value})
	}

	// Native control: one closed action at a time, each journaled by the
	// fixture and answered with its own receipt.
	var plan nativeRBDLockPlan
	readNative := func(t *testing.T, action string) nativeRBDLockResult {
		t.Helper()
		var result nativeRBDLockResult
		if err := readMDSFreshJSON(filepath.Join(dir, "rbd-lock-"+action+".json"), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	native := func(t *testing.T, action string) nativeRBDLockResult {
		t.Helper()
		if err := os.Remove(filepath.Join(dir, "rbd-lock-"+action+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if err := testcluster.RequestControl(ctx, dir, "rbd-lock", "rbd-lock-completed", token, action); err != nil {
			t.Fatal("native RBD lock", action, err)
		}
		return readNative(t, action)
	}
	checkNative := func(t *testing.T, action string, result nativeRBDLockResult) *nativeRBDLock {
		t.Helper()
		n := result.Native
		if result.Source != mdsFreshSource || result.Token != token || result.Action != action || !result.Complete || result.Error != "" || result.Mutation == nil ||
			result.Mutation.Kind != "native-lock-"+action || result.Mutation.State != "applied" || result.Mutation.ReadOnly != (action == "observe-released") ||
			result.Mutation.RequestID != result.RequestID || result.Process == nil || result.Process.ExitCode != 0 || result.Process.TimedOut || n == nil ||
			n.Action != action || n.RequestID != result.RequestID || n.NativeGlobalID == 0 || n.NativeGlobalID == gid || n.PoolID != oracle.Pool.ID ||
			(plan.Image != "" && !reflect.DeepEqual(result.Plan, plan)) {
			t.Fatal("native RBD lock receipt differs", action, result.Error)
		}
		// librbd logs failed lock, object-map and notify steps at error level.
		if len(result.Process.Stderr) != 0 {
			t.Fatalf("native RBD lock %s logged errors: %q", action, result.Process.Stderr)
		}
		evidence.NativeActions = append(evidence.NativeActions, rbdNativeActionEvidence{Action: action, RequestID: result.RequestID, NativeGlobalID: n.NativeGlobalID, ElapsedMS: result.ElapsedMS, StderrBytes: len(result.Process.Stderr)})
		return n
	}
	setupResult := native(t, "setup")
	plan = setupResult.Plan
	setup := checkNative(t, "setup", setupResult)
	k := uint64(1) << 10
	if plan.Pool != oracle.Plan.Pool || plan.BaseImage != oracle.Plan.Image || plan.WriteImage != "ceph-msgr-write-"+token || plan.Image != "ceph-msgr-lock-"+token ||
		plan.Order != 16 || plan.Size != 320*k || plan.Features != rbdLockImageFeatures ||
		!reflect.DeepEqual(plan.SetupWrites, []nativeRBDExtent{{0, 64 * k}}) || !reflect.DeepEqual(plan.OwnerWrites, []nativeRBDExtent{{64 * k, 16 * k}}) ||
		!reflect.DeepEqual(plan.GoWrites, []nativeRBDExtent{{136 * k, 8 * k}}) || !reflect.DeepEqual(plan.ReacquireWrites, []nativeRBDExtent{{200 * k, 8 * k}}) {
		t.Fatal("RBD lock plan differs", plan)
	}
	order := plan.Order
	objectSize := uint64(1) << order
	objectCount := plan.Size >> order
	// The expected head image grows with every writer.
	expectedHead := make([]byte, plan.Size)
	apply := func(phase string, extents []nativeRBDExtent) {
		for _, e := range extents {
			copy(expectedHead[e.Offset:], rbdLockPattern(token, phase, e.Offset, e.Length))
		}
	}
	checkWrites := func(t *testing.T, label string, writes []nativeRBDLockWrite, phase string, extents []nativeRBDExtent) {
		t.Helper()
		if len(writes) != len(extents) {
			t.Fatal("native writes differ from the plan", label)
		}
		for i, w := range writes {
			sum := sha256.Sum256(rbdLockPattern(token, phase, w.Offset, w.Length))
			if w.Phase != phase || w.Offset != extents[i].Offset || w.Length != extents[i].Length || w.Written != w.Length || w.SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatal("test-only RBD lock pattern differs from the native driver", label, w)
			}
		}
	}
	checkWrites(t, "setup", setup.Writes, "setup", plan.SetupWrites)
	apply("setup", plan.SetupWrites)
	diffObjects := func(t *testing.T, label string, extents []nativeRBDLockDiff, want ...uint64) {
		t.Helper()
		got, ok := rbdDiffObjects(extents, order)
		if !ok || !slices.Equal(got, want) {
			t.Fatalf("%s: native fast-diff objects %v, want %v (%+v)", label, got, want, extents)
		}
	}
	if setup.Stat.Size != plan.Size || setup.Stat.Objects != objectCount || setup.Features != plan.Features || setup.Flags != 0 || len(setup.Snapshots) != 0 ||
		!setup.Lockers.Empty || len(setup.Watchers) != 0 {
		t.Fatal("native RBD lock image setup differs", setup.Stat, setup.Features, setup.Flags, setup.Lockers)
	}
	diffObjects(t, "setup", setup.Diff, 0)
	views := func(t *testing.T, n *nativeRBDLock) map[string][]byte {
		t.Helper()
		result := map[string][]byte{}
		for key, blob := range n.Blobs {
			result[key] = readRBDBlob(t, dir, blob)
		}
		if len(result) != 2 || uint64(len(result["image_head"])) != plan.Size {
			t.Fatal("native RBD lock binary views missing", n.Action)
		}
		return result
	}
	if !bytes.Equal(views(t, setup)["image_head"], expectedHead) {
		t.Fatal("native librbd setup read differs from the test-only pattern")
	}
	evidence.Image = plan.Image

	addresses := osdDumpAddresses(t, ctx, c)
	connections := map[int32]*cephmsgr.OSDConnection{}
	defer func() {
		for _, o := range connections {
			o.Close()
		}
	}()
	route := func(t *testing.T, object string) (rbdRoute, *cephmsgr.OSDConnection) {
		t.Helper()
		p, err := recoveryObjectPlacement(ctx, c, plan.Pool, object)
		if err != nil {
			t.Fatal(err)
		}
		r := rbdRoute{Object: object, Pool: p.PoolID, Hash: p.Hash, Epoch: p.Epoch, RawPGID: p.RawPGID, PGID: p.PGID, Primary: p.Primary, Address: addresses[p.Primary]}
		if r.Pool != oracle.Pool.ID || r.Primary < 0 || r.Address == "" || p.Acting[0] != p.Primary {
			t.Fatal("caller-side RBD object placement differs", r)
		}
		if connections[r.Primary] == nil {
			o, err := cephmsgr.OpenOSD(ctx, c, cephmsgr.OSDTarget{ID: r.Primary, Address: r.Address})
			if err != nil {
				t.Fatal("explicit OSD connection", err)
			}
			connections[r.Primary] = o
		}
		return r, connections[r.Primary]
	}
	request := func(r rbdRoute, ops ...cephmsgr.OSDOperation) cephmsgr.OSDRequest {
		return cephmsgr.OSDRequest{MapEpoch: r.Epoch, Object: cephmsgr.OSDObject{Pool: r.Pool, Name: r.Object, Hash: r.Hash}, Operations: ops}
	}
	var recordMu sync.Mutex
	record := func(label string, r rbdRoute, req cephmsgr.OSDRequest, reply cephmsgr.OSDReply, err error) {
		e := rbdWriteRequestEvidence{Label: label, Route: r, Submission: reply.Submission, Transaction: reply.Transaction, GlobalID: reply.GlobalID,
			MapEpoch: reply.MapEpoch, PG: reply.PG, Code: reply.Code, Flags: reply.Flags, UserVersion: reply.UserVersion, LegacyVersion: reply.LegacyVersion, ReplayVersion: reply.ReplayVersion}
		if req.ModificationTime != (cephmsgr.OSDTime{}) {
			mtime := req.ModificationTime
			e.ModificationTime = &mtime
		}
		for _, op := range req.Operations {
			sum := sha256.Sum256(op.Data)
			in := rbdOperationInputEvidence{Code: uint16(op.Code), Flags: uint32(op.Flags), Offset: op.Offset, Length: op.Length, DataLength: len(op.Data), DataSHA256: hex.EncodeToString(sum[:]),
				Class: op.Class.Class, Method: op.Class.Method, Mode: uint8(op.Class.Mode)}
			if len(op.Data) <= 512 {
				in.DataHex = hex.EncodeToString(op.Data)
			}
			if op.Code == cephmsgr.OSDSetAllocHint {
				hint := op.AllocHint
				in.AllocHint = &hint
			}
			e.Inputs = append(e.Inputs, in)
		}
		for _, op := range reply.Operations {
			sum := sha256.Sum256(op.Data)
			o := rbdOperationEvidence{Code: uint16(op.Code), Result: op.Result, Length: op.Length, DataLength: len(op.Data), DataSHA256: hex.EncodeToString(sum[:]), Watchers: op.Watchers}
			if len(op.Data) <= 512 {
				o.DataHex = hex.EncodeToString(op.Data)
			}
			if op.Code == cephmsgr.OSDCall {
				o.ClassOutput = op.Class.OutputLength
			}
			e.Operations = append(e.Operations, o)
		}
		if err != nil {
			e.Error = err.Error()
		}
		recordMu.Lock()
		evidence.Requests = append(evidence.Requests, e)
		recordMu.Unlock()
	}
	checkReply := func(t *testing.T, r rbdRoute, reply cephmsgr.OSDReply, code int32, mutation bool) {
		t.Helper()
		if reply.Code != code || reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.GlobalID != gid || reply.Submission.MapEpoch != r.Epoch ||
			reply.Object != r.Object || reply.PG.Pool != uint64(r.Pool) || reply.PG.Seed != r.Hash || reply.MapEpoch < r.Epoch || reply.RetryAttempt != 0 ||
			mutation && code == 0 && (reply.Flags&cephmsgr.OSDReplyOnDisk == 0 || reply.UserVersion == 0) {
			t.Fatalf("OSD reply identity differs: code=%d tid=%d gid=%d pg=%+v epoch=%d flags=%#x version=%d", reply.Code, reply.Transaction, reply.GlobalID, reply.PG, reply.MapEpoch, reply.Flags, reply.UserVersion)
		}
	}
	now := func() cephmsgr.OSDTime {
		t := time.Now()
		return cephmsgr.OSDTime{Seconds: uint32(t.Unix()), Nanoseconds: uint32(t.Nanosecond())}
	}
	// call sends one CALL alone in its request (write mode with a
	// modification time and no SnapContext, as librados sends librbd's
	// metadata operations) and requires result 0.
	call := func(t *testing.T, label, object, class, method string, mode cephmsgr.OSDCallMode, input []byte) []byte {
		t.Helper()
		r, o := route(t, object)
		req := request(r, cephmsgr.OSDOperation{Code: cephmsgr.OSDCall, Data: input, Class: cephmsgr.OSDClassInput{Class: class, Method: method, Mode: mode, MaxOutputBytes: 4096}})
		if mode == cephmsgr.OSDCallWrite {
			req.ModificationTime = now()
		}
		reply, err := o.Request(ctx, req)
		record(label, r, req, reply, err)
		if err != nil {
			t.Fatalf("Go CALL %s.%s (%s): %v", class, method, label, err)
		}
		checkReply(t, r, reply, 0, mode == cephmsgr.OSDCallWrite)
		got := reply.Operations[0]
		if got.Result != 0 || got.Class.ClassLength != uint8(len(class)) || got.Class.MethodLength != uint8(len(method)) || got.Class.InputLength != uint32(len(input)) ||
			got.Class.OutputLength != uint64(len(got.Data)) || mode == cephmsgr.OSDCallWrite && len(got.Data) != 0 {
			t.Fatalf("CALL %s.%s per-op result or union echo differs: %+v", class, method, got.Class)
		}
		evidence.ClassOutputs[label] = hex.EncodeToString(got.Data)
		return got.Data
	}
	sameHex := func(t *testing.T, label string, native nativeRBDWriteClassCall, object, class, method string, input, output []byte) {
		t.Helper()
		if native.Object != object || native.Class != class || native.Method != method || native.InputHex != hex.EncodeToString(input) || native.Code != 0 || native.OutputHex != hex.EncodeToString(output) {
			t.Fatalf("%s: Go CALL %s.%s differs from native librados exec: native=%+v go_input=%x go_output=%x", label, class, method, native, input, output)
		}
	}
	listWatchers := func(t *testing.T, label, object string) []cephmsgr.OSDWatcher {
		t.Helper()
		r, o := route(t, object)
		req := request(r, cephmsgr.OSDOperation{Code: cephmsgr.OSDListWatchers, ListWatchers: cephmsgr.OSDListWatchersInput{MaxOutputBytes: 4096}})
		reply, err := o.Request(ctx, req)
		record(label, r, req, reply, err)
		if err != nil {
			t.Fatal(label, err)
		}
		checkReply(t, r, reply, 0, false)
		return reply.Operations[0].Watchers
	}
	readRaw := func(t *testing.T, label, object string) []byte {
		t.Helper()
		r, o := route(t, object)
		req := request(r, cephmsgr.OSDOperation{Code: cephmsgr.OSDStat}, cephmsgr.OSDOperation{Code: cephmsgr.OSDRead, Length: objectSize})
		reply, err := o.Request(ctx, req)
		record(label, r, req, reply, err)
		var server *cephmsgr.OSDError
		if errors.As(err, &server) && server.Code == -2 {
			checkReply(t, r, reply, -2, false)
			return nil
		}
		if err != nil {
			t.Fatal(label, err)
		}
		checkReply(t, r, reply, 0, false)
		data := reply.Operations[1].Data
		if binary.LittleEndian.Uint64(reply.Operations[0].Data) != uint64(len(data)) {
			t.Fatal(label, "STAT size differs from the READ length")
		}
		return data
	}
	// blocklist reads the OSDMap blocklist through the MON (raw osd dump): an
	// ownership break would add the owner's address.
	blocklist := func(t *testing.T, label string) rbdBlocklistView {
		t.Helper()
		result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd dump","format":"json"}`)})
		if err != nil {
			t.Fatal("MON osd dump", label, err)
		}
		var dump struct {
			Epoch     uint32                     `json:"epoch"`
			Blocklist map[string]json.RawMessage `json:"blocklist"`
			Range     map[string]json.RawMessage `json:"range_blocklist"`
		}
		if err := json.Unmarshal(result.Data, &dump); err != nil || dump.Epoch == 0 {
			t.Fatal("MON osd dump decoding", label, err)
		}
		view := rbdBlocklistView{Label: label, Epoch: dump.Epoch, Entries: []string{}}
		for addr := range dump.Blocklist {
			view.Entries = append(view.Entries, addr)
		}
		for addr := range dump.Range {
			view.Entries = append(view.Entries, "range:"+addr)
		}
		slices.Sort(view.Entries)
		return view
	}
	legacy := func(a rbdLockAddress) string { return fmt.Sprintf("%s/%d", a.Endpoint, a.Nonce) }
	watcherLegacy := func(w cephmsgr.OSDWatcher) string { return fmt.Sprintf("%s/%d", w.Address.Endpoint, w.Address.Nonce) }
	lockInfo := func(t *testing.T, label, object string) ([]byte, rbdLockInfo) {
		t.Helper()
		out := call(t, label, object, "lock", "get_info", cephmsgr.OSDCallRead, rbdLockGetInfoInput())
		info, err := decodeRBDLockInfo(out)
		if err != nil {
			t.Fatal(label, "cls_lock_get_info_reply decoding", err)
		}
		evidence.LockInfo[label] = hex.EncodeToString(out)
		return out, info
	}
	objectMap := func(t *testing.T, label string, raw []byte, crc bool, want ...uint8) rbdObjectMap {
		t.Helper()
		m, err := decodeRBDObjectMap(raw)
		states := make([]int, len(m.States))
		for i, s := range m.States {
			states[i] = int(s)
		}
		evidence.ObjectMaps = append(evidence.ObjectMaps, rbdLockObjectMapEvidence{Label: label, RawHex: hex.EncodeToString(raw), CRC: m.CRC, States: states})
		if err != nil || m.Size != objectCount || m.CRC != crc || !slices.Equal(m.States, want) {
			t.Fatalf("%s: object map %v (crc %v, size %d, %v), want %v", label, m.States, m.CRC, m.Size, err, want)
		}
		return m
	}

	// The image identity as librbd's open reads it, equal to the native
	// librados exec of the setup observation.
	idObject := "rbd_id." + plan.Image
	out := call(t, "get_id", idObject, "rbd", "get_id", cephmsgr.OSDCallRead, nil)
	sameHex(t, "setup", setup.ClassCalls[0], idObject, "rbd", "get_id", nil, out)
	d := &rbdDecoder{data: out}
	imageID := d.str()
	if err := d.done(); err != nil || imageID != setup.ImageID {
		t.Fatal("rbd_id get_id differs from the native image id", imageID, err)
	}
	header, mapObject := "rbd_header."+imageID, "rbd_object_map."+imageID
	evidence.ImageID = imageID
	if setup.HeaderObject != header || setup.MapObject != mapObject {
		t.Fatal("native header or object-map object names differ", setup.HeaderObject, setup.MapObject)
	}
	out = call(t, "get_size", header, "rbd", "get_size", cephmsgr.OSDCallRead, rbdLE64(rbdNoSnap))
	sameHex(t, "setup", setup.ClassCalls[1], header, "rbd", "get_size", rbdLE64(rbdNoSnap), out)
	if d := (&rbdDecoder{data: out}); d.u8() != uint8(order) || d.u64() != plan.Size || d.done() != nil {
		t.Fatal("get_size(head) differs from the plan", out)
	}
	out = call(t, "get_object_prefix", header, "rbd", "get_object_prefix", cephmsgr.OSDCallRead, nil)
	sameHex(t, "setup", setup.ClassCalls[2], header, "rbd", "get_object_prefix", nil, out)
	prefix := (&rbdDecoder{data: out}).str()
	if prefix != "rbd_data."+imageID || prefix != setup.Stat.Prefix {
		t.Fatal("get_object_prefix differs from the native block name prefix", prefix)
	}
	featuresInput := append(rbdLE64(rbdNoSnap), 0)
	out = call(t, "get_features", header, "rbd", "get_features", cephmsgr.OSDCallRead, featuresInput)
	sameHex(t, "setup", setup.ClassCalls[3], header, "rbd", "get_features", featuresInput, out)
	// The exclusive-lock, object-map and fast-diff bits are all
	// RBD_FEATURES_RW_INCOMPATIBLE: a writer must implement them.
	if d := (&rbdDecoder{data: out}); d.u64() != rbdLockImageFeatures || d.u64() != rbdLockImageFeatures || d.done() != nil {
		t.Fatal("get_features differs from exclusive-lock, object-map and fast-diff", out)
	}
	out = call(t, "get_snapcontext", header, "rbd", "get_snapcontext", cephmsgr.OSDCallRead, nil)
	sameHex(t, "setup", setup.ClassCalls[4], header, "rbd", "get_snapcontext", nil, out)
	if d := (&rbdDecoder{data: out}); d.u64() != 0 || d.u32() != 0 || d.done() != nil {
		t.Fatal("image without snapshots has a SnapContext", out)
	}
	before, info := lockInfo(t, "lock_get_info_setup", header)
	sameHex(t, "setup", setup.ClassCalls[5], header, "lock", "get_info", rbdLockGetInfoInput(), before)
	if len(info.Lockers) != 0 {
		t.Fatal("closed image header is locked", info)
	}
	mapBefore, info := lockInfo(t, "map_lock_get_info_setup", mapObject)
	sameHex(t, "setup", setup.ClassCalls[6], mapObject, "lock", "get_info", rbdLockGetInfoInput(), mapBefore)
	if len(info.Lockers) != 0 {
		t.Fatal("closed image object map is locked", info)
	}
	raw := readRaw(t, "object_map_read_setup", mapObject)
	if hex.EncodeToString(raw) != setup.MapRaw.Hex || !setup.MapRaw.Exists {
		t.Fatal("Go object-map object read differs from native librados")
	}
	objectMap(t, "setup_raw", raw, true, 1, 0, 0, 0, 0)
	out = call(t, "object_map_load_setup", mapObject, "rbd", "object_map_load", cephmsgr.OSDCallRead, nil)
	sameHex(t, "setup", setup.ClassCalls[7], mapObject, "rbd", "object_map_load", nil, out)
	objectMap(t, "setup_load", out, false, 1, 0, 0, 0, 0)

	// librbd creates rbd_id.<name> as [create(exclusive), rbd.set_id(id)]
	// (image/CreateRequest.cc create_id_object); the native setup sent the
	// same vector twice on its own name.
	setIDObject, setIDImage := rbdLockSetIDNames(token, "go")
	var setIDVersion uint64
	t.Run("create_set_id_compound", func(t *testing.T) {
		n := setup.SetID
		nativeObject, nativeImage := rbdLockSetIDNames(token, "native")
		encoded := rbdString(nativeImage)
		if n == nil || n.Object != nativeObject || n.ImageID != nativeImage || n.InputHex != hex.EncodeToString(encoded) || n.First != 0 || n.Second != -17 ||
			!n.FirstView.Exists || n.FirstView.Hex != hex.EncodeToString(encoded) || n.SecondView != n.FirstView ||
			n.GetID.Code != 0 || n.GetID.OutputHex != hex.EncodeToString(encoded) {
			t.Fatalf("native librbd-form set_id differs: %+v", n)
		}
		input := rbdString(setIDImage)
		ops := []cephmsgr.OSDOperation{{Code: cephmsgr.OSDCreate, Flags: cephmsgr.OSDExclusiveCreate},
			{Code: cephmsgr.OSDCall, Data: input, Class: cephmsgr.OSDClassInput{Class: "rbd", Method: "set_id", Mode: cephmsgr.OSDCallWrite, MaxOutputBytes: 64}}}
		r, o := route(t, setIDObject)
		send := func(label string, code int32) cephmsgr.OSDReply {
			t.Helper()
			req := request(r, ops...)
			req.ModificationTime = now()
			reply, err := o.Request(ctx, req)
			record(label, r, req, reply, err)
			var server *cephmsgr.OSDError
			if code == 0 && err != nil || code != 0 && (!errors.As(err, &server) || server.Code != code) {
				t.Fatal(label, "librbd-form set_id result differs", err)
			}
			checkReply(t, r, reply, code, true)
			if len(reply.Operations) != 2 || reply.Operations[0].Result != code || reply.Operations[1].Result != 0 || len(reply.Operations[0].Data) != 0 || len(reply.Operations[1].Data) != 0 ||
				reply.Operations[1].Class.ClassLength != 3 || reply.Operations[1].Class.MethodLength != 6 || reply.Operations[1].Class.InputLength != uint32(len(input)) || reply.Operations[1].Class.OutputLength != 0 {
				t.Fatalf("%s per-op results differ: %+v", label, reply.Operations)
			}
			return reply
		}
		first := send("set_id_compound_go", 0)
		setIDVersion = first.UserVersion
		raw := readRaw(t, "set_id_read_go", setIDObject)
		out := call(t, "set_id_get_id_go", setIDObject, "rbd", "get_id", cephmsgr.OSDCallRead, nil)
		if !bytes.Equal(raw, input) || !bytes.Equal(out, input) {
			t.Fatal("Go id object differs from rbd.set_id's encoded id", raw, out)
		}
		// The repeat fails at the exclusive create; set_id is not executed.
		second := send("set_id_compound_go_repeat", -17)
		if got := readRaw(t, "set_id_read_go_repeat", setIDObject); !bytes.Equal(got, input) {
			t.Fatal("refused repeat changed the Go id object", got)
		}
		evidence.SetIDCompound = map[string]any{"object": setIDObject, "image_id": setIDImage, "first": first.Code, "first_version": first.UserVersion, "first_flags": first.Flags,
			"second": second.Code, "second_flags": second.Flags, "native": n}
		t.Logf("librbd-form set_id: Go %d then %d (version %d); native %d then %d (version %d)", first.Code, second.Code, first.UserVersion, n.First, n.Second, n.FirstView.Version)
	})
	if t.Failed() {
		return
	}

	// The native lock action runs in the background through four Go steps.
	statePath := filepath.Join(dir, "rbd-lock-state.json")
	for i := 0; i <= 4; i++ {
		name := statePath
		if i > 0 {
			name = filepath.Join(dir, fmt.Sprintf("rbd-lock-proceed-%d", i))
		}
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(dir, "rbd-lock-lock.json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var controlErr error
	controlDone := make(chan struct{})
	go func() {
		controlErr = testcluster.RequestControl(ctx, dir, "rbd-lock", "rbd-lock-completed", token, "lock")
		close(controlDone)
	}()
	defer func() {
		// After a failure the driver gives up at its own 30 s proceed
		// deadline; do not leave the control request behind.
		select {
		case <-controlDone:
		case <-time.After(45 * time.Second):
		}
	}()
	state, owner, err := waitRBDLockState(ctx, statePath, "owner", controlDone, &controlErr)
	if err != nil {
		t.Fatal(err)
	}
	evidence.LockState = &state
	nativeGID := state.NativeGlobalID
	evidence.NativeGlobalID = nativeGID
	if state.Token != token || nativeGID == 0 || nativeGID == gid || state.RequestID <= 0 {
		t.Fatal("native RBD lock action scope differs", state)
	}
	proceed := func(t *testing.T, step int) {
		t.Helper()
		signal := fmt.Sprintf("%s %d %d", token, state.RequestID, step)
		if err := testcluster.WritePublicEvidence(filepath.Join(dir, fmt.Sprintf("rbd-lock-proceed-%d", step)), []byte(signal)); err != nil {
			t.Fatal(err)
		}
	}
	waitPhase := func(t *testing.T, phase string) nativeRBDLockPhase {
		t.Helper()
		s, p, err := waitRBDLockState(ctx, statePath, phase, controlDone, &controlErr)
		if err != nil {
			t.Fatal(err)
		}
		state = s
		evidence.LockState = &state
		return p
	}

	var nativeOwner rbdClientID
	var nativeLegacy string
	t.Run("lock_owner_observation", func(t *testing.T) {
		// Native librbd's first write took the lock (automatic policy).
		checkWrites(t, "owner", owner.Writes, "owner", plan.OwnerWrites)
		apply("owner", plan.OwnerWrites)
		if !owner.IsOwner || len(owner.Watchers) != 1 || owner.Watchers[0].ID != nativeGID || owner.Flags != 0 || owner.Size != plan.Size {
			t.Fatal("native librbd does not own the lock after its write", owner.IsOwner, owner.Watchers, owner.Flags)
		}
		librbd := owner.Watchers[0]
		nativeOwner, nativeLegacy = rbdClientID{GID: nativeGID, Handle: librbd.Cookie}, librbd.Address
		evidence.NativeHandle = librbd.Cookie
		// Go reads the owner as librbd's GetLockerRequest and BreakRequest do.
		out, info := lockInfo(t, "lock_get_info_native_owner", header)
		sameHex(t, "owner", owner.HeaderLock, header, "lock", "get_info", rbdLockGetInfoInput(), out)
		if len(info.Lockers) != 1 || info.Type != rbdLockExclusive || info.Tag != rbdLockTag {
			t.Fatal("header lock is not librbd's exclusive managed lock", info)
		}
		l := info.Lockers[0]
		handle, ok := rbdLockHandle(l.Cookie)
		if !ok || handle != librbd.Cookie || l.NameType != rbdEntityClient || uint64(l.NameNumber) != nativeGID || l.Address.Type != rbdAddrTypeLegacy ||
			legacy(l.Address) != librbd.Address || l.Address.Endpoint.Addr().IsUnspecified() || l.ExpirationSeconds != 0 || l.ExpirationNanos != 0 || l.Description != "" {
			t.Fatal("native locker differs from librbd's managed-lock owner", l, librbd)
		}
		watchers := listWatchers(t, "list_watchers_native_owner", header)
		if len(watchers) != 1 || uint64(watchers[0].NameNumber) != nativeGID || watchers[0].NameType != rbdEntityClient || watchers[0].Cookie != handle || watcherLegacy(watchers[0]) != legacy(l.Address) {
			t.Fatal("LIST_WATCHERS does not show the lock owner alive", watchers, l)
		}
		if len(owner.Owners) != 1 || owner.Owners[0].Mode != rbdLockModeExclusive || owner.Owners[0].Owner != nativeLegacy || owner.Lockers.Empty || !owner.Lockers.Exclusive || owner.Lockers.Tag != rbdLockTag ||
			len(owner.Lockers.Lockers) != 1 || owner.Lockers.Lockers[0].Client != fmt.Sprintf("client.%d", nativeGID) || owner.Lockers.Lockers[0].Cookie != l.Cookie || owner.Lockers.Lockers[0].Address != nativeLegacy {
			t.Fatal("native lock_get_owners or list_lockers differ from the decoded owner", owner.Owners, owner.Lockers)
		}
		// librbd's PostAcquireRequest also locked the object map (empty
		// cookie and tag) and its write marked object 1.
		out, info = lockInfo(t, "map_lock_get_info_native_owner", mapObject)
		sameHex(t, "owner", owner.MapLock, mapObject, "lock", "get_info", rbdLockGetInfoInput(), out)
		if len(info.Lockers) != 1 || info.Type != rbdLockExclusive || info.Tag != "" || info.Lockers[0].Cookie != "" || uint64(info.Lockers[0].NameNumber) != nativeGID ||
			legacy(info.Lockers[0].Address) != nativeLegacy {
			t.Fatal("object map is not locked by the native owner", info)
		}
		raw := readRaw(t, "object_map_read_native_owner", mapObject)
		if hex.EncodeToString(raw) != owner.MapRaw.Hex {
			t.Fatal("Go object-map read differs from the native owner phase")
		}
		objectMap(t, "native_owner_raw", raw, true, 1, 1, 0, 0, 0)
		diffObjects(t, "owner", owner.Diff, 0, 1)
		step("native_owner", map[string]any{"client_id": nativeOwner, "cookie": l.Cookie, "address": nativeLegacy, "owners": owner.Owners})
		t.Logf("native owner client.%d handle %d at %s (cookie %q)", nativeGID, librbd.Cookie, nativeLegacy, l.Cookie)
	})
	if t.Failed() {
		return
	}

	// Go's header watch: its handle is the ClientId handle and the lock
	// cookie, and librbd's BreakRequest finds Go alive through it.
	hr, ho := route(t, header)
	mr, mo := route(t, mapObject)
	watchRequest := request(hr)
	watchRequest.Operations = nil
	w, reply, err := ho.WatchObject(ctx, watchRequest, cephmsgr.OSDWatchOptions{TimeoutSeconds: 30})
	record("lock_watch_register", hr, watchRequest, reply, err)
	if err != nil {
		t.Fatal("Go header watch", err)
	}
	goID := rbdClientID{GID: gid, Handle: w.Cookie()}
	cookie := rbdLockCookie(w.Cookie())
	evidence.GoWatchCookie, evidence.GoCookie = w.Cookie(), cookie
	responder = &rbdLockResponder{changed: make(chan struct{})}
	respondCtx, stopResponding := context.WithCancel(ctx)
	responderDone := make(chan struct{})
	responderStarted := time.Now()
	go func() {
		defer close(responderDone)
		// The OSD expires a watch without pings for its timeout; notify
		// acknowledgements do not renew it.
		lastPing := time.Now()
		for {
			if time.Since(lastPing) >= rbdLockPingInterval {
				_, err := w.Ping(respondCtx, hr.Epoch)
				if respondCtx.Err() != nil {
					return
				}
				lastPing = time.Now()
				responder.mu.Lock()
				responder.pings++
				if err != nil {
					responder.pingErrors = append(responder.pingErrors, err.Error())
				}
				responder.mu.Unlock()
			}
			wait, stop := context.WithDeadline(respondCtx, lastPing.Add(rbdLockPingInterval))
			event, err := w.Next(wait)
			stop()
			if respondCtx.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if err != nil {
				responder.fail(fmt.Errorf("header watch ended: %w", err))
				return
			}
			responder.handle(respondCtx, w, hr.Epoch, goID, responderStarted, event)
		}
	}()
	var watching, headerLockSent, headerUnlocked, mapLockSent, mapUnlocked bool = true, false, false, false, false
	stopResponder := func() {
		stopResponding()
		<-responderDone
	}
	defer func() {
		// Compensation after a failure: give back what Go may hold (never a
		// repeated lock), tell librbd, then remove the watch.
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		released := false
		for _, u := range []struct {
			sent, done *bool
			route      rbdRoute
			connection *cephmsgr.OSDConnection
			cookie     string
		}{{&mapLockSent, &mapUnlocked, mr, mo, ""}, {&headerLockSent, &headerUnlocked, hr, ho, cookie}} {
			if *u.sent && !*u.done {
				r, o := u.route, u.connection
				req := request(r, cephmsgr.OSDOperation{Code: cephmsgr.OSDCall, Data: rbdLockUnlockInput(u.cookie), Class: cephmsgr.OSDClassInput{Class: "lock", Method: "unlock", Mode: cephmsgr.OSDCallWrite, MaxOutputBytes: 64}})
				req.ModificationTime = now()
				reply, err := o.Request(cleanup, req)
				record("compensating_unlock_"+r.Object, r, req, reply, err)
				t.Log("compensating unlock after a failure:", r.Object, err)
				*u.done, released = err == nil, true
			}
		}
		if released {
			req := request(hr)
			req.Operations = nil
			if n, reply, err := ho.NotifyObject(cleanup, req, rbdLockNotify(rbdNotifyReleasedLock, goID), cephmsgr.OSDWatchOptions{TimeoutSeconds: 5}); err == nil {
				record("compensating_released_lock", hr, req, reply, err)
				_, _ = n.Next(cleanup)
				n.Close()
			}
		}
		stopResponder()
		if watching {
			if _, err := w.Unwatch(cleanup, hr.Epoch); err != nil {
				t.Error("Go header unwatch cleanup", err)
			}
		}
	}()
	waitNotification := func(t *testing.T, from int, label string, match func(rbdLockNotification) bool) rbdLockNotification {
		t.Helper()
		deadline := time.After(20 * time.Second)
		for {
			responder.mu.Lock()
			for _, n := range responder.events[min(from, len(responder.events)):] {
				if match(n) {
					responder.mu.Unlock()
					return n
				}
			}
			changed, failure := responder.changed, responder.failure
			responder.mu.Unlock()
			if failure != nil {
				t.Fatal(label, "header watch responder:", failure)
			}
			select {
			case <-changed:
			case <-deadline:
				t.Fatal(label, "notification not received")
			case <-ctx.Done():
				t.Fatal(label, ctx.Err())
			}
		}
	}
	notifications := func() int {
		responder.mu.Lock()
		defer responder.mu.Unlock()
		return len(responder.events)
	}
	// goNotify sends one librbd notification from Go with librbd's 5 s
	// notify timeout and returns its completion: the native watch and Go's
	// own watch must both acknowledge. With strict false the completion is
	// recorded and its basic identity checked, and the caller judges the
	// return code, replies and missed watchers.
	goNotifyWith := func(t *testing.T, label string, payload []byte, strict bool) *rbdLockGoNotify {
		t.Helper()
		req := request(hr)
		req.Operations = nil
		notifyStarted := time.Now()
		n, reply, err := ho.NotifyObject(ctx, req, payload, cephmsgr.OSDWatchOptions{TimeoutSeconds: 5})
		record(label, hr, req, reply, err)
		if err != nil {
			t.Fatal("Go notify", label, err)
		}
		defer n.Close()
		checkReply(t, hr, reply, 0, false)
		notifyID := binary.LittleEndian.Uint64(reply.Operations[0].Data)
		wait, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		completion, err := n.Next(wait)
		if err != nil {
			t.Fatal("Go notify completion", label, err)
		}
		e := &rbdLockGoNotify{Label: label, PayloadHex: hex.EncodeToString(payload), Cookie: n.Cookie(), NotifyID: notifyID, ReplyDataHex: hex.EncodeToString(reply.Operations[0].Data),
			Opcode: completion.Opcode, CompletionID: completion.NotifyID, ReturnCode: completion.ReturnCode, Missed: completion.Missed,
			RawFrontHex: hex.EncodeToString(completion.RawFront), RawDataHex: hex.EncodeToString(completion.RawData), CompletedAfterMS: float64(time.Since(notifyStarted).Microseconds()) / 1000}
		for _, reply := range completion.Replies {
			e.Replies = append(e.Replies, rbdNotifyReplyEvidence{GlobalID: reply.GlobalID, Cookie: reply.Cookie, DataHex: hex.EncodeToString(reply.Data)})
		}
		evidence.GoNotifies = append(evidence.GoNotifies, e)
		if completion.Opcode != cephmsgr.OSDWatchCompletion || completion.NotifyID != notifyID || completion.Cookie != n.Cookie() ||
			strict && (completion.ReturnCode != 0 || len(completion.Missed) != 0 || len(completion.Replies) != 2 || time.Since(notifyStarted) >= rbdNotifyTimeout) {
			t.Fatalf("%s completion differs: %+v", label, e)
		}
		if _, err := n.Next(ctx); !errors.Is(err, cephmsgr.ErrOSDNotifyComplete) {
			t.Fatal("notify stream did not end after its completion", label, err)
		}
		return e
	}
	goNotify := func(t *testing.T, label string, payload []byte) *rbdLockGoNotify {
		t.Helper()
		return goNotifyWith(t, label, payload, true)
	}
	replyFrom := func(t *testing.T, e *rbdLockGoNotify, id rbdClientID) []byte {
		t.Helper()
		i := slices.IndexFunc(e.Replies, func(r rbdNotifyReplyEvidence) bool { return r.GlobalID == id.GID && r.Cookie == id.Handle })
		if i < 0 {
			t.Fatalf("%s: no acknowledgement from client.%d handle %d: %+v", e.Label, id.GID, id.Handle, e.Replies)
		}
		data, _ := hex.DecodeString(e.Replies[i].DataHex)
		return data
	}
	// Every Go notification reaches Go's own watch too; librbd acknowledges
	// its own notifications empty, and so does the Go responder.
	ownNotification := func(t *testing.T, from int, label string, op uint32) {
		t.Helper()
		n := waitNotification(t, from, label, func(n rbdLockNotification) bool { return n.Op == op && n.Own && n.NotifierGlobalID == gid })
		if n.Client != goID || n.AckHex != "" || n.AckError != "" || n.AckDisposition != rbdAckSubmittedEmpty || n.Injected != "" {
			t.Fatal(label, "own notification acknowledgement differs", n)
		}
	}

	var goLocked, goMap []byte
	t.Run("request_lock_release", func(t *testing.T) {
		watchers := listWatchers(t, "list_watchers_go_watch", header)
		if len(watchers) != 2 || !slices.ContainsFunc(watchers, func(x cephmsgr.OSDWatcher) bool { return uint64(x.NameNumber) == gid && x.Cookie == w.Cookie() }) ||
			!slices.ContainsFunc(watchers, func(x cephmsgr.OSDWatcher) bool {
				return uint64(x.NameNumber) == nativeGID && x.Cookie == nativeOwner.Handle
			}) {
			t.Fatal("header watchers lack the native owner or the Go watch", watchers)
		}
		// Non-owner ACK disposition: Go's own watch (a non-owner) omits its
		// acknowledgement of Go's RequestLock while the native owner answers
		// ResponseMessage(0). The notify completes at librbd's 5 s timeout
		// with the Go watch missed; NotifyLockOwner tolerates the aggregate
		// -ETIMEDOUT when exactly one owner response is present.
		blocklistBefore := blocklist(t, "before_request_lock")
		responder.inject("own-request", "omit")
		mark := notifications()
		requested := time.Now()
		e := goNotifyWith(t, "notify_request_lock", rbdRequestLockNotify(goID, false), false)
		if e.ReturnCode != -110 || !slices.Equal(e.Missed, []cephmsgr.OSDNotifyIdentity{{GlobalID: gid, Cookie: w.Cookie()}}) || len(e.Replies) != 1 ||
			e.Replies[0].GlobalID != nativeOwner.GID || e.Replies[0].Cookie != nativeOwner.Handle || e.CompletedAfterMS < float64(rbdNotifyTimeout.Milliseconds())-100 {
			t.Fatalf("RequestLock completion with the non-owner acknowledgement omitted differs: %+v", e)
		}
		// NotifyLockOwner takes the single non-empty acknowledgement as the
		// lock owner's answer.
		answer := replyFrom(t, e, nativeOwner)
		result, err := decodeRBDResponseMessage(answer)
		if err != nil {
			t.Fatal("native lock owner acknowledgement does not decode", e.Replies, err)
		}
		logical := rbdNotifyLockOwnerResult(e.ReturnCode, [][]byte{answer})
		step("native_lock_policy_answer", map[string]any{"response_hex": hex.EncodeToString(answer), "result": result})
		if result != 0 || logical != 0 {
			t.Fatalf("native librbd answered RequestLock with %d (logical %d), not the automatic policy's release (0)", result, logical)
		}
		own := waitNotification(t, mark, "own RequestLock", func(n rbdLockNotification) bool {
			return n.Op == rbdNotifyRequestLock && n.Own && n.NotifierGlobalID == gid
		})
		if own.Client != goID || own.Role != "non-owner" || own.Injected != "omit" || own.AckDisposition != rbdAckOmitted || own.AckHex != "" || own.AckError != "" || own.NotifyID != e.NotifyID ||
			own.Cookie != w.Cookie() || own.PayloadHex != e.PayloadHex {
			t.Fatal("own RequestLock acknowledgement was not omitted as scripted", own, e.NotifyID)
		}
		released := waitNotification(t, mark, "native ReleasedLock", func(n rbdLockNotification) bool {
			return n.Op == rbdNotifyReleasedLock && n.NotifierGlobalID == nativeGID
		})
		evidence.Timings["request_to_released"] = time.Duration(released.AfterMS*float64(time.Millisecond) - float64(requested.Sub(responderStarted))).String()
		if released.Client != nativeOwner || released.Version != 7 || released.AckHex != "" || released.AckError != "" || released.AckDisposition != rbdAckSubmittedEmpty {
			t.Fatal("native ReleasedLock differs from the owner's ClientId", released)
		}
		blocklistAfter := blocklist(t, "after_request_lock")
		if !slices.Equal(blocklistBefore.Entries, blocklistAfter.Entries) {
			t.Fatal("the omitted non-owner acknowledgement changed the OSDMap blocklist", blocklistBefore, blocklistAfter)
		}
		step("non_owner_ack_omitted", map[string]any{"notify": e, "own_notification": own, "native_response": result, "logical_result": logical,
			"next_step": rbdRequestLockNextStep(logical), "blocklist_before": blocklistBefore, "blocklist_after": blocklistAfter,
			"native_released_after_ms": released.AfterMS, "completed_after_ms": e.CompletedAfterMS})
		// librbd closed the object map (its unlock) and unlocked the header
		// before announcing the release.
		out, info := lockInfo(t, "lock_get_info_native_released", header)
		if len(info.Lockers) != 0 {
			t.Fatal("native librbd announced a release but still holds the header lock", info)
		}
		mapOut, mapInfo := lockInfo(t, "map_lock_get_info_native_released", mapObject)
		if len(mapInfo.Lockers) != 0 {
			t.Fatal("native librbd released the lock but still holds the object map", mapInfo)
		}
		proceed(t, 1)
		p := waitPhase(t, "released")
		sameHex(t, "released", p.HeaderLock, header, "lock", "get_info", rbdLockGetInfoInput(), out)
		sameHex(t, "released", p.MapLock, mapObject, "lock", "get_info", rbdLockGetInfoInput(), mapOut)
		if p.IsOwner || len(p.Owners) != 0 || !p.Lockers.Empty || len(p.Watchers) != 2 || p.Flags != 0 {
			t.Fatal("native librbd still reports itself as the owner after releasing", p.IsOwner, p.Owners, p.Lockers)
		}
		raw, _ := hex.DecodeString(p.MapRaw.Hex)
		objectMap(t, "native_released_raw", raw, true, 1, 1, 0, 0, 0)
		t.Logf("librbd answered RequestLock with %x and released: ReleasedLock %s", answer, released.PayloadHex)
	})
	if t.Failed() {
		return
	}

	goData := map[uint64][]byte{}
	t.Run("go_owner_object_map", func(t *testing.T) {
		// librbd's AcquireRequest form of the header lock.
		headerLockSent = true
		call(t, "lock_lock_go", header, "lock", "lock", cephmsgr.OSDCallWrite, rbdLockLockInput(cookie))
		responder.setOwning(true)
		var info rbdLockInfo
		goLocked, info = lockInfo(t, "lock_get_info_go_owner", header)
		goWatcher := listWatchers(t, "list_watchers_go_owner", header)
		i := slices.IndexFunc(goWatcher, func(x cephmsgr.OSDWatcher) bool { return uint64(x.NameNumber) == gid && x.Cookie == w.Cookie() })
		if len(info.Lockers) != 1 || info.Type != rbdLockExclusive || info.Tag != rbdLockTag || i < 0 {
			t.Fatal("header lock lacks the Go managed lock", info)
		}
		l := info.Lockers[0]
		goLegacy := legacy(l.Address)
		if uint64(l.NameNumber) != gid || l.Cookie != cookie || l.Address.Type != rbdAddrTypeLegacy || goLegacy != watcherLegacy(goWatcher[i]) {
			t.Fatal("Go locker differs from its watch", l, goWatcher[i])
		}
		// librbd's PostAcquireRequest opens the object map: object_map
		// LockRequest (exclusive, empty cookie and tag), then the load.
		mapLockSent = true
		call(t, "map_lock_lock_go", mapObject, "lock", "lock", cephmsgr.OSDCallWrite, rbdLockLockInputFor("", ""))
		_, mapInfo := lockInfo(t, "map_lock_get_info_go_owner", mapObject)
		if len(mapInfo.Lockers) != 1 || uint64(mapInfo.Lockers[0].NameNumber) != gid || mapInfo.Lockers[0].Cookie != "" || mapInfo.Tag != "" {
			t.Fatal("object map lock lacks the Go lock", mapInfo)
		}
		out := call(t, "object_map_load_go_owner", mapObject, "rbd", "object_map_load", cephmsgr.OSDCallRead, nil)
		objectMap(t, "go_owner_load", out, false, 1, 1, 0, 0, 0)
		mark := notifications()
		e := goNotify(t, "notify_acquired_lock", rbdLockNotify(rbdNotifyAcquiredLock, goID))
		if len(replyFrom(t, e, nativeOwner)) != 0 || len(replyFrom(t, e, goID)) != 0 {
			t.Fatal("AcquiredLock acknowledgements are not empty", e.Replies)
		}
		ownNotification(t, mark, "own AcquiredLock", rbdNotifyAcquiredLock)

		// librbd's pre-write object-map update (UpdateRequest) is one write
		// vector [lock.assert_locked(rbd_lock, exclusive, cookie, ""),
		// rbd.object_map_update(start, end, state, none)]; the assertion
		// guards the update atomically against a writer that lost its lock.
		// lock.assert_locked is registered read-only (CLS_METHOD_RD) and goes
		// in read mode: the client admits a CALL only after read-mode CALLs.
		mapCall := func(mode cephmsgr.OSDCallMode, class, method string, input []byte) cephmsgr.OSDOperation {
			return cephmsgr.OSDOperation{Code: cephmsgr.OSDCall, Data: input, Class: cephmsgr.OSDClassInput{Class: class, Method: method, Mode: mode, MaxOutputBytes: 64}}
		}
		echoed := func(t *testing.T, label string, reply cephmsgr.OSDReply, inputs [][]byte, results ...int32) {
			t.Helper()
			methods := [][2]string{{"lock", "assert_locked"}, {"rbd", "object_map_update"}}
			if len(reply.Operations) != 2 {
				t.Fatal(label, "per-op results missing", reply.Operations)
			}
			for i, op := range reply.Operations {
				if op.Result != results[i] || len(op.Data) != 0 || op.Class.ClassLength != uint8(len(methods[i][0])) || op.Class.MethodLength != uint8(len(methods[i][1])) ||
					op.Class.InputLength != uint32(len(inputs[i])) || op.Class.OutputLength != 0 {
					t.Fatalf("%s op %d differs: %+v", label, i, op)
				}
			}
		}
		// Negative form: a cookie that is not Go's object-map lock cookie
		// (empty) fails the assertion; the update of object 4 is not run.
		// The native owner sent the same vector against its own lock.
		wrong, stale := rbdLockAssertInput(rbdLockWrongCookie, ""), rbdObjectMapUpdateInput(4, 5, rbdObjectExists, nil)
		nn := owner.Negative
		if nn == nil || nn.Object != mapObject || !slices.Equal(nn.InputsHex, []string{hex.EncodeToString(wrong), hex.EncodeToString(stale)}) || nn.Code != -16 ||
			nn.MapBefore.Hex != nn.MapAfter.Hex || nn.MapAfter.Hex != owner.MapRaw.Hex {
			t.Fatalf("native owner's non-matching-cookie object-map update differs: %+v", nn)
		}
		mapBeforeWrong := readRaw(t, "object_map_read_before_wrong_cookie", mapObject)
		negative := request(mr, mapCall(cephmsgr.OSDCallRead, "lock", "assert_locked", wrong), mapCall(cephmsgr.OSDCallWrite, "rbd", "object_map_update", stale))
		negative.ModificationTime = now()
		reply, err := mo.Request(ctx, negative)
		record("object_map_update_wrong_cookie", mr, negative, reply, err)
		var server *cephmsgr.OSDError
		if !errors.As(err, &server) || server.Code != nn.Code {
			t.Fatal("non-matching-cookie object-map update differs from native", err, nn.Code)
		}
		checkReply(t, mr, reply, nn.Code, true)
		echoed(t, "object_map_update_wrong_cookie", reply, [][]byte{wrong, stale}, nn.Code, 0)
		if got := readRaw(t, "object_map_read_after_wrong_cookie", mapObject); !bytes.Equal(got, mapBeforeWrong) {
			t.Fatal("refused object-map update changed the object map")
		}
		objectMap(t, "wrong_cookie_raw", mapBeforeWrong, true, 1, 1, 0, 0, 0)
		evidence.NegativeCompound = map[string]any{"go_code": reply.Code, "go_flags": reply.Flags, "go_results": []int32{reply.Operations[0].Result, reply.Operations[1].Result},
			"native_code": nn.Code, "map_hex": hex.EncodeToString(mapBeforeWrong), "inputs_hex": nn.InputsHex}

		// librbd's form for an absent object, with Go's lock cookie: both
		// operations return 0 and the update is committed.
		number := plan.GoWrites[0].Offset >> order
		update := rbdObjectMapUpdateInput(number, number+1, rbdObjectExists, nil)
		compound := request(mr, mapCall(cephmsgr.OSDCallRead, "lock", "assert_locked", rbdLockAssertInput("", "")), mapCall(cephmsgr.OSDCallWrite, "rbd", "object_map_update", update))
		compound.ModificationTime = now()
		reply, err = mo.Request(ctx, compound)
		record("object_map_update_librbd_form", mr, compound, reply, err)
		if err != nil {
			t.Fatal("librbd-form object-map update", err)
		}
		evidence.CompoundObjectMapCall = "sent"
		checkReply(t, mr, reply, 0, true)
		echoed(t, "object_map_update_librbd_form", reply, [][]byte{rbdLockAssertInput("", ""), update}, 0, 0)
		goMap = readRaw(t, "object_map_read_go_updated", mapObject)
		objectMap(t, "go_updated_raw", goMap, true, 1, 1, 1, 0, 0)
		out = call(t, "object_map_load_go_updated", mapObject, "rbd", "object_map_load", cephmsgr.OSDCallRead, nil)
		objectMap(t, "go_updated_load", out, false, 1, 1, 1, 0, 0)

		// librbd's ObjectWriteRequest for an object the map says is absent,
		// in an image without snapshots or parent: SETALLOCHINT (object
		// size, FAILOK) and WRITE, no SnapContext.
		for _, ext := range plan.GoWrites {
			data := rbdLockPattern(token, "go", ext.Offset, ext.Length)
			for _, piece := range rbdObjectExtents(ext.Offset, ext.Length, order) {
				number, offset, length := piece[0], piece[1], piece[2]
				object := fmt.Sprintf("%s.%016x", prefix, number)
				r, o := route(t, object)
				req := request(r,
					cephmsgr.OSDOperation{Code: cephmsgr.OSDSetAllocHint, Flags: cephmsgr.OSDFailOK, AllocHint: cephmsgr.OSDAllocHint{ExpectedObjectSize: objectSize, ExpectedWriteSize: objectSize}},
					cephmsgr.OSDOperation{Code: cephmsgr.OSDWrite, Offset: offset, Length: length, Data: data[:length]})
				req.ModificationTime = now()
				reply, err := o.Request(ctx, req)
				record(fmt.Sprintf("go_write_%d_%d", number, offset), r, req, reply, err)
				if err != nil {
					t.Fatal("Go RBD data write", err)
				}
				checkReply(t, r, reply, 0, true)
				if reply.Operations[0].Result != 0 || reply.Operations[1].Result != 0 || reply.Operations[1].Length != length {
					t.Fatal("Go RBD data write per-op results differ", reply.Operations)
				}
				goData[number] = append(make([]byte, offset), data[:length]...)
				if got := readRaw(t, fmt.Sprintf("go_read_%d", number), object); !bytes.Equal(got, goData[number]) {
					t.Fatal("Go read of its data object differs")
				}
				data = data[length:]
			}
		}
		apply("go", plan.GoWrites)
		proceed(t, 2)
		p := waitPhase(t, "go-owner")
		sameHex(t, "go-owner", p.HeaderLock, header, "lock", "get_info", rbdLockGetInfoInput(), goLocked)
		if p.IsOwner || len(p.Owners) != 1 || p.Owners[0].Mode != rbdLockModeExclusive || p.Owners[0].Owner != goLegacy || p.Lockers.Empty || !p.Lockers.Exclusive || p.Lockers.Tag != rbdLockTag || len(p.Lockers.Lockers) != 1 ||
			p.Lockers.Lockers[0].Client != fmt.Sprintf("client.%d", gid) || p.Lockers.Lockers[0].Cookie != cookie || p.Lockers.Lockers[0].Address != goLegacy || len(p.Watchers) != 2 || p.Flags != 0 {
			t.Fatal("native librbd does not see Go as the lock owner", p.IsOwner, p.Owners, p.Lockers)
		}
		if !slices.ContainsFunc(p.Watchers, func(x nativeRBDWatcher) bool { return x.ID == gid && x.Cookie == w.Cookie() && x.Address == goLegacy }) {
			t.Fatal("native watchers_list does not show the Go owner alive", p.Watchers, goLegacy)
		}
		if p.MapRaw.Hex != hex.EncodeToString(goMap) {
			t.Fatal("native librados object-map read differs from Go's after the Go update")
		}
		mapNative, err := decodeRBDLockInfo(mustHex(t, p.MapLock.OutputHex))
		if err != nil || len(mapNative.Lockers) != 1 || uint64(mapNative.Lockers[0].NameNumber) != gid {
			t.Fatal("native exec does not show the Go object-map lock", mapNative, err)
		}
		diffObjects(t, "go-owner", p.Diff, 0, 1, 2)
		for i, ext := range plan.GoWrites {
			sum := sha256.Sum256(rbdLockPattern(token, "go", ext.Offset, ext.Length))
			if p.GoExtents[i].SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatal("native librbd read of the Go extent differs while Go holds the lock")
			}
		}
		step("go_owner", map[string]any{"client_id": goID, "cookie": cookie, "address": goLegacy, "native_owners": p.Owners, "compound_object_map_update": evidence.CompoundObjectMapCall})
		t.Logf("Go holds the lock as %q at %s; object map %x; compound update: %s", cookie, goLegacy, goMap, evidence.CompoundObjectMapCall)
	})
	if t.Failed() {
		return
	}

	t.Run("native_requests_lock_back", func(t *testing.T) {
		// Owner ACK disposition. Go owns the lock and keeps its header watch
		// pinging while native librbd, blocked in its write, asks for the lock:
		// Go omits the first acknowledgement, submits an empty one to the
		// second request and answers the third with ResponseMessage(0), then
		// releases. NotifyLockOwner gives -ETIMEDOUT for both of the first two
		// (no non-empty acknowledgement), which librbd treats as a possibly
		// dead owner and re-tests (BreakRequest refuses while the watch is
		// alive). Go's lock, the native write and the blocklist are checked
		// after each deviation.
		blocklistBefore := blocklist(t, "before_native_request")
		responder.inject("owner-request", "omit", "empty")
		mark := notifications()
		proceed(t, 3)
		isNativeRequest := func(n rbdLockNotification) bool {
			return n.Op == rbdNotifyRequestLock && n.NotifierGlobalID == nativeGID
		}
		nativePhases := func() []string {
			var published nativeRBDLockState
			data, err := os.ReadFile(statePath)
			if err != nil || json.Unmarshal(data, &published) != nil {
				t.Fatal("native RBD lock state unreadable", err)
			}
			var names []string
			for _, p := range published.Phases {
				names = append(names, p.Phase)
			}
			return names
		}
		goStillOwns := func(label string) {
			t.Helper()
			_, info := lockInfo(t, "lock_get_info_"+label, header)
			if len(info.Lockers) != 1 || uint64(info.Lockers[0].NameNumber) != gid || info.Lockers[0].Cookie != cookie {
				t.Fatal(label, "Go no longer holds the header lock", info)
			}
			if !slices.ContainsFunc(listWatchers(t, "list_watchers_"+label, header), func(x cephmsgr.OSDWatcher) bool { return uint64(x.NameNumber) == gid && x.Cookie == w.Cookie() }) {
				t.Fatal(label, "Go header watch is gone")
			}
			if phases := nativePhases(); slices.Contains(phases, "reacquired") || slices.Contains(phases, "closed") {
				t.Fatal(label, "the native write completed without the lock handoff", phases)
			}
		}
		checkAttempt := func(label string, n rbdLockNotification, injected, disposition, ackHex string) {
			t.Helper()
			if n.Client != nativeOwner || n.Force || n.Version != 7 || n.Role != "owner" || n.Injected != injected || n.AckDisposition != disposition || n.AckHex != ackHex || n.AckError != "" ||
				n.Cookie != w.Cookie() || n.Own || n.AnsweredAsOwner != (disposition == rbdAckSubmittedResponse) {
				t.Fatal(label, "native RequestLock or the Go owner's acknowledgement differs", n)
			}
		}
		// librbd's write finds the lock held by a live owner (BreakRequest:
		// -EAGAIN), waits for it and asks for it.
		first := waitNotification(t, mark, "native RequestLock (owner ACK omitted)", isNativeRequest)
		checkAttempt("first", first, "omit", rbdAckOmitted, "")
		goStillOwns("after_omitted_owner_ack")
		second := waitNotification(t, first.Index+1, "native RequestLock (owner ACK empty)", isNativeRequest)
		checkAttempt("second", second, "empty", rbdAckSubmittedEmpty, "")
		if second.NotifyID == first.NotifyID {
			t.Fatal("native librbd did not issue a new notification after the omitted acknowledgement", first.NotifyID)
		}
		goStillOwns("after_empty_owner_ack")
		requested := waitNotification(t, second.Index+1, "native RequestLock (owner ACK ResponseMessage)", isNativeRequest)
		answeredAt := time.Now()
		answeredAtMS := float64(time.Since(responderStarted).Microseconds()) / 1000
		checkAttempt("third", requested, "", rbdAckSubmittedResponse, hex.EncodeToString(rbdResponseMessage(0)))
		if requested.NotifyID == second.NotifyID || requested.NotifyID == first.NotifyID {
			t.Fatal("native librbd reused a notification identity", requested.NotifyID)
		}
		if responder.scriptRemaining("owner-request") != 0 {
			t.Fatal("scripted owner acknowledgements left unconsumed")
		}
		blocklistAfter := blocklist(t, "after_native_request")
		if !slices.Equal(blocklistBefore.Entries, blocklistAfter.Entries) {
			t.Fatal("the owner acknowledgement deviations changed the OSDMap blocklist", blocklistBefore, blocklistAfter)
		}
		logicalMissing, logicalEmpty, logicalAnswer := rbdNotifyLockOwnerResult(-110, [][]byte{nil}), rbdNotifyLockOwnerResult(0, [][]byte{nil, nil}), rbdNotifyLockOwnerResult(0, [][]byte{rbdResponseMessage(0), nil})
		if logicalMissing != -110 || logicalEmpty != -110 || logicalAnswer != 0 {
			t.Fatal("test-only NotifyLockOwner restatement differs", logicalMissing, logicalEmpty, logicalAnswer)
		}
		step("owner_ack_dispositions", map[string]any{"attempts": []rbdLockNotification{first, second, requested},
			"first_to_second_ms": second.AfterMS - first.AfterMS, "second_to_third_ms": requested.AfterMS - second.AfterMS,
			"expected_logical": []int32{logicalMissing, logicalEmpty, logicalAnswer},
			"expected_next":    []string{rbdRequestLockNextStep(logicalMissing), rbdRequestLockNextStep(logicalEmpty), rbdRequestLockNextStep(logicalAnswer)},
			"blocklist_before": blocklistBefore, "blocklist_after": blocklistAfter})
		// Release as librbd's PreReleaseRequest and ReleaseRequest do: close
		// the object map (unlock), unlock the header, announce ReleasedLock.
		responder.setOwning(false)
		call(t, "map_lock_unlock_go", mapObject, "lock", "unlock", cephmsgr.OSDCallWrite, rbdLockUnlockInput(""))
		mapUnlocked = true
		call(t, "lock_unlock_go", header, "lock", "unlock", cephmsgr.OSDCallWrite, rbdLockUnlockInput(cookie))
		headerUnlocked = true
		e := goNotify(t, "notify_released_lock", rbdLockNotify(rbdNotifyReleasedLock, goID))
		if len(replyFrom(t, e, nativeOwner)) != 0 || len(replyFrom(t, e, goID)) != 0 {
			t.Fatal("ReleasedLock acknowledgements are not empty", e.Replies)
		}
		evidence.Timings["request_to_go_release"] = time.Since(answeredAt).String()
		ownNotification(t, mark, "own ReleasedLock", rbdNotifyReleasedLock)
		acquired := waitNotification(t, mark, "native AcquiredLock", func(n rbdLockNotification) bool {
			return n.Op == rbdNotifyAcquiredLock && n.NotifierGlobalID == nativeGID
		})
		if acquired.Client != nativeOwner || acquired.AckHex != "" || acquired.AckError != "" {
			t.Fatal("native AcquiredLock differs", acquired)
		}
		p := waitPhase(t, "reacquired")
		checkWrites(t, "reacquire", p.Writes, "reacquire", plan.ReacquireWrites)
		apply("reacquire", plan.ReacquireWrites)
		// The write could not complete before Go's release, which followed the
		// omitted acknowledgement's notify timeout; once Go released, librbd
		// reacquired without waiting for its client_notify_timeout retry. The
		// intervals are bounds, not measurements of librbd's retry timers.
		evidence.Timings["native_reacquire_write"] = time.Duration(p.WriteNS).String()
		evidence.Timings["go_release_to_native_acquired"] = (time.Duration((acquired.AfterMS - answeredAtMS) * float64(time.Millisecond))).String()
		if time.Duration(p.WriteNS) < rbdNotifyTimeout-100*time.Millisecond || acquired.AfterMS-answeredAtMS >= float64(rbdRequestLockRetry.Milliseconds()) {
			t.Fatal("native write timing differs from the omitted acknowledgement and the prompt handoff", time.Duration(p.WriteNS), acquired.AfterMS-answeredAtMS)
		}
		events, _ := responder.snapshot()
		if n := len(slices.DeleteFunc(slices.Clone(events[mark:]), func(n rbdLockNotification) bool {
			return n.Op != rbdNotifyRequestLock || n.NotifierGlobalID != nativeGID
		})); n != 3 {
			t.Fatal("native librbd asked for the lock other than three times", n)
		}
		out, info := lockInfo(t, "lock_get_info_native_reacquired", header)
		sameHex(t, "reacquired", p.HeaderLock, header, "lock", "get_info", rbdLockGetInfoInput(), out)
		if len(info.Lockers) != 1 || uint64(info.Lockers[0].NameNumber) != nativeGID || info.Lockers[0].Cookie != rbdLockCookie(nativeOwner.Handle) {
			t.Fatal("native librbd does not hold the lock again", info)
		}
		mapOut, mapInfo := lockInfo(t, "map_lock_get_info_native_reacquired", mapObject)
		sameHex(t, "reacquired", p.MapLock, mapObject, "lock", "get_info", rbdLockGetInfoInput(), mapOut)
		if len(mapInfo.Lockers) != 1 || uint64(mapInfo.Lockers[0].NameNumber) != nativeGID {
			t.Fatal("native librbd did not lock the object map again", mapInfo)
		}
		if !p.IsOwner || len(p.Owners) != 1 || p.Owners[0].Mode != rbdLockModeExclusive || p.Owners[0].Owner != nativeLegacy || p.Lockers.Empty || len(p.Lockers.Lockers) != 1 || p.Lockers.Lockers[0].Cookie != rbdLockCookie(nativeOwner.Handle) || p.Flags != 0 {
			t.Fatal("native librbd does not report the reacquired lock", p.IsOwner, p.Owners, p.Lockers)
		}
		raw := readRaw(t, "object_map_read_native_reacquired", mapObject)
		if hex.EncodeToString(raw) != p.MapRaw.Hex {
			t.Fatal("Go object-map read differs from native librados after the reacquire")
		}
		objectMap(t, "native_reacquired_raw", raw, true, 1, 1, 1, 1, 0)
		diffObjects(t, "reacquired", p.Diff, 0, 1, 2, 3)
		// librbd reads through its object map while it owns the lock: an
		// object the loaded map called absent would read as zeros.
		for i, ext := range plan.GoWrites {
			sum := sha256.Sum256(rbdLockPattern(token, "go", ext.Offset, ext.Length))
			if p.GoExtents[i].SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatal("native lock owner reads the Go extent differently (stale object map?)")
			}
		}
		step("native_reacquired", map[string]any{"request_lock": requested, "first_request": first, "second_request": second, "acquired_lock": acquired, "write_ns": p.WriteNS})
		t.Logf("librbd asked with %s, Go released, librbd reacquired with %s; its write took %v", requested.PayloadHex, acquired.PayloadHex, time.Duration(p.WriteNS))
	})
	if t.Failed() {
		return
	}

	var final *nativeRBDLock
	t.Run("object_map_check", func(t *testing.T) {
		mark := responder.mark()
		proceed(t, 4)
		select {
		case <-controlDone:
		case <-time.After(90 * time.Second):
			t.Fatal("native RBD lock action did not complete")
		}
		if controlErr != nil {
			t.Fatal("native RBD lock action", controlErr)
		}
		result := readNative(t, "lock")
		final = checkNative(t, "lock", result)
		if final.NativeGlobalID != nativeGID || len(final.Phases) != 5 {
			t.Fatal("native RBD lock receipt differs", final.NativeGlobalID, len(final.Phases))
		}
		closed, check := final.Phases[4], final.Check
		evidence.Check = check
		// The close released the lock: ReleasedLock from the native owner;
		// the check then took and gave back the lock in its own client. Both
		// native processes waited for their notifications to complete, but
		// the Go watcher may still be waiting for the OSD's replies to its
		// acknowledgements: the verdict settles on the notify IDs received
		// since the mark.
		after, err := settleRBDLockCloseCheck(ctx, responder, mark, nativeOwner, gid, nativeGID)
		if err != nil {
			t.Fatal(err)
		}
		if !closed.Lockers.Empty || closed.Flags != 0 {
			t.Fatal("closed image is still locked or flagged", closed.Lockers, closed.Flags)
		}
		for _, l := range []nativeRBDWriteClassCall{closed.HeaderLock, closed.MapLock} {
			if info, err := decodeRBDLockInfo(mustHex(t, l.OutputHex)); err != nil || len(info.Lockers) != 0 {
				t.Fatal("closed image keeps a locker", l.Object, info, err)
			}
		}
		// rbd object-map check found nothing to invalidate.
		if check.ReturnCode != 0 || check.Stdout != "" || check.Stderr != "" || final.Flags != 0 {
			t.Fatalf("rbd object-map check differs: %+v flags %d", check, final.Flags)
		}
		if final.MapRaw.Hex != closed.MapRaw.Hex {
			t.Fatal("the object-map check changed the object map")
		}
		raw := readRaw(t, "object_map_read_final", mapObject)
		if hex.EncodeToString(raw) != final.MapRaw.Hex {
			t.Fatal("Go object-map read differs from the final native read")
		}
		objectMap(t, "final_raw", raw, true, 1, 1, 1, 1, 0)
		out := call(t, "object_map_load_final", mapObject, "rbd", "object_map_load", cephmsgr.OSDCallRead, nil)
		sameHex(t, "final", final.ClassCalls[7], mapObject, "rbd", "object_map_load", nil, out)
		objectMap(t, "final_load", out, false, 1, 1, 1, 1, 0)
		diffObjects(t, "closed", closed.Diff, 0, 1, 2, 3)
		diffObjects(t, "final", final.Diff, 0, 1, 2, 3)
		if !final.Lockers.Empty || len(final.Watchers) != 1 || final.Watchers[0].ID != gid || final.Watchers[0].Cookie != w.Cookie() {
			t.Fatal("final native observation differs (lockers, only the Go watch)", final.Lockers, final.Watchers)
		}
		// Native librbd and librados read every writer's bytes; Go reads the
		// same objects.
		v := views(t, final)
		sum := sha256.Sum256(expectedHead)
		evidence.ExpectedHeadSHA = hex.EncodeToString(sum[:])
		if !bytes.Equal(v["image_head"], expectedHead) {
			t.Fatal("native librbd head read differs from the setup, owner, Go and reacquire writes")
		}
		for i, o := range final.Objects {
			got := readRaw(t, fmt.Sprintf("final_read_%d", i), o.Name)
			if o.Head.Exists != (got != nil) || o.Head.Exists && !bytes.Equal(v["objects_head"][o.Head.Offset:o.Head.Offset+o.Head.Size], got) {
				t.Fatalf("native librados object %d differs from the Go read", i)
			}
			if want := uint64(i) < 4; o.Head.Exists != want {
				t.Fatalf("object %d existence %v, want %v", i, o.Head.Exists, want)
			}
		}
		if got := v["objects_head"][final.Objects[2].Head.Offset : final.Objects[2].Head.Offset+final.Objects[2].Head.Size]; !bytes.Equal(got, goData[2]) {
			t.Fatal("native librados reads object 2 differently from the Go write")
		}
		evidence.Timings["object_map_check"] = time.Duration(check.ElapsedNS).String()
		evidence.Timings["native_close"] = time.Duration(closed.CloseNS).String()
		step("object_map_check", map[string]any{"check": check, "check_client": after[1].Client, "flags": final.Flags, "diff": final.Diff})
		t.Logf("rbd object-map check: exit %d in %v as client.%d; object map %s", check.ReturnCode, time.Duration(check.ElapsedNS), after[1].Client.GID, final.MapRaw.Hex)
	})
	if t.Failed() {
		return
	}

	t.Run("cleanup_state", func(t *testing.T) {
		stopResponder()
		events, failure := responder.snapshot()
		if failure != nil {
			t.Fatal("header watch responder", failure)
		}
		drain, stop := context.WithTimeout(ctx, 50*time.Millisecond)
		if event, err := w.Next(drain); err == nil {
			t.Fatal("unacknowledged header notification left", event.NotifyID, hex.EncodeToString(event.Payload))
		}
		stop()
		unwatch, err := w.Unwatch(ctx, hr.Epoch)
		record("lock_watch_unwatch", hr, watchRequest, unwatch, err)
		if err != nil {
			t.Fatal("Go header unwatch", err)
		}
		watching = false
		if watchers := listWatchers(t, "list_watchers_released", header); len(watchers) != 0 {
			t.Fatal("header watchers left", watchers)
		}
		headerOut, info := lockInfo(t, "lock_get_info_released", header)
		mapOut, mapInfo := lockInfo(t, "map_lock_get_info_released", mapObject)
		if len(info.Lockers) != 0 || len(mapInfo.Lockers) != 0 {
			t.Fatal("locks left after the protocol", info, mapInfo)
		}
		released := checkNative(t, "observe-released", native(t, "observe-released"))
		sameHex(t, "observe-released", released.ClassCalls[5], header, "lock", "get_info", rbdLockGetInfoInput(), headerOut)
		sameHex(t, "observe-released", released.ClassCalls[6], mapObject, "lock", "get_info", rbdLockGetInfoInput(), mapOut)
		if !released.Lockers.Empty || len(released.Watchers) != 0 || released.Flags != 0 || released.MapRaw.Hex != final.MapRaw.Hex {
			t.Fatal("native observation after the Go cleanup differs", released.Lockers, released.Watchers, released.Flags)
		}
		if !bytes.Equal(views(t, released)["image_head"], expectedHead) {
			t.Fatal("native head read changed after the Go cleanup")
		}
		// Native librados reads the Go id object as set_id wrote it, at the
		// version of Go's first compound (the refused repeat changed nothing).
		if g := released.SetIDGo; g == nil || g.Object != setIDObject || !g.View.Exists || g.View.Hex != hex.EncodeToString(rbdString(setIDImage)) || g.View.Version != setIDVersion ||
			g.GetID.Code != 0 || g.GetID.OutputHex != g.View.Hex {
			t.Fatalf("native observation of the Go id object differs: %+v (Go version %d)", released.SetIDGo, setIDVersion)
		}
		ops := map[uint32]int{}
		for _, n := range events {
			ops[n.Op]++
		}
		responder.mu.Lock()
		pingErrors := slices.Clone(responder.pingErrors)
		responder.mu.Unlock()
		if len(pingErrors) != 0 {
			t.Fatal("Go header watch pings failed", pingErrors)
		}
		step("cleanup", map[string]any{"notifications_by_op": ops, "notifications": len(events)})
		t.Logf("%d header notifications acknowledged (%v by op); no Go watch or lock left", len(events), ops)
	})
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
