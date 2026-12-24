package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// osdRoleClientAdmitted asks the fixture whether this run admits the
// osd-role-client-traffic capability.
func osdRoleClientAdmitted(t *testing.T, ctx context.Context, controlDir string) bool {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-role-client-admission", "osd-role-client-admission-completed", "osd-role-client"); err != nil {
		t.Fatal("OSD role client admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-role-client-admission.json"))
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != "osd-role-client" {
		t.Fatal("OSD role client admission receipt:", err, string(data))
	}
	return answer.Admitted
}

// osdMapStore keeps every OSDMap blob the Go daemon's MON session
// delivered, so the consumer can share maps as a stock OSD does.
type osdMapStore struct {
	mu          sync.Mutex
	changed     chan struct{}
	fsid        [16]byte
	full, inc   map[uint32][]byte
	oldest, top uint32
}

func (s *osdMapStore) drain(ctx context.Context, daemon *osd.Daemon) {
	for {
		m, err := daemon.Monitor(ctx)
		if err != nil {
			return
		}
		for {
			in, err := m.Next(ctx)
			if err != nil {
				break
			}
			if in.OSDMap == nil {
				continue
			}
			s.mu.Lock()
			for _, b := range in.OSDMap.FullMaps {
				s.full[b.Epoch] = bytes.Clone(b.Data)
			}
			for _, b := range in.OSDMap.IncrementalMaps {
				s.inc[b.Epoch] = bytes.Clone(b.Data)
			}
			if in.OSDMap.NewestMap > s.top {
				s.top = in.OSDMap.NewestMap
			}
			if s.oldest == 0 || in.OSDMap.OldestMap < s.oldest {
				s.oldest = in.OSDMap.OldestMap
			}
			close(s.changed)
			s.changed = make(chan struct{})
			s.mu.Unlock()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (s *osdMapStore) newest() uint32 { s.mu.Lock(); defer s.mu.Unlock(); return s.top }

func (s *osdMapStore) until(t *testing.T, bound time.Duration, what string, ok func() bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		s.mu.Lock()
		done, changed := ok(), s.changed
		s.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("MON session: %s not seen within %v", what, bound)
		}
	}
}

// share builds the maps after epoch from, as OSDService::build_incremental_map_msg
// does: incrementals where held, else the full map, at most 40 maps.
func (s *osdMapStore) share(from uint32) (osd.MapShare, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := osd.MapShare{FSID: s.fsid, OldestMap: s.oldest, NewestMap: s.top}
	if from >= s.top {
		return out, false
	}
	for e := from + 1; e <= s.top && e-from <= 40; e++ {
		if data, ok := s.inc[e]; ok {
			out.IncrementalMaps = append(out.IncrementalMaps, cephmaps.OSDBlob{Epoch: e, Data: data})
		} else if data, ok := s.full[e]; ok {
			out.FullMaps = append(out.FullMaps, cephmaps.OSDBlob{Epoch: e, Data: data})
		} else {
			return out, false
		}
	}
	return out, true
}

// osdClientObject is one object of the consumer's in-memory store.
type osdClientObject struct {
	data    []byte
	version uint64
	mtime   [2]uint32
}

type osdClientWatcher struct {
	session *osd.PeerSession
	gid     uint64
	cookie  uint64
}

type osdClientNotify struct {
	object   string
	notifier *osd.PeerSession
	cookie   uint64
	waiting  map[cephosd.NotifyIdentity]bool
	replies  []cephosd.NotifyReply
}

// osdClientRecord is one operation the consumer received.
type osdClientRecord struct {
	Entity     string
	PeerType   uint8
	Generation uint64
	Version    uint16
	Object     string
	Codes      []uint16
	MapEpoch   uint32
	Retry      int32
	ReqID      osd.ReqID
	Result     int32
	Features   uint64
	AllowAll   bool
}

// osdClientConsumer is the test's OSD: it executes the data, watch, notify
// and copy-get operations of its pool in memory, answers MCommand, backs off
// one object once and shares maps with a peer whose operation carried an
// older epoch. The library sends nothing on its own.
type osdClientConsumer struct {
	t        *testing.T
	ctx      context.Context
	maps     *osdMapStore
	backoff  string
	command  []byte
	mu       sync.Mutex
	changed  chan struct{}
	objects  map[string]*osdClientObject
	watchers map[string][]osdClientWatcher
	notifies map[uint64]*osdClientNotify
	nextID   uint64
	sessions []osd.PeerIdentity
	records  []osdClientRecord
	commands []string
	failures []string
	// Backoff state for the backoff object.
	blocked, acked, unblocked bool
	blockRange                osd.ClientBackoff
	// Map shares sent, per session generation.
	shared     map[uint64]uint32
	shares     []string
	ackSession uint64
}

func (c *osdClientConsumer) signal() { close(c.changed); c.changed = make(chan struct{}) } // mu held

func (c *osdClientConsumer) fail(format string, args ...any) {
	c.mu.Lock()
	c.failures = append(c.failures, fmt.Sprintf(format, args...))
	c.signal()
	c.mu.Unlock()
}

func (c *osdClientConsumer) serve(l *osd.PeerListener) {
	for {
		s, err := l.Accept(c.ctx)
		if err != nil {
			return
		}
		c.mu.Lock()
		c.sessions = append(c.sessions, s.Identity())
		c.signal()
		c.mu.Unlock()
		go c.session(s)
	}
}

func (c *osdClientConsumer) session(s *osd.PeerSession) {
	for {
		m, err := s.Next(c.ctx)
		if err != nil {
			c.mu.Lock()
			for object, list := range c.watchers {
				c.watchers[object] = slices.DeleteFunc(list, func(w osdClientWatcher) bool { return w.session == s })
			}
			c.mu.Unlock()
			return
		}
		switch {
		case m.ClientOp != nil:
			c.operation(s, m.ClientOp)
		case m.Backoff != nil:
			c.backoffAck(s, m.Backoff)
		case m.Command != nil:
			c.mu.Lock()
			c.commands = append(c.commands, strings.Join(m.Command.Command, " "))
			c.signal()
			c.mu.Unlock()
			if err := m.Command.Reply(c.ctx, 0, "", c.command); err != nil {
				c.fail("command reply: %v", err)
			}
		}
	}
}

func (c *osdClientConsumer) key(op *osd.ClientOp) string {
	return fmt.Sprintf("%d/%s/%s/%s", op.Locator.Pool, op.Locator.Namespace, op.Locator.Key, op.Object)
}

// osdCopyGet is the object_copy_data_t 8/5 of one complete chunk
// (ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc object_copy_data_t::encode,
// object_copy_cursor_t::encode): no user attributes, omap or snapshots and
// no digests, the cursor complete at the object's size.
func osdCopyGet(o *osdClientObject) []byte {
	e := wire.Encoder{}
	e.U64(uint64(len(o.data)))
	e.U32(o.mtime[0])
	e.U32(o.mtime[1])
	e.U32(0) // attrs
	e.Bytes(o.data)
	e.Bytes(nil) // omap_data
	cursor := wire.Encoder{}
	cursor.U8(1) // attr_complete
	cursor.U64(uint64(len(o.data)))
	cursor.U8(1)      // data_complete
	cursor.String("") // omap_offset
	cursor.U8(1)      // omap_complete
	e.Struct(1, 1, cursor.Data)
	e.Bytes(nil) // omap_header
	e.U32(0)     // snaps
	e.U64(0)     // snap_seq
	e.U32(0)     // flags
	e.U32(0)     // data_digest
	e.U32(0)     // omap_digest
	e.U32(0)     // reqids
	e.U64(0)     // truncate_seq
	e.U64(0)     // truncate_size
	e.U32(0)     // reqid_return_codes
	out := wire.Encoder{}
	out.Struct(8, 5, e.Data)
	return out.Data
}

const osdOpCopyGet uint16 = 0x121e // __CEPH_OSD_OP(RD, DATA, 30), include/rados.h

func (c *osdClientConsumer) operation(s *osd.PeerSession, op *osd.ClientOp) {
	id := s.Identity()
	epoch := c.maps.newest()
	// Share newer maps first, as OSDService::maybe_share_map does before
	// the operation is handled.
	c.mu.Lock()
	sharedTo := c.shared[id.Generation]
	c.mu.Unlock()
	if op.MapEpoch < epoch && sharedTo < epoch {
		if share, ok := c.maps.share(max(op.MapEpoch, sharedTo)); ok {
			if err := s.SendOSDMap(c.ctx, share); err != nil {
				c.fail("map share to %s: %v", id.Entity, err)
			} else {
				c.mu.Lock()
				c.shared[id.Generation] = share.NewestMap
				c.shares = append(c.shares, fmt.Sprintf("%s %d..%d", id.Entity, max(op.MapEpoch, sharedTo)+1, share.NewestMap))
				c.signal()
				c.mu.Unlock()
			}
		}
	}
	record := osdClientRecord{Entity: id.Entity, PeerType: id.PeerType, Generation: op.Generation, Version: op.Version, Object: op.Object,
		MapEpoch: op.MapEpoch, Retry: op.RetryAttempt, ReqID: op.EffectiveReqID, Features: id.Features, AllowAll: id.Caps.AllowAll}
	for _, o := range op.Operations {
		record.Codes = append(record.Codes, o.Code)
	}
	key := c.key(op)
	c.mu.Lock()
	if op.Object == c.backoff && !c.blocked {
		c.blocked = true
		cursor := cephosd.PGCursor{Key: op.Locator.Key, Object: op.Object, Namespace: op.Locator.Namespace, Snap: cephosd.NoSnap, Hash: op.Hash, Pool: op.Locator.Pool}
		c.blockRange = osd.ClientBackoff{PG: op.PG, Shard: op.Shard, MapEpoch: epoch, Op: cephosd.BackoffBlock, ID: 1, Begin: cursor, End: cursor}
		block := c.blockRange
		record.Result = 1 // held, not answered
		c.records = append(c.records, record)
		c.signal()
		c.mu.Unlock()
		if err := s.SendBackoff(c.ctx, block); err != nil {
			c.fail("backoff block: %v", err)
		}
		return
	}
	var result int32
	var after []func()
	replies := make([]cephosd.ReplyOperation, len(op.Operations))
	object := c.objects[key]
	stamp := [2]uint32{op.MTimeSeconds, op.MTimeNanoseconds}
	wrote := false
	for i, o := range op.Operations {
		r := cephosd.ReplyOperation{Code: o.Code, Flags: o.Flags, Union: o.Union}
		offset, length := binary.LittleEndian.Uint64(o.Union[0:8]), binary.LittleEndian.Uint64(o.Union[8:16])
		switch o.Code {
		case ceph.OSDOpWriteFull:
			object = &osdClientObject{data: bytes.Clone(o.Payload), version: versionOf(object), mtime: stamp}
			wrote = true
		case ceph.OSDOpWrite:
			if object == nil {
				object = &osdClientObject{}
			}
			if end := offset + uint64(len(o.Payload)); end > uint64(len(object.data)) {
				object.data = append(object.data, make([]byte, end-uint64(len(object.data)))...)
			}
			copy(object.data[offset:], o.Payload)
			object.mtime = stamp
			wrote = true
		case ceph.OSDOpRead, ceph.OSDOpStat, osdOpCopyGet:
			if object == nil {
				r.Result = -2 // ENOENT
				break
			}
			switch o.Code {
			case ceph.OSDOpRead:
				end := uint64(len(object.data))
				if length != 0 && offset+length < end {
					end = offset + length
				}
				if offset < end {
					r.Output = bytes.Clone(object.data[offset:end])
				}
			case ceph.OSDOpStat:
				e := wire.Encoder{}
				e.U64(uint64(len(object.data)))
				e.U32(object.mtime[0])
				e.U32(object.mtime[1])
				r.Output = e.Data
			default:
				r.Output = osdCopyGet(object)
			}
		case ceph.OSDOpDelete:
			if object == nil {
				r.Result = -2
				break
			}
			object, wrote = nil, true
		case ceph.OSDOpWatch:
			cookie, action := binary.LittleEndian.Uint64(o.Union[0:8]), o.Union[16]
			if object == nil {
				r.Result = -2
				break
			}
			switch action {
			case cephosd.WatchRegister, cephosd.WatchReconnect:
				if !slices.ContainsFunc(c.watchers[key], func(w osdClientWatcher) bool { return w.session == s && w.cookie == cookie }) {
					c.watchers[key] = append(c.watchers[key], osdClientWatcher{session: s, gid: id.GlobalID, cookie: cookie})
				}
			case cephosd.WatchUnwatch:
				c.watchers[key] = slices.DeleteFunc(c.watchers[key], func(w osdClientWatcher) bool { return w.session == s && w.cookie == cookie })
			case cephosd.WatchPing:
			default:
				r.Result = -22
			}
		case ceph.OSDOpNotify:
			if object == nil {
				r.Result = -2
				break
			}
			d := wire.NewDecoder(o.Payload)
			d.U32() // protocol
			d.U32() // timeout
			payload := d.Bytes()
			if d.Err() != nil {
				r.Result = -22
				break
			}
			c.nextID++
			notifyID := c.nextID
			n := &osdClientNotify{object: key, notifier: s, cookie: binary.LittleEndian.Uint64(o.Union[0:8]), waiting: map[cephosd.NotifyIdentity]bool{}}
			c.notifies[notifyID] = n
			watchers := slices.Clone(c.watchers[key])
			for _, w := range watchers {
				n.waiting[cephosd.NotifyIdentity{GlobalID: w.gid, Cookie: w.cookie}] = true
			}
			e := wire.Encoder{}
			e.U64(notifyID)
			r.Output = e.Data
			notifier := id.GlobalID
			after = append(after, func() {
				for _, w := range watchers {
					if err := w.session.SendWatchNotify(c.ctx, cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Cookie: w.cookie,
						Version: versionOf(object), NotifyID: notifyID, Payload: bytes.Clone(payload), NotifierGlobalID: notifier}); err != nil {
						c.fail("notify to watcher: %v", err)
					}
				}
				c.completeNotify(notifyID)
			})
		case ceph.OSDOpNotifyAck:
			d := wire.NewDecoder(o.Payload)
			notifyID, cookie := d.U64(), d.U64()
			reply := d.Bytes()
			if d.Err() != nil {
				r.Result = -22
				break
			}
			if n := c.notifies[notifyID]; n != nil {
				who := cephosd.NotifyIdentity{GlobalID: id.GlobalID, Cookie: cookie}
				if n.waiting[who] {
					delete(n.waiting, who)
					n.replies = append(n.replies, cephosd.NotifyReply{NotifyIdentity: who, Data: bytes.Clone(reply)})
					c.ackSession = id.Generation
					after = append(after, func() { c.completeNotify(notifyID) })
				}
			}
		default:
			r.Result = -95 // EOPNOTSUPP
		}
		replies[i] = r
		if r.Result < 0 {
			result = r.Result
			break
		}
	}
	if result == 0 && wrote {
		if object != nil {
			object.version = versionOf(c.objects[key]) + 1
			c.objects[key] = object
		} else {
			delete(c.objects, key)
		}
	}
	userVersion := versionOf(c.objects[key])
	record.Result = result
	c.records = append(c.records, record)
	c.signal()
	c.mu.Unlock()
	flags := uint64(op.Flags)&^(cephosd.FlagAck|cephosd.FlagOnDisk|cephosd.FlagOnNVRAM) | cephosd.FlagAck | cephosd.FlagOnDisk
	reply := osd.ClientOpReply{Object: op.Object, PG: op.PG, Flags: flags, Result: result, MapEpoch: epoch,
		ReplayVersion: osdclient.Version{Epoch: epoch, Version: userVersion}, BadReplayVersion: osdclient.Version{Epoch: epoch, Version: userVersion},
		UserVersion: userVersion, RetryAttempt: op.RetryAttempt, Operations: replies}
	if err := op.Reply(c.ctx, reply); err != nil {
		c.fail("reply to %s %v: %v", id.Entity, record.Codes, err)
		return
	}
	for _, f := range after {
		f()
	}
}

func versionOf(o *osdClientObject) uint64 {
	if o == nil {
		return 0
	}
	return o.version
}

// completeNotify sends NOTIFY_COMPLETE to the notifier once every watcher
// acknowledged.
func (c *osdClientConsumer) completeNotify(id uint64) {
	c.mu.Lock()
	n := c.notifies[id]
	if n == nil || len(n.waiting) != 0 {
		c.mu.Unlock()
		return
	}
	delete(c.notifies, id)
	replies := slices.Clone(n.replies)
	c.mu.Unlock()
	if err := n.notifier.SendWatchNotify(c.ctx, cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Cookie: n.cookie,
		NotifyID: id, Replies: replies}); err != nil {
		c.fail("notify completion: %v", err)
	}
}

func (c *osdClientConsumer) backoffAck(s *osd.PeerSession, b *osd.ClientBackoff) {
	c.mu.Lock()
	if !c.blocked || c.acked || b.Op != cephosd.BackoffAckBlock || b.ID != c.blockRange.ID {
		c.failures = append(c.failures, fmt.Sprintf("unexpected backoff %+v", *b))
		c.signal()
		c.mu.Unlock()
		return
	}
	c.acked = true
	unblock := c.blockRange
	unblock.Op = cephosd.BackoffUnblock
	c.signal()
	c.mu.Unlock()
	if err := s.SendBackoff(c.ctx, unblock); err != nil {
		c.fail("backoff unblock: %v", err)
		return
	}
	c.mu.Lock()
	c.unblocked = true
	c.signal()
	c.mu.Unlock()
}

// osdClientResult is the osdclient oracle's report
// (tools/osd_pool_mode_osdclient_oracle.py).
type osdClientResult struct {
	Client struct {
		Source    stockCopySource
		WriteFull int    `json:"write_full"`
		Write     int    `json:"write"`
		ReadCode  int    `json:"read_code"`
		Read      string `json:"read"`
		Stat      struct {
			Code  int    `json:"code"`
			Size  uint64 `json:"size"`
			MTime int64  `json:"mtime"`
		} `json:"stat"`
		MissingReadCode int     `json:"missing_read_code"`
		BackoffWrite    int     `json:"backoff_write"`
		BackoffSeconds  float64 `json:"backoff_seconds"`
		BackoffReadCode int     `json:"backoff_read_code"`
		BackoffRead     string  `json:"backoff_read"`
		Watch           int     `json:"watch"`
		Notify          int     `json:"notify"`
		NotifyReplies   []struct {
			GID    uint64 `json:"gid"`
			Cookie uint64 `json:"cookie"`
			Data   string `json:"data"`
		} `json:"notify_replies"`
		NotifyMissed []any  `json:"notify_missed"`
		WatchCookie  uint64 `json:"watch_cookie"`
		WatchSeen    []struct {
			NotifyID uint64 `json:"notify_id"`
			Cookie   uint64 `json:"cookie"`
			Notifier uint64 `json:"notifier"`
			Payload  string `json:"payload"`
			AckCode  int    `json:"ack_code"`
		} `json:"watch_seen"`
		Unwatch     int   `json:"unwatch"`
		WatchErrors []any `json:"watch_errors"`
		Command     struct {
			Code   int    `json:"code"`
			Output string `json:"output"`
			Status string `json:"status"`
		} `json:"command"`
		EpochBump  int `json:"epoch_bump"`
		StaleStats int `json:"stale_stats"`
		StaleStat  struct {
			Code int    `json:"code"`
			Size uint64 `json:"size"`
		} `json:"stale_stat"`
		CopyFrom     int    `json:"copy_from"`
		CopyStderr   string `json:"copy_stderr"`
		CopyReadCode int    `json:"copy_read_code"`
		CopyRead     string `json:"copy_read"`
		CopyRemove   int    `json:"copy_remove"`
		Remove       int    `json:"remove"`
		RemovedStat  struct {
			Code int `json:"code"`
		} `json:"removed_stat"`
		SharedMaps   int        `json:"shared_maps"`
		SharedEpochs [][]uint32 `json:"shared_epochs"`
	} `json:"osd_client"`
}

// TestCephOSDRoleClientTrafficIntegration runs a Go OSD daemon for an extra
// OSD identity on the disposable one-OSD fixture, makes it the only OSD of
// a pool of its own, and sends it client operation traffic from stock
// peers: librados (the osdclient owned-pool oracle) and the stock osd.0's
// Objecter. The test is the OSD: its consumer executes every operation in
// memory and decides every reply; the library delivers the decoded
// operations and sends what the consumer gives it.
//
// Placement. The test creates osd.<id> (`osd new`, a key with the stock OSD
// caps), binds public, cluster and heartbeat listeners on the host address
// the fixture reaches and boots it as the part-1 test does (heartbeat
// pings from osd.0 are answered). It adds osd.<id> under a CRUSH root of
// its own, a replicated rule on that root with OSD failure domain (the
// fixture's CRUSH map has no host type), a pool on that rule
// (one PG, autoscaling off) whose acting primary must be osd.<id>, and a
// second pool on the fixture's default rule whose primary is osd.0.
//
// Stock librados. The oracle's handles connect to the Go public listener
// as client.test under the stock client policy: the consumer must see
// MOSDOp 9 (the session negotiated SERVER_SQUID), and the oracle must see
// the replies: WRITEFULL then WRITE at an offset (the merged bytes read
// back), STAT (size), READ of a missing object (-ENOENT) and DELETE (a
// later STAT -ENOENT). A write to the backoff object is answered by
// MOSDBackoff BLOCK for that object; the client's ACK_BLOCK must arrive and
// be answered by UNBLOCK, after which the Objecter must resend the write
// (retry attempt 1), which is answered. A watch on the object from one
// handle and a notify from another: the consumer replies to NOTIFY with the
// notify ID, sends MWatchNotify NOTIFY to the watcher, which acknowledges
// with NOTIFY_ACK, and then MWatchNotify NOTIFY_COMPLETE with the reply to
// the notifier, whose librados call must return the watcher's reply. An
// OSD command (MCommand) is answered with MCommandReply and its output
// must reach rados_osd_command. After the oracle raised the OSDMap epoch
// through the MON, its first handle's next operation carries the older
// epoch; the consumer shares the newer maps with MOSDMap built from the
// blobs its MON session delivered, and the handle's messenger log must show
// osd_map from osd.<id>.
//
// Stock OSD objecter. The oracle copies the object into the stock pool with
// COPY_FROM; osd.0's Objecter then opens a public session to the Go OSD as
// osd.0 and reads the object with COPY_GET, which the consumer answers with
// a complete object_copy_data_t; the copy's bytes must read back from the
// stock pool.
//
// Identity beside every message: every operation's session identity (the
// entity, its peer type, negotiated features and caps) is recorded and
// checked against the stock peer that sent it.
//
// Not verified here: an erasure-coded shard rewrite (the Go OSD never
// rewrites a shard; a peer without SERVER_TENTACLE gets the shard as sent),
// tiered pools (OSD_CACHEPOOL is not advertised), and MOSDOp 8 from a live
// peer (Tentacle peers negotiate SERVER_SQUID; MOSDOp 8 is native-vector
// evidence in internal/proto/osd.TestServerRequestDecodesNative).
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/osd/OSD.cc (ms_fast_dispatch,
// handle_command), ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc
// (do_osd_ops, _copy_some, do_copy_get),
// ceph/ceph/blob/v20.2.4/src/osd/Watch.cc,
// ceph/ceph/blob/v20.2.4/src/osdc/Objecter.cc (handle_osd_backoff,
// handle_osd_map, handle_watch_notify).
//
// The reverse path compares chunked COPY_GET data, xattrs, OMAP, size
// and mtime with stock reads and the request IDs with osd.0 history.
//
//spec:live OSD daemon client operation traffic
//spec:live OSD daemon outgoing object operations
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdroleclienttraffic key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-client-traffic
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdroleclienttraffic key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-client-traffic
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity and creates and removes its CRUSH root, rule and pools
func TestCephOSDRoleClientTrafficIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || nativeProfile().OSD != "1" {
		t.Skip("requires the disposable one-OSD fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if !osdRoleClientAdmitted(t, ctx, controlDir) {
		t.Skip("placing pools on an extra Go OSD identity requires this test alone with fixture capability osd-role-client-traffic")
	}
	base := integrationOptions(t)
	base.EnableOSD = true
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stockX, ok := before.xinfo(0)
	if stock, up := before.osd(0); !up || stock.Up != 1 || !ok || stockX.Features == 0 {
		t.Fatal("the stock osd.0 is not up with features in the native map")
	}

	// Names this test owns; a leftover from an earlier run fails the test.
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	tag := fmt.Sprintf("%x", suffix)
	root, rule := "ceph-msgr-go-root-"+tag, "ceph-msgr-go-rule-"+tag
	goPool, stockPool := "ceph-msgr-go-osd-"+tag, "ceph-msgr-stock-osd-"+tag

	// Cleanup, in order, each step on its own bound and error.
	var cleanups []func(context.Context) error
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			if err := cleanups[i](cleanup); err != nil {
				t.Error("cleanup:", err)
			}
			stop()
		}
	}()
	mon := func(ctx context.Context, command map[string]any) error {
		encoded, err := json.Marshal(command)
		if err != nil {
			return err
		}
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
		if err == nil && result.Code != 0 {
			err = fmt.Errorf("code %d %q", result.Code, result.Message)
		}
		if err != nil {
			return fmt.Errorf("%v: %w", command["prefix"], err)
		}
		return nil
	}

	// The identity.
	uuid := randomUUID(t)
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	cleanups = append(cleanups, func(ctx context.Context) error {
		if dump := osdRoleDump(t, ctx, admin); func() bool { e, ok := dump.osd(id); return ok && e.Up == 1 }() {
			if err := mon(ctx, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}}); err != nil {
				return err
			}
		}
		if err := mon(ctx, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true}); err != nil {
			return err
		}
		if _, ok := osdRoleDump(t, ctx, admin).osd(id); ok {
			return fmt.Errorf("%s is still in the native map after purge", entity)
		}
		return nil
	})
	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity,
		"caps": []string{"mon", "allow profile osd", "mgr", "allow profile osd", "osd", "allow *"}, "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("OSD credential", err)
	}
	key, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}

	// Listeners on the host address the fixture reaches.
	var localMu sync.Mutex
	var hostAddress netip.Addr
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				if !hostAddress.IsValid() {
					hostAddress = tcp.AddrPort().Addr().Unmap()
				}
				localMu.Unlock()
			}
		}
		return conn, err
	}
	probe, err := dial(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach a MON", err)
	}
	_ = probe.Close()
	localMu.Lock()
	address := hostAddress
	localMu.Unlock()
	var nonceBytes [4]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatal(err)
	}
	nonce := binary.LittleEndian.Uint32(nonceBytes[:])&0x3fffffff | 1
	bind := func(name string) (net.Listener, ceph.Address) {
		l, err := net.Listen("tcp4", net.JoinHostPort(address.String(), "0"))
		if err != nil {
			t.Fatal(name, err)
		}
		return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	publicListener, public := bind("public")
	defer cleanuptest.Close(publicListener)
	clusterListener, cluster := bind("cluster")
	defer cleanuptest.Close(clusterListener)
	backListener, back := bind("heartbeat back")
	defer cleanuptest.Close(backListener)
	frontListener, front := bind("heartbeat front")
	defer cleanuptest.Close(frontListener)
	t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)

	daemon, err := osd.Dial(ctx, osd.Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
		ServiceTicketTTL: ttl, DialContext: dial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(daemon)
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating OSD secrets", err)
	}
	store := &osdMapStore{changed: make(chan struct{}), fsid: fsid, full: map[uint32][]byte{}, inc: map[uint32][]byte{}}
	drainCtx, stopDrain := context.WithCancel(ctx)
	defer stopDrain()
	go store.drain(drainCtx, daemon)
	monitor, err := daemon.Monitor(ctx)
	if err != nil {
		t.Fatal("MON session", err)
	}
	if err := monitor.Subscribe(ctx, []cephmon.SubscribeItem{{What: "osdmap", Start: 1}}); err != nil {
		t.Fatal(err)
	}
	store.until(t, time.Minute, "the current OSDMap", func() bool { return store.top >= before.Epoch })

	// Heartbeat listeners answer osd.0's pings.
	start := time.Now()
	upFrom := func() uint32 { return 0 }
	advertised := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: back, osd.HeartbeatFront: front}
	for channel, bound := range map[osd.HeartbeatChannel]net.Listener{osd.HeartbeatBack: backListener, osd.HeartbeatFront: frontListener} {
		l, err := daemon.ListenHeartbeat(osd.HeartbeatListenerOptions{
			Listener: bound, Channel: channel, Addresses: []ceph.Address{advertised[channel]}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer osd.HeartbeatIdentity) error {
				if peer.Entity != "osd.0" || !peer.IdentityBound {
					return errors.New("only the stock osd.0 is expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		go (&heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: store.newest, fsid: fsid, upFrom: upFrom, start: start}).serve(ctx, l)
	}

	// The public listener carries the client traffic; the cluster listener
	// is advertised and keeps whatever it accepts.
	consumer := &osdClientConsumer{t: t, ctx: ctx, maps: store, backoff: "ceph-msgr-backoff-" + tag,
		command: []byte(`{"version":"ceph-msgr-go OSD role test"}`), changed: make(chan struct{}),
		objects: map[string]*osdClientObject{}, watchers: map[string][]osdClientWatcher{}, notifies: map[uint64]*osdClientNotify{},
		shared: map[uint64]uint32{}}
	publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{
		Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
		Authorize: func(_ context.Context, peer osd.PeerIdentity) error {
			if peer.Entity != "client.test" && peer.Entity != "osd.0" {
				return errors.New("only client.test and the stock osd.0 are expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go consumer.serve(publicPeers)
	clusterPeers, err := daemon.Cluster(osd.ClusterOptions{
		Listener: clusterListener, Addresses: []ceph.Address{cluster}, ConnectionMode: base.ConnectionMode,
		Authorize: func(context.Context, osd.ClusterIdentity) error {
			return errors.New("no cluster peer is expected")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(clusterPeers)

	// Boot.
	held := store.newest()
	if err := monitor.SendBoot(ctx, cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
		HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
		Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: stockX.Features}); err != nil {
		t.Fatal("boot", err)
	}
	osdRoleUntil(t, ctx, admin, time.Minute, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 && e.In == 1 })

	// Placement: CRUSH root and rule of this test, and two pools.
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": 0.5, "args": []string{"root=" + root}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		for _, item := range []string{entity, root} {
			if err := mon(ctx, map[string]any{"prefix": "osd crush remove", "name": item}); err != nil {
				return err
			}
		}
		return nil
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": root, "type": "osd"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
	var deleteConfig func()
	for _, pool := range []string{goPool, stockPool} {
		create := map[string]any{"prefix": "osd pool create", "pool": pool, "pg_num": 1, "pgp_num": 1, "pool_type": "replicated", "autoscale_mode": "off"}
		if pool == goPool {
			create["rule"] = rule
		}
		adminCommand(t, ctx, admin, create)
		if deleteConfig == nil {
			deleteConfig = osdRoleConfig(t, ctx, admin, "mon", "mon_allow_pool_delete", "true")
			cleanups = append(cleanups, func(context.Context) error { deleteConfig(); return nil })
		}
		cleanups = append(cleanups, func(ctx context.Context) error {
			return mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
		})
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": pool, "app": "rados"})
	}
	object := "ceph-msgr-object-" + tag
	placement := func(pool, name string) (primary int) {
		var m struct {
			Primary int `json:"acting_primary"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd map", "pool": pool, "object": name, "format": "json"}), &m); err != nil {
			t.Fatal("osd map", err)
		}
		return m.Primary
	}
	for name, want := range map[string]int{goPool + "/" + object: id, goPool + "/" + consumer.backoff: id, stockPool + "/" + object: 0} {
		pool, obj, _ := strings.Cut(name, "/")
		if got := placement(pool, obj); got != want {
			t.Fatalf("%s maps to primary osd.%d, not osd.%d", name, got, want)
		}
	}
	epoch := osdRoleDump(t, ctx, admin).Epoch
	store.until(t, time.Minute, "the epoch with the pools", func() bool { return store.top >= epoch })
	t.Logf("pools %s (primary %s) and %s (primary osd.0) at epoch %d", goPool, entity, stockPool, epoch)

	// The stock clients.
	const data, patch = "hello from stock librados", "GO"
	var got osdClientResult
	nativePoolResult(t, ctx, "osdclient", map[string]any{
		"pool": goPool, "stock_pool": stockPool, "osd": id, "object": object, "backoff_object": consumer.backoff,
		"copy_object": "ceph-msgr-copy-" + tag, "data": data, "patch": patch, "patch_offset": 6,
		"notify": "ping", "ack": "pong", "command": `{"prefix": "version"}`, "epoch_key": "ceph-msgr-epoch",
	}, &got)
	c := got.Client
	t.Logf("oracle: %+v", c)
	checkStockCopy(t, ctx, admin, daemon, id, stockPool, c.Source)

	consumer.mu.Lock()
	failures, records, sessions, commands := slices.Clone(consumer.failures), slices.Clone(consumer.records), slices.Clone(consumer.sessions), slices.Clone(consumer.commands)
	blocked, acked, unblocked, shares, ackSession := consumer.blocked, consumer.acked, consumer.unblocked, slices.Clone(consumer.shares), consumer.ackSession
	consumer.mu.Unlock()
	if len(failures) != 0 {
		t.Fatal("consumer failures:", failures)
	}
	merged := []byte(data)
	copy(merged[6:], patch)
	if c.WriteFull != 0 || c.Write != 0 || c.ReadCode != len(merged) || c.Read != string(merged) || c.Stat.Code != 0 || c.Stat.Size != uint64(len(merged)) {
		t.Fatalf("data operations as librados saw them: %+v", c)
	}
	if c.MissingReadCode != -2 || c.Remove != 0 || c.RemovedStat.Code != -2 {
		t.Fatalf("missing object and delete as librados saw them: read %d remove %d stat %d", c.MissingReadCode, c.Remove, c.RemovedStat.Code)
	}
	if !blocked || !acked || !unblocked || c.BackoffWrite != 0 || c.BackoffRead != data {
		t.Fatalf("backoff: blocked %v acked %v unblocked %v, librados write %d read %q", blocked, acked, unblocked, c.BackoffWrite, c.BackoffRead)
	}
	if c.Watch != 0 || c.Notify != 0 || c.Unwatch != 0 || len(c.WatchSeen) != 1 || c.WatchSeen[0].Payload != "ping" || c.WatchSeen[0].AckCode != 0 ||
		c.WatchSeen[0].Cookie != c.WatchCookie || len(c.NotifyReplies) != 1 || c.NotifyReplies[0].Data != "pong" ||
		c.NotifyReplies[0].Cookie != c.WatchCookie || len(c.NotifyMissed) != 0 || len(c.WatchErrors) != 0 {
		t.Fatalf("watch and notify as librados saw them: %+v", c)
	}
	if c.Command.Code != 0 || c.Command.Output != string(consumer.command) || !slices.Contains(commands, `{"prefix": "version"}`) {
		t.Fatalf("OSD command: librados %+v, consumer %q", c.Command, commands)
	}
	if c.EpochBump != 0 || c.StaleStat.Code != 0 || c.SharedMaps == 0 {
		t.Fatalf("map share: bump %d stale stat %+v, maps from %s in the client log %d (consumer sent %q)", c.EpochBump, c.StaleStat, entity, c.SharedMaps, shares)
	}
	if c.CopyFrom != 0 || c.CopyRead != string(merged) || c.CopyRemove != 0 {
		t.Fatalf("copy-from through osd.0: rados cp exit %d (%q) read %q remove %d", c.CopyFrom, c.CopyStderr, c.CopyRead, c.CopyRemove)
	}

	// What the consumer saw beside each message.
	clientOps, osdOps, retried := 0, 0, false
	for _, r := range records {
		switch r.Entity {
		case "client.test":
			clientOps++
			if r.PeerType != 8 || r.Version != 9 || r.ReqID.NameType != 8 || r.ReqID.TID == 0 {
				t.Fatalf("client operation record %+v", r)
			}
			if r.Object == consumer.backoff && r.Retry > 0 && r.Result == 0 {
				retried = true
			}
		case "osd.0":
			osdOps++
			if r.PeerType != 4 || r.Version != 9 || !slices.Contains(r.Codes, osdOpCopyGet) || r.ReqID.NameType != 4 || r.ReqID.NameNum != 0 || r.Result != 0 {
				t.Fatalf("osd.0 objecter record %+v", r)
			}
		default:
			t.Fatalf("operation from %s", r.Entity)
		}
	}
	if clientOps == 0 || osdOps == 0 || !retried || ackSession == 0 {
		t.Fatalf("records: %d client, %d osd.0, backoff resend %v, notify ack session %d", clientOps, osdOps, retried, ackSession)
	}
	for _, s := range sessions {
		// OSDREPLYMUX, which a stock client requires, and SERVER_SQUID
		// (bits 49 and 57), with which the peers wrote MOSDOp 9.
		const want = 1<<12 | 1<<49 | 1<<57
		if !s.IdentityBound || s.Features&want != want {
			t.Fatalf("public session identity %+v", s)
		}
	}
	t.Logf("consumer: %d sessions, %d client operations, %d osd.0 operations, map shares %q, commands %q", len(sessions), clientOps, osdOps, shares, commands)
}
