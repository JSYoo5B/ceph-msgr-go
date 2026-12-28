package integration_test

import (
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

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The CephFS request subset the stock-client test's consumer answers
// (include/ceph_fs.h). Every other request is answered EOPNOTSUPP without
// a trace.
const (
	stockOpLookup  = 0x00100
	stockOpGetattr = 0x00101
	stockOpReaddir = 0x00305
	stockOpMkdir   = 0x01220
)

// Linux errno values the consumer answers with (the reply head carries the
// Linux numbering).
const (
	stockENOENT     = 2
	stockEROFS      = 30
	stockEOPNOTSUPP = 95
)

// stockClientFeatures are the CephFS features the consumer's MClientSession
// OPEN advertises (mds/cephfs_features.h at v20.2.4): REPLY_ENCODING (9),
// so the stock client decodes the versioned traces the consumer writes
// (Client::insert_trace); MULTI_RECONNECT (12), so a client reconnecting
// after a rank failover sends MClientReconnect 5 (Client::send_reconnect);
// 32BITS_RETRY_FWD (18) and HAS_OWNER_UIDGID (20), so requests carry head
// version 3 (MClientRequest::encode_payload). Each is a claim the consumer
// honours; no other bit is advertised: METRIC_COLLECT would start metric
// traffic, NEW_SNAPREALM_INFO selects a snap trace form the consumer never
// writes, and the rest select requests outside the subset.
var stockClientFeatures = func() []byte {
	var block [8]byte
	binary.LittleEndian.PutUint64(block[:], 1<<9|1<<12|1<<18|1<<20)
	return block[:]
}()

// The consumer's root inode (ino 1): a directory 040755 owned by root,
// with one link, no entries and fixed times.
var (
	stockRootTime  = cephmds.Time{Seconds: 1_700_000_000, Nanoseconds: 123_456_789}
	stockRootCTime = cephmds.Time{Seconds: 1_700_000_100, Nanoseconds: 987_654_321}
)

const stockRootMode = 0o40755

// stockRootStat is the REPLY_ENCODING InodeStat (struct v8/compat1) of the
// root, written as CInode::encode_inodestat writes it
// (ceph/ceph/blob/v20.2.4/src/mds/CInode.cc) and as InodeStat::decode reads
// it (ceph/ceph/blob/v20.2.4/src/messages/MClientReply.h). caps is the
// capability issued with it: CEPH_CAP_PIN under cap ID 1, sequence seq, in
// snap realm 1, with CEPH_CAP_FLAG_AUTH.
func stockRootStat(caps uint32, seq uint32) []byte {
	b := wire.Encoder{}
	b.U64(1)                  // ino
	b.U64(0xfffffffffffffffe) // snapid CEPH_NOSNAP
	b.U32(0)                  // rdev
	b.U64(1)                  // version
	b.U64(1)                  // xattr_version
	b.U32(caps)               // ceph_mds_reply_cap: caps
	b.U32(0)                  // wanted
	b.U64(1)                  // cap_id
	b.U32(seq)                // seq
	b.U32(0)                  // mseq
	b.U64(1)                  // realm
	b.U8(1)                   // CEPH_CAP_FLAG_AUTH
	for range 7 {             // legacy ceph_file_layout of a directory:
		b.U32(0) // all zero (file_layout_t::to_legacy of an empty layout)
	}
	for _, t := range []cephmds.Time{stockRootCTime, stockRootTime, stockRootTime} {
		b.U32(t.Seconds)
		b.U32(t.Nanoseconds)
	}
	b.U32(1)                      // time_warp_seq
	b.U64(0)                      // size
	b.U64(0)                      // max_size
	b.U64(0)                      // truncate_size
	b.U32(1)                      // truncate_seq
	b.U32(stockRootMode)          // mode
	b.U32(0)                      // uid
	b.U32(0)                      // gid
	b.U32(1)                      // nlink
	b.U64(0)                      // dirstat.nfiles
	b.U64(0)                      // dirstat.nsubdirs
	b.U64(0)                      // rstat.rbytes
	b.U64(0)                      // rstat.rfiles
	b.U64(0)                      // rstat.rsubdirs
	b.U32(stockRootCTime.Seconds) // rstat.rctime
	b.U32(stockRootCTime.Nanoseconds)
	b.U32(0)                              // fragtree: no splits
	b.String("")                          // symlink
	b.Raw([]byte{2, 0, 0, 0, 0, 0, 0, 0}) // ceph_dir_layout: rjenkins hash
	b.Bytes([]byte{0, 0, 0, 0})           // xattrs: an empty map
	b.U64(0xffffffffffffffff)             // inline_version CEPH_INLINE_NONE
	b.Bytes(nil)                          // inline_data
	quota := wire.Encoder{}
	quota.U64(0)
	quota.U64(0)
	b.Struct(1, 1, quota.Data)    // quota_info_t
	b.String("")                  // pool_ns
	b.U32(stockRootCTime.Seconds) // btime
	b.U32(stockRootCTime.Nanoseconds)
	b.U64(0)          // change_attr
	b.U32(0xffffffff) // export_pin MDS_RANK_NONE
	b.U64(0)          // snap_btime
	b.U64(0)          // rstat.rsnaps
	b.U32(0)          // snap_metadata
	b.U8(0)           // fscrypt
	b.Bytes(nil)      // fscrypt_auth
	b.Bytes(nil)      // fscrypt_file
	options := wire.Encoder{}
	options.U32(0)
	b.Struct(1, 1, options.Data) // optmetadata_multiton: no options
	out := wire.Encoder{}
	out.Struct(8, 1, b.Data)
	return out.Data
}

// stockRootDirStat is the versioned DirStat (v1/compat1) of the root's one
// fragment, authoritative at rank 0, and the readdir extra blob of the
// empty root: that DirStat, no entries and CEPH_READDIR_FRAG_END |
// CEPH_READDIR_FRAG_COMPLETE (mds/Server.cc handle_client_readdir).
func stockRootReaddir() []byte {
	d := wire.Encoder{}
	d.U32(0) // frag
	d.U32(0) // auth
	d.U32(0) // dist
	e := wire.Encoder{}
	e.Struct(1, 1, d.Data)
	e.U32(0)
	e.U16(1 | 1<<8)
	return e.Data
}

// stockClientEvent is one message the consumer received, with the identity
// the library delivered beside it.
type stockClientEvent struct {
	Daemon      string
	Session     *mds.ClientSession
	Generation  uint64
	Entity      string
	GlobalID    uint64
	Addresses   []ceph.Address
	Type        uint16
	Transaction uint64
	What        string
	Op          uint32
	Path        cephmds.FilePath
	Retry       uint32
	Reconnect   *cephmds.InboundReconnect
}

// stockClientConsumer answers the stock client's CLIENT sessions of one Go
// MDS daemon with the subset above. Everything it does is test code: the
// library sends nothing on its own.
type stockClientConsumer struct {
	t      *testing.T
	daemon string
	epoch  func() uint32

	mu       sync.Mutex
	events   []stockClientEvent
	sessions []*mds.ClientSession
	// breakAt, when set, makes the consumer break the transport of the
	// session that delivers the next request of that op before answering
	// it; it is cleared then.
	breakAt  uint32
	broken   []stockClientEvent
	capSeq   uint32
	failures []error
}

func (c *stockClientConsumer) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures = append(c.failures, err)
}

func (c *stockClientConsumer) serve(ctx context.Context, mdsMessenger *mds.Messenger) {
	for {
		s, err := mdsMessenger.AcceptClient(ctx)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, messenger.ErrClosed) {
				c.fail(fmt.Errorf("accept client: %w", err))
			}
			return
		}
		c.mu.Lock()
		c.sessions = append(c.sessions, s)
		c.mu.Unlock()
		go c.session(ctx, s)
	}
}

func (c *stockClientConsumer) session(ctx context.Context, s *mds.ClientSession) {
	for {
		m, err := s.Next(ctx)
		if err != nil {
			return
		}
		// Every message must retain the authenticated identity at receipt,
		// even when a later transport has already replaced the current one.
		if m.Identity.Generation != m.Generation || m.Generation == 0 || m.Identity.Entity != "client.admin" || m.Identity.GlobalID == 0 || len(m.Identity.Addresses) == 0 {
			c.fail(fmt.Errorf("message %#x generation %d has inconsistent client identity %q gid %d generation %d", m.Type, m.Generation, m.Identity.Entity, m.Identity.GlobalID, m.Identity.Generation))
			return
		}
		e := stockClientEvent{Daemon: c.daemon, Session: s, Generation: m.Generation, Entity: m.Identity.Entity, GlobalID: m.Identity.GlobalID,
			Addresses: m.Identity.Addresses, Type: m.Type, Transaction: m.Transaction}
		var reply *cephmds.ClientOutbound
		switch {
		case m.Session != nil:
			e.What, e.Op = "session", m.Session.Op
			switch m.Session.Op {
			case cephmds.SessionRequestOpen:
				reply = &cephmds.ClientOutbound{Session: stockOpen()}
			case cephmds.SessionRequestRenewCaps:
				reply = &cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionRenewCaps, Sequence: m.Session.Sequence}}
			case cephmds.SessionRequestClose:
				reply = &cephmds.ClientOutbound{Session: &cephmds.ClientSession{Op: cephmds.SessionClose}}
			}
		case m.Reconnect != nil:
			e.What, e.Reconnect = "reconnect", m.Reconnect
			if !m.Reconnect.More {
				// Server::handle_client_reconnect answers the last
				// reconnect message with an OPEN.
				reply = &cephmds.ClientOutbound{Session: stockOpen()}
			}
		case m.Request != nil:
			r := m.Request
			e.What, e.Op, e.Path, e.Retry = "request", r.Op, r.Path, r.Retry
			reply = &cephmds.ClientOutbound{TID: m.Transaction, Reply: c.answer(r)}
		case m.Caps != nil:
			e.What, e.Op = "caps", m.Caps.Op
		case m.CapRelease != nil:
			e.What = "cap release"
		case m.Lease != nil:
			e.What = "lease"
		case m.Metrics != nil:
			e.What = "metrics"
		case m.Command != nil:
			e.What = "command"
		default:
			e.What = "raw"
		}
		c.mu.Lock()
		c.events = append(c.events, e)
		breakNow := e.What == "request" && c.breakAt != 0 && e.Op == c.breakAt
		if breakNow {
			c.breakAt = 0
			c.broken = append(c.broken, e)
		}
		c.mu.Unlock()
		c.t.Logf("%s <- %s gen %d global ID %d %v: %s op %#x tid %d path %+v retry %d", c.daemon, e.Entity, e.Generation, e.GlobalID, addressText(e.Addresses), e.What, e.Op, e.Transaction, e.Path, e.Retry)
		if breakNow {
			// The reply is queued on the standby session and written
			// when the client resumes it.
			s.Break()
			c.t.Logf("%s broke the transport of %s gen %d before answering tid %d", c.daemon, e.Entity, e.Generation, e.Transaction)
		}
		if reply == nil {
			continue
		}
		sent, err := m.Reply(ctx, *reply)
		if err != nil {
			c.fail(fmt.Errorf("%s reply to %s tid %d: %w", c.daemon, e.What, e.Transaction, err))
			continue
		}
		if m.Session != nil && m.Session.Op == cephmds.SessionRequestClose {
			// A stock MDS forgets a closed session; the consumer ends it
			// once the client acknowledged the CLOSE, or after 15 s: the
			// client marks its connection down on CLOSE and may not have
			// acknowledged it first.
			go func() {
				bound, stop := context.WithTimeout(ctx, 15*time.Second)
				defer stop()
				if err := sent.Result(bound); err != nil {
					c.t.Logf("%s CLOSE to %s not acknowledged: %v", c.daemon, e.Entity, err)
				}
				_ = s.Close()
			}()
		}
	}
}

// answer is the consumer's reply to one request of the subset.
func (c *stockClientConsumer) answer(r *cephmds.InboundRequest) *cephmds.ClientReply {
	head := cephmds.ReplyHead{Op: r.Op, MDSMapEpoch: c.epoch(), Safe: true}
	root := r.Path.Ino == 1 && r.Path.Path == ""
	c.mu.Lock()
	c.capSeq++
	seq := c.capSeq
	c.mu.Unlock()
	switch {
	case r.Op == stockOpGetattr && root:
		head.IsTarget = true
		return &cephmds.ClientReply{ReplyHead: head, Trace: stockRootStat(1, seq)}
	case r.Op == stockOpReaddir && root:
		head.IsTarget = true
		return &cephmds.ClientReply{ReplyHead: head, Trace: stockRootStat(1, seq), Extra: stockRootReaddir()}
	case r.Op == stockOpLookup && r.Path.Ino == 1:
		head.Result = -stockENOENT
	case r.Op == stockOpMkdir:
		head.Result = -stockEROFS
	default:
		head.Result = -stockEOPNOTSUPP
	}
	return &cephmds.ClientReply{ReplyHead: head}
}

func (c *stockClientConsumer) snapshot() ([]stockClientEvent, []error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events), slices.Clone(c.failures)
}

// await waits up to three minutes until ok holds over the consumer's
// events.
func (c *stockClientConsumer) await(t *testing.T, ctx context.Context, what string, ok func([]stockClientEvent) bool) []stockClientEvent {
	t.Helper()
	bounded, stop := context.WithTimeout(ctx, 3*time.Minute)
	defer stop()
	for {
		events, failures := c.snapshot()
		if len(failures) != 0 {
			t.Fatal("stock client consumer", failures)
		}
		if ok(events) {
			return events
		}
		select {
		case <-bounded.Done():
			t.Fatal("the consumer did not observe", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func addressText(addresses []ceph.Address) string {
	var parts []string
	for _, a := range addresses {
		parts = append(parts, fmt.Sprintf("%d:%s/%d", a.Type, a.Endpoint, a.Nonce))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// mdsRankConsumer drives one Go MDS daemon's MON session: it beacons every
// second in the state the test chose, follows the states the MON assigns
// (standby, then replay for a rank) and records its own map entry.
type mdsRankConsumer struct {
	t      *testing.T
	daemon *mds.Daemon
	base   cephmds.Beacon

	mu       sync.Mutex
	handle   *mds.MonitorSession
	state    int32
	seq      uint64
	epoch    uint32
	self     *cephmds.Daemon
	null     bool
	paused   bool
	sessions []uint64
	errors   []error
}

func (c *mdsRankConsumer) consume(ctx context.Context, managers bool, record func(mds.ControlMessage)) {
	for ctx.Err() == nil {
		h, err := c.daemon.Monitor(ctx)
		if err != nil {
			c.fail(err)
			return
		}
		c.mu.Lock()
		c.handle = h
		if managers {
			c.sessions = append(c.sessions, h.Generation())
		}
		c.mu.Unlock()
		items := []cephmon.SubscribeItem{{What: "mdsmap"}}
		if managers {
			items = append(items, cephmon.SubscribeItem{What: "mgrmap"})
		}
		if err := h.Subscribe(ctx, items); err != nil && ctx.Err() == nil {
			c.t.Log("subscribe on MON session", h.Generation(), err)
		}
		for {
			m, err := h.Next(ctx)
			if err != nil {
				if !errors.Is(err, mds.ErrMonitorExpired) && ctx.Err() == nil {
					c.fail(err)
					return
				}
				break
			}
			record(m)
		}
	}
}
func (c *mdsRankConsumer) run(ctx context.Context) {
	c.consume(ctx, false, func(m mds.ControlMessage) {
		if m.MDSMap == nil {
			return
		}
		c.mu.Lock()
		if !m.MDSMap.NullEpoch && m.MDSMap.Update.Epoch > c.epoch {
			c.epoch = m.MDSMap.Update.Epoch
		}
		c.null = m.MDSMap.NullEpoch
		if self := m.MDSMap.Self; self != nil {
			own := *self
			c.self = &own
			// The MON assigns standby and, with a rank, replay; every
			// later state is the consumer's.
			if (self.State == mdsStateStandby || self.State == mdsStateReplay) && (c.state == mdsStateBoot || c.state == mdsStateStandby) {
				c.state = self.State
			}
		}
		c.mu.Unlock()
	})
}
func (c *mdsRankConsumer) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !errors.Is(err, context.Canceled) && !errors.Is(err, messenger.ErrClosed) {
		c.errors = append(c.errors, err)
	}
}

// beat sends one beacon; it returns the seq sent, or 0.
func (c *mdsRankConsumer) beat(ctx context.Context, edit func(*cephmds.Beacon)) uint64 {
	c.mu.Lock()
	h := c.handle
	c.seq++
	b := c.base
	b.Seq, b.State, b.LastEpochSeen = c.seq, c.state, c.epoch
	if b.State != mdsStateBoot {
		b.SysInfo = nil
	}
	c.mu.Unlock()
	if edit != nil {
		edit(&b)
	}
	if h == nil || h.SendBeacon(ctx, b) != nil {
		return 0
	}
	return b.Seq
}

func (c *mdsRankConsumer) beacons(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		c.mu.Lock()
		paused := c.paused
		c.mu.Unlock()
		if !paused {
			c.beat(ctx, nil)
		}
	}
}

func (c *mdsRankConsumer) setState(state int32) {
	c.mu.Lock()
	c.state = state
	c.mu.Unlock()
}

func (c *mdsRankConsumer) currentEpoch() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch
}

// await waits until the daemon's own map entry satisfies ok.
func (c *mdsRankConsumer) await(t *testing.T, ctx context.Context, what string, ok func(*cephmds.Daemon, bool) bool) cephmds.Daemon {
	t.Helper()
	bounded, stop := context.WithTimeout(ctx, 3*time.Minute)
	defer stop()
	for {
		c.mu.Lock()
		self, null, errs := c.self, c.null, slices.Clone(c.errors)
		c.mu.Unlock()
		if len(errs) != 0 {
			t.Fatal("MDS rank consumer", errs)
		}
		if ok(self, null) {
			if self == nil {
				return cephmds.Daemon{}
			}
			return *self
		}
		select {
		case <-bounded.Done():
			t.Fatalf("MDS rank consumer did not observe %s: %+v", what, self)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// advance beacons each state in turn and waits until the MON published it.
func (c *mdsRankConsumer) advance(t *testing.T, ctx context.Context, states ...int32) {
	t.Helper()
	for _, state := range states {
		c.setState(state)
		self := c.await(t, ctx, fmt.Sprintf("state %d", state), func(self *cephmds.Daemon, _ bool) bool { return self != nil && self.State == state })
		t.Logf("%s GID %d rank %d state %d published", self.Name, self.GID, self.Rank, self.State)
	}
}

// mdsRoleFuseReceipt is the public receipt of the fixture control
// mds-role-fuse.
type mdsRoleFuseReceipt struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Instance int             `json:"instance"`
	Exit     int             `json:"exit"`
	Output   string          `json:"output"`
	Ops      json.RawMessage `json:"ops"`
	Log      string          `json:"log"`
	Helpers  int             `json:"helpers"`
	Error    string          `json:"error"`
}

func mdsRoleFuse(t *testing.T, ctx context.Context, controlDir, label string, args ...string) mdsRoleFuseReceipt {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mds-role-fuse", "mds-role-fuse-completed", append([]string{label}, args...)...); err != nil {
		t.Fatal("MDS role FUSE control", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mds-role-fuse.json"))
	var receipt mdsRoleFuseReceipt
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || receipt.Action != args[0] {
		t.Fatal("MDS role FUSE receipt", label, err, string(data))
	}
	return receipt
}

// stockOutcome is the ops receipt of one ceph-fuse instance.
type stockOutcome struct {
	Mounted bool `json:"mounted"`
	Stat    struct {
		Value *struct {
			Ino     uint64 `json:"ino"`
			Mode    uint32 `json:"mode"`
			NLink   uint64 `json:"nlink"`
			UID     uint32 `json:"uid"`
			GID     uint32 `json:"gid"`
			Size    int64  `json:"size"`
			MTimeNS int64  `json:"mtime_ns"`
			CTimeNS int64  `json:"ctime_ns"`
		} `json:"value"`
		Errno int `json:"errno"`
	} `json:"stat"`
	Listdir struct {
		Value *[]string `json:"value"`
		Errno int       `json:"errno"`
	} `json:"listdir"`
	LS struct {
		Exit   int    `json:"exit"`
		Stdout string `json:"stdout"`
		Stderr string `json:"stderr"`
	} `json:"ls"`
	Lookup struct {
		Errno int    `json:"errno"`
		Error string `json:"error"`
	} `json:"lookup"`
	Mkdir struct {
		Errno int    `json:"errno"`
		Error string `json:"error"`
	} `json:"mkdir"`
	Status struct {
		ID      uint64 `json:"id"`
		InstStr string `json:"inst_str"`
		FSName  string `json:"fs_name"`
		Error   string `json:"error"`
	} `json:"status"`
}

// stockOps runs the file system calls on mount n and checks the stock
// client's outcome against what the consumer answered.
func stockOps(t *testing.T, ctx context.Context, controlDir, label string, n int) stockOutcome {
	t.Helper()
	r := mdsRoleFuse(t, ctx, controlDir, label, "ops", strconv.Itoa(n))
	var out stockOutcome
	if r.Error != "" || json.Unmarshal(r.Ops, &out) != nil {
		t.Fatalf("ceph-fuse %d file system calls: %s %s %s", n, r.Error, r.Output, r.Ops)
	}
	t.Logf("ceph-fuse %d outcome: %s", n, r.Ops)
	st := out.Stat.Value
	wantMTime := int64(stockRootTime.Seconds)*1e9 + int64(stockRootTime.Nanoseconds)
	wantCTime := int64(stockRootCTime.Seconds)*1e9 + int64(stockRootCTime.Nanoseconds)
	switch {
	case !out.Mounted:
		t.Fatalf("ceph-fuse %d is not mounted", n)
	case st == nil || st.Ino != 1 || st.Mode != stockRootMode || st.NLink != 2 || st.UID != 0 || st.GID != 0 || st.MTimeNS != wantMTime || st.CTimeNS != wantCTime:
		t.Fatalf("ceph-fuse %d stat of the root: %+v (errno %d), want ino 1 mode %o nlink 2 mtime %d ctime %d", n, st, out.Stat.Errno, stockRootMode, wantMTime, wantCTime)
	case out.Listdir.Value == nil || len(*out.Listdir.Value) != 0 || out.LS.Exit != 0 || out.LS.Stdout != ".\n..\n":
		t.Fatalf("ceph-fuse %d listing of the empty root: %+v %+v", n, out.Listdir, out.LS)
	case out.Lookup.Errno != stockENOENT:
		t.Fatalf("ceph-fuse %d lookup of an absent name: %+v, want ENOENT", n, out.Lookup)
	case out.Mkdir.Errno != stockEROFS:
		t.Fatalf("ceph-fuse %d mkdir: %+v, want EROFS", n, out.Mkdir)
	case out.Status.ID == 0 || !strings.HasPrefix(out.Status.InstStr, "client."+strconv.FormatUint(out.Status.ID, 10)+" "):
		t.Fatalf("ceph-fuse %d admin socket status: %+v", n, out.Status)
	}
	return out
}

// sessionOf returns the events of the CLIENT session whose client has
// global ID gid.
func sessionOf(events []stockClientEvent, gid uint64) []stockClientEvent {
	var out []stockClientEvent
	for _, e := range events {
		if e.GlobalID == gid {
			out = append(out, e)
		}
	}
	return out
}

func countEvents(events []stockClientEvent, what string, op uint32) int {
	n := 0
	for _, e := range events {
		if e.What == what && e.Op == op {
			n++
		}
	}
	return n
}

// TestCephMDSRoleStockClientIntegration mounts the owned filesystem of
// mgr-peer-mds with stock ceph-fuse (fixture control mds-role-fuse) while
// the filesystem's only active MDS is a Go MDS daemon
// (mds.Dial and Serve) whose consumer, this test, answers the stock
// client's CLIENT sessions; the stock client's observed outcome is the
// oracle.
//
// Rank: the Go daemon boots to standby with the filesystem as its join
// filesystem (MMDSBeacon fs); `ceph mds fail` of the stock active, the
// filesystem's only other daemon, makes the MON assign the Go daemon rank 0
// in up:replay (TestCephMDSRoleControlIntegration), and the consumer then
// beacons up:reconnect, up:rejoin and up:active, each a legal transition
// from the published state for a rank with no peer to resolve
// (MDSMap::state_transition_valid, MDSMonitor::prepare_beacon,
// ceph/ceph/blob/v20.2.4/src/mds/MDSMap.cc and src/mon/MDSMonitor.cc). The
// restarted stock MDS has the same join filesystem and a lower GID than a
// later Go standby, so get_available_standby (src/mds/FSMap.cc) would pick
// it; the test freezes it (`ceph mds freeze`, which that function skips)
// for the Go failover and thaws it before the stock MDS takes rank 0 back.
//
// Subset (decided here). The consumer answers, on each CLIENT session:
//
//   - MClientSession REQUEST_OPEN with OPEN carrying stockClientFeatures
//     (REPLY_ENCODING, MULTI_RECONNECT, 32BITS_RETRY_FWD, HAS_OWNER_UIDGID)
//     and no metric flags or cap auths; REQUEST_RENEWCAPS with RENEWCAPS of
//     the same seq; REQUEST_CLOSE with CLOSE, after whose acknowledgement it
//     ends the session (Server::handle_client_session).
//   - MClientRequest, each with a safe MClientReply of the request's TID and
//     the consumer's MDSMap epoch: GETATTR of the root (ino 1, no path) with
//     a target trace of the root inode (stockRootStat) issuing CEPH_CAP_PIN;
//     READDIR of the root with that trace and an extra blob listing no
//     entries with FRAG_END and FRAG_COMPLETE; LOOKUP under the root with
//     ENOENT and no trace; MKDIR with EROFS and no trace; any other request
//     with EOPNOTSUPP and no trace.
//   - MClientReconnect (after a rank failover) with OPEN as above once the
//     last reconnect message (no "more" flag) arrived.
//
// Capability messages, cap releases, leases and metrics are recorded and
// not answered; no snap trace, lease or capability message is sent.
//
// Oracle: ceph-fuse mounts; os.stat of the mount root reports ino 1, mode
// 040755, two links (Client::fill_stat counts a directory of one link and
// no subdirectories as 2), root ownership and the consumer's mtime and
// ctime to the nanosecond; os.listdir and `ls -a` list nothing but . and ..; a lookup
// of an absent name fails with ENOENT and mkdir with EROFS; an unmount
// with the image's FUSE helper releases the mount and ends the instance after
// it closed its session. Beside every message the
// consumer logs the delivered identity: client.admin, the global ID (equal
// to the instance's own admin-socket status id), the generation and the
// address vector.
//
// Faults of the stateful_server session: the consumer breaks the transport
// of the first instance's session when the mount's GETATTR arrives and
// answers it afterwards; the client resumes the session (the messenger
// counts a continued connection, the generation is unchanged), the request
// is delivered once and the mount completes. A second instance is killed
// (SIGKILL) and a third mounted: each stock instance presents a new address
// vector (its own nonce) and a new global ID, so the third arrives as a new
// session of generation 1 while the killed instance's session stays in
// standby until the consumer marks its address vector down. Rank failover:
// a second Go daemon with the same join filesystem boots to standby, the
// stock standby is frozen, `ceph mds fail` of the first gives the second
// rank 0 in up:replay, it beacons
// up:reconnect, the mounted third instance reconnects to it with
// MClientReconnect 5 on a new CLIENT session, its consumer answers OPEN, it
// beacons up:rejoin and up:active, and the file system calls on the
// unchanged mount give the same outcome from the second daemon.
//
// The stock MDS takes rank 0 back (control restore) before the filesystem
// is removed.
//
//spec:live MDS daemon peer and client sessions
//scenario:row mds-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdsrolestockclient key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mds-role-control,mds-role-fuse,mgr-daemon-control,mgr-peer-mds
//scenario:row mds-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdsrolestockclient key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mds-role-control,mds-role-fuse,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated adds and removes an owned MDS filesystem; fails MDS GIDs over rank 0 and mounts it with stock ceph-fuse
func TestCephMDSRoleStockClientIntegration(t *testing.T) {
	controlDir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	answer, err := mgrPeerMDS(ctx, controlDir, "stock-client-mds-admission", "admission")
	if err != nil {
		t.Fatal("MDS admission", err)
	}
	if !answer.Admitted {
		t.Skip("an owned MDS requires this test alone with fixture capability mgr-peer-mds")
	}
	if !mdsRole(t, ctx, controlDir, "stock-client-role-admission", "admission").Admitted || !mdsRoleFuse(t, ctx, controlDir, "stock-client-fuse-admission", "admission").Admitted {
		t.Skip("the Go MDS daemon and stock ceph-fuse require this test alone with fixture capabilities mds-role-control and mds-role-fuse")
	}
	// The consumer's traces read back through the repository's decoders,
	// which hold native vectors of the pinned InodeStat and readdir forms
	// (internal/proto/mds); a wrong offset would fail here rather than in the
	// stock client.
	if trace, err := mdsproto.DecodeTrace(stockRootStat(1, 7), mdsproto.TraceShape{Target: true}); err != nil || trace.Target.Ino != 1 || trace.Target.SnapID != 0xfffffffffffffffe ||
		trace.Target.Mode != stockRootMode || trace.Target.MTime != stockRootTime || trace.Target.CTime != stockRootCTime || trace.Target.Cap.Seq != 7 ||
		trace.Target.InlineVersion != 0xffffffffffffffff || trace.Target.DirPin != -1 || trace.Target.DirHash != 2 {
		t.Fatalf("root trace: %+v %v", trace.Target, err)
	}
	if listing, err := mdsproto.DecodeReaddir(stockRootReaddir()); err != nil || len(listing.Entries) != 0 || listing.Flags != 1|1<<8 || listing.Dir.Auth != 0 {
		t.Fatalf("root listing: %+v %v", listing, err)
	}
	base := integrationOptions(t)
	var localMu sync.Mutex
	var local netip.Addr
	adminOptions := base
	adminOptions.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				local = tcp.AddrPort().Addr().Unmap()
				localMu.Unlock()
			}
		}
		return conn, err
	}
	admin, err := control.Dial(ctx, adminOptions)
	if err != nil {
		t.Fatal(err)
	}
	// Closed by the last cleanup, after the cleanups that remove the Go
	// daemons' credentials through it.
	t.Cleanup(func() { _ = admin.Close() })
	ttl := runningServiceTicketTTL(t, ctx, admin)

	started, err := mgrPeerMDS(ctx, controlDir, "stock-client-start", "start")
	finished, fuseFinished := false, false
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 8*time.Minute)
		defer stop()
		if !fuseFinished {
			if r := mdsRoleFuse(t, cleanup, controlDir, "stock-client-fuse-finish-deferred", "finish"); r.Error != "" || r.Helpers != 0 {
				t.Errorf("ceph-fuse helper cleanup: %+v", r)
			}
		}
		if finished {
			return
		}
		receipt, err := mgrPeerMDS(cleanup, controlDir, "stock-client-finish-deferred", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("owned filesystem cleanup: %v %+v", err, receipt)
		}
	}()
	if err != nil || started.Error != "" || len(started.MDS) != 1 || started.FSCID == 0 {
		t.Fatalf("owned filesystem with one MDS: %v %+v", err, started)
	}
	stockGID := started.MDS[0].GID
	stock, _, ok := fsDump(t, ctx, controlDir, "stock-client-stock").find(stockGID)
	if !ok {
		t.Fatal("the stock MDS is not in the native FSMap")
	}
	t.Logf("owned filesystem %s (fscid %d), stock mds.%s GID %d %s", started.Filesystem, started.FSCID, stock.Name, stockGID, stock.State)

	fsid := admin.Snapshot().FSID
	fsidBytes, err := hexUUID(fsid.String())
	if err != nil {
		t.Fatal(err)
	}
	localMu.Lock()
	host := local
	localMu.Unlock()

	// One Go MDS daemon with its own key, messenger, rank consumer and
	// client consumer.
	type goMDS struct {
		name      string
		daemon    *mds.Daemon
		messenger *mds.Messenger
		rank      *mdsRankConsumer
		clients   *stockClientConsumer
		addresses []ceph.Address
		stop      context.CancelFunc
	}
	stamp := time.Now().UnixNano() % 1_000_000
	start := func(suffix string) *goMDS {
		name := fmt.Sprintf("gomds%d%s", stamp, suffix)
		entity := "mds." + name
		var created []struct {
			Key string `json:"key"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity,
			"caps": []string{"mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds"}, "format": "json"}), &created); err != nil || len(created) != 1 {
			t.Fatal("MDS credential", entity, err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
		})
		key, err := ceph.ParseKey(created[0].Key)
		if err != nil {
			t.Fatal(err)
		}
		bound, err := net.Listen("tcp4", net.JoinHostPort(host.String(), "0"))
		if err != nil {
			t.Fatal(err)
		}
		var nonce [4]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			t.Fatal(err)
		}
		addresses := []ceph.Address{{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
		daemon, err := mds.Dial(ctx, mds.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
			ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, Addresses: addresses, DialContext: base.DialContext})
		if err != nil {
			_ = bound.Close()
			t.Fatal("Go MDS daemon", entity, err)
		}
		if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
			t.Fatal("rotating MDS secrets", err)
		}
		g := &goMDS{name: name, daemon: daemon, addresses: addresses}
		run, stop := context.WithCancel(ctx)
		g.stop = stop
		g.rank = &mdsRankConsumer{t: t, daemon: daemon, state: mdsStateBoot}
		g.rank.base = cephmds.Beacon{FSID: fsidBytes, Name: name, GlobalID: daemon.Identity().GlobalID, MDSFeatures: stock.Features, FS: started.Filesystem,
			Compat:  cephmds.CompatSet{Compatible: nativeFeatureSet(t, stock.Compat.Compat), ReadOnlyCompatible: nativeFeatureSet(t, stock.Compat.ROCompat), Incompatible: nativeFeatureSet(t, stock.Compat.Incompat)},
			SysInfo: map[string]string{"hostname": "gotest", "ceph_version": "ceph version 20.2.4 (gotest-" + name + ") tentacle (stable)", "ceph_version_short": "20.2.4", "ceph_release": "tentacle", "addr": addresses[0].Endpoint.String()}}
		g.clients = &stockClientConsumer{t: t, daemon: "mds." + name, epoch: g.rank.currentEpoch}
		g.messenger, err = daemon.Serve(mds.MessengerOptions{Listener: bound, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 10 * time.Second,
			AuthorizeClient: func(_ context.Context, id mds.ClientIdentity) error {
				if !strings.HasPrefix(id.Entity, "client.") {
					return errors.New("only clients are expected")
				}
				return nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		go g.rank.run(run)
		go g.rank.beacons(run)
		go g.clients.serve(run, g.messenger)
		t.Cleanup(func() { stop(); _ = daemon.Close() })
		// The MON may promote it in the epoch after its standby entry, so
		// a later state counts too.
		self := g.rank.await(t, ctx, "standby", func(self *cephmds.Daemon, null bool) bool {
			return self != nil && !null && (self.State == mdsStateStandby || self.Rank == 0)
		})
		t.Logf("mds.%s GID %d state %d at %s, join fscid %d", name, self.GID, self.State, addressText(addresses), self.JoinFSCID)
		return g
	}
	// takeRank waits for rank 0 in up:replay and beacons it to up:active.
	takeRank := func(g *goMDS) {
		self := g.rank.await(t, ctx, "rank 0 in up:replay", func(self *cephmds.Daemon, _ bool) bool {
			return self != nil && self.Rank == 0 && self.State == mdsStateReplay
		})
		t.Logf("mds.%s GID %d: rank 0 up:replay, incarnation %d", g.name, self.GID, self.Incarnation)
		if err := g.daemon.SetMessengerName(0); err != nil {
			t.Fatal(err)
		}
		g.rank.advance(t, ctx, cephmds.StateReconnect)
	}
	finishRank := func(g *goMDS) {
		g.rank.advance(t, ctx, mdsStateRejoin, cephmds.StateActive)
		dump := awaitFSDump(t, ctx, controlDir, "stock-client-active-"+g.name, func(d nativeFSDump) bool {
			info, fs, ok := d.find(g.daemon.Identity().GlobalID)
			return ok && fs == started.FSCID && info.Rank == 0 && info.State == "up:active"
		})
		t.Logf("FSMap epoch %d: mds.%s up:active as rank 0 of %s", dump.Epoch, g.name, started.Filesystem)
	}

	// The stock active has the same join filesystem, so the MON keeps it
	// until `ceph mds fail`, and the Go standby is then the only standby.
	a := start("a")
	if r := mdsRole(t, ctx, controlDir, "stock-client-fail-stock", "fail", strconv.FormatUint(stockGID, 10)); r.Error != "" {
		t.Fatal("fail the stock MDS", r.Error)
	}
	takeRank(a)
	finishRank(a)

	// Instance 1: the mount's GETATTR meets a transport break.
	a.clients.mu.Lock()
	a.clients.breakAt = stockOpGetattr
	a.clients.mu.Unlock()
	continuedBefore := a.messenger.State().Continued
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-mount-1", "mount", "1"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 1 mount: %+v", r)
	} else {
		t.Logf("ceph-fuse 1 mounted: %s", strings.TrimSpace(r.Output))
	}
	out1 := stockOps(t, ctx, controlDir, "stock-client-ops-1", 1)
	gid1 := out1.Status.ID
	events := a.clients.await(t, ctx, "the first instance's session", func(events []stockClientEvent) bool { return len(sessionOf(events, gid1)) != 0 })
	first := sessionOf(events, gid1)
	a.clients.mu.Lock()
	broken := slices.Clone(a.clients.broken)
	a.clients.mu.Unlock()
	if len(broken) != 1 || broken[0].GlobalID != gid1 || first[0].Entity != "client.admin" || first[0].What != "session" || first[0].Op != cephmds.SessionRequestOpen {
		t.Fatalf("first instance: broken %+v, first message %+v", broken, first[0])
	}
	deliveries := 0
	for _, e := range first {
		if e.What == "request" && e.Transaction == broken[0].Transaction {
			deliveries++
		}
		if e.Generation != broken[0].Generation {
			t.Fatalf("the resumed session changed generation: %+v", e)
		}
	}
	state := broken[0].Session.State()
	if deliveries != 1 || a.messenger.State().Continued <= continuedBefore || state.Resumes == 0 {
		t.Fatalf("break during the mount: request tid %d delivered %d times, continued %d -> %d, session %+v", broken[0].Transaction, deliveries, continuedBefore, a.messenger.State().Continued, state)
	}
	t.Logf("break during the mount: GETATTR tid %d delivered once, session %s gen %d resumed %d time(s), messenger continued %d -> %d",
		broken[0].Transaction, broken[0].Entity, broken[0].Generation, state.Resumes, continuedBefore, a.messenger.State().Continued)
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-unmount-1", "unmount", "1"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 1 unmount: %+v", r)
	}
	events = a.clients.await(t, ctx, "the first instance's session close", func(events []stockClientEvent) bool {
		return countEvents(sessionOf(events, gid1), "session", cephmds.SessionRequestClose) != 0
	})
	select {
	case <-broken[0].Session.Done():
	case <-time.After(time.Minute):
		t.Fatal("the closed session did not end")
	}
	first = sessionOf(events, gid1)
	t.Logf("ceph-fuse 1 (global ID %d): %d messages, %d GETATTR, %d READDIR, %d LOOKUP, %d MKDIR, %d cap releases, session ended: %v", gid1, len(first),
		countEvents(first, "request", stockOpGetattr), countEvents(first, "request", stockOpReaddir), countEvents(first, "request", stockOpLookup),
		countEvents(first, "request", stockOpMkdir), countEvents(first, "cap release", 0), broken[0].Session.Err())
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-log-1", "log", "1"); r.Error == "" {
		t.Logf("ceph-fuse 1 client log:\n%s", r.Log)
	}

	// Instances 2 and 3: a killed client and a new instance.
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-mount-2", "mount", "2"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 2 mount: %+v", r)
	}
	gid2 := stockOps(t, ctx, controlDir, "stock-client-ops-2", 2).Status.ID
	second := sessionOf(a.clients.await(t, ctx, "the second instance's session", func(events []stockClientEvent) bool { return len(sessionOf(events, gid2)) != 0 }), gid2)
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-kill-2", "kill", "2"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 2 kill: %+v", r)
	}
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-mount-3", "mount", "3"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 3 mount: %+v", r)
	}
	out3 := stockOps(t, ctx, controlDir, "stock-client-ops-3", 3)
	gid3 := out3.Status.ID
	third := sessionOf(a.clients.await(t, ctx, "the third instance's session", func(events []stockClientEvent) bool { return len(sessionOf(events, gid3)) != 0 }), gid3)
	killed := second[0].Session
	if gid1 == gid2 || gid2 == gid3 || third[0].Session == killed || third[0].Generation != 1 || slices.Equal(third[0].Addresses, second[0].Addresses) {
		t.Fatalf("restarted client: global IDs %d %d %d, killed session %+v, new session %+v", gid1, gid2, gid3, second[0], third[0])
	}
	killedState := killed.State()
	if killedState.Closed || killedState.Ready {
		t.Fatalf("the killed instance's session is not in standby: %+v", killedState)
	}
	if !a.messenger.MarkDown(second[0].Addresses) {
		t.Fatal("MarkDown found no session for the killed instance")
	}
	select {
	case <-killed.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("MarkDown did not end the killed instance's session")
	}
	if !errors.Is(killed.Err(), mds.ErrMarkedDown) {
		t.Fatal("killed instance's session ended with", killed.Err())
	}
	t.Logf("client restart: killed global ID %d at %s stayed in standby (%+v) until marked down (%v); the new instance global ID %d at %s began a new session of generation %d",
		gid2, addressText(second[0].Addresses), killedState, killed.Err(), gid3, addressText(third[0].Addresses), third[0].Generation)

	// Rank failover to a second Go daemon while instance 3 stays mounted.
	// The restarted stock MDS is a standby for the filesystem too, and
	// get_available_standby takes the lowest GID of a matching join
	// filesystem, so the test freezes it until the stock MDS takes rank 0
	// back.
	b := start("b")
	restarted := awaitFSDump(t, ctx, controlDir, "stock-client-stock-standby", func(d nativeFSDump) bool {
		for _, s := range d.Standbys {
			if s.Name == stock.Name {
				return true
			}
		}
		return false
	})
	var stockStandby uint64
	for _, s := range restarted.Standbys {
		if s.Name == stock.Name {
			stockStandby = s.GID
		}
	}
	if r := mdsRole(t, ctx, controlDir, "stock-client-freeze-stock", "freeze", strconv.FormatUint(stockStandby, 10)); r.Error != "" {
		t.Fatal("freeze the stock standby", r.Error)
	}
	t.Logf("restarted stock mds.%s standby GID %d frozen", stock.Name, stockStandby)
	if r := mdsRole(t, ctx, controlDir, "stock-client-fail-a", "fail", strconv.FormatUint(a.daemon.Identity().GlobalID, 10)); r.Error != "" {
		t.Fatal("fail the first Go MDS", r.Error)
	}
	takeRank(b)
	reconnected := b.clients.await(t, ctx, "the client's reconnect", func(events []stockClientEvent) bool {
		for _, e := range sessionOf(events, gid3) {
			if e.What == "reconnect" && !e.Reconnect.More {
				return true
			}
		}
		return false
	})
	var reconnect stockClientEvent
	for _, e := range sessionOf(reconnected, gid3) {
		if e.What == "reconnect" {
			reconnect = e
			break
		}
	}
	t.Logf("mds.%s: %s (global ID %d) reconnected with MClientReconnect %d: %d caps, %d realms, generation %d", b.name, reconnect.Entity, reconnect.GlobalID,
		reconnect.Reconnect.Version, len(reconnect.Reconnect.Caps), len(reconnect.Reconnect.Realms), reconnect.Generation)
	if reconnect.Reconnect.Version != 5 || reconnect.Entity != "client.admin" {
		t.Fatalf("reconnect %+v", reconnect)
	}
	a.stop()
	finishRank(b)
	stockOps(t, ctx, controlDir, "stock-client-ops-3-failover", 3)
	afterFailover := sessionOf(b.clients.await(t, ctx, "requests on the second daemon", func(events []stockClientEvent) bool {
		return countEvents(sessionOf(events, gid3), "request", stockOpMkdir) != 0
	}), gid3)
	t.Logf("ceph-fuse 3 after failover: %d messages to mds.%s", len(afterFailover), b.name)
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-unmount-3", "unmount", "3"); r.Error != "" || r.Exit != 0 {
		t.Fatalf("ceph-fuse 3 unmount: %+v", r)
	}
	b.clients.await(t, ctx, "the third instance's session close", func(events []stockClientEvent) bool {
		return countEvents(sessionOf(events, gid3), "session", cephmds.SessionRequestClose) != 0
	})
	if r := mdsRoleFuse(t, ctx, controlDir, "stock-client-log-3", "log", "3"); r.Error == "" {
		t.Logf("ceph-fuse 3 client log:\n%s", r.Log)
	}
	fuse := mdsRoleFuse(t, ctx, controlDir, "stock-client-fuse-finish", "finish")
	fuseFinished = true
	if fuse.Error != "" || fuse.Helpers != 0 {
		t.Fatalf("ceph-fuse helper cleanup: %+v", fuse)
	}

	// The stock MDS takes rank 0 back.
	if r := mdsRole(t, ctx, controlDir, "stock-client-thaw-stock", "thaw", strconv.FormatUint(stockStandby, 10)); r.Error != "" {
		t.Fatal("thaw the stock standby", r.Error)
	}
	if r := mdsRole(t, ctx, controlDir, "stock-client-fail-b", "fail", strconv.FormatUint(b.daemon.Identity().GlobalID, 10)); r.Error != "" {
		t.Fatal("fail the second Go MDS", r.Error)
	}
	b.stop()
	if restored := mdsRole(t, ctx, controlDir, "stock-client-restore", "restore"); restored.Error != "" {
		t.Fatal("the stock MDS did not take rank 0 back", restored.Error)
	} else {
		t.Logf("stock MDS active again: %v", restored.Active)
	}
	for _, g := range []*goMDS{a, b} {
		if _, failures := g.clients.snapshot(); len(failures) != 0 {
			t.Fatal("stock client consumer", g.name, failures)
		}
	}
	finish, err := mgrPeerMDS(ctx, controlDir, "stock-client-finish", "finish")
	finished = true
	if err != nil || finish.Error != "" || !finish.Cleanup.Confirmed {
		t.Fatalf("owned filesystem cleanup: %v %+v", err, finish)
	}
}

// stockOpen is the consumer's MClientSession OPEN: stockClientFeatures, no
// metric flags or cap auths, sequence 0 and the class's default
// oldest_client_tid, as Server::_session_logged sends it.
func stockOpen() *cephmds.ClientSession {
	return &cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: stockClientFeatures, OldestClientTID: ^uint64(0)}
}
