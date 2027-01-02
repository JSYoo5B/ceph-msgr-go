package integration_test

import (
	"cmp"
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
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// A restart replaces the Go messenger and its listener. The endpoint, nonce,
// MON identity and map stay fixed. Hold new transports until the stock
// rank has queued the export and the replacement link exists.
type rankRestart struct {
	endpoint         string
	dialing, release chan struct{}
	once             sync.Once
}
type rankListener struct {
	net.Listener
	restart atomic.Pointer[rankRestart]
	ctx     context.Context
}

func (l *rankListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if g := l.restart.Load(); err == nil && g != nil {
		select {
		case <-g.release:
		case <-l.ctx.Done():
			_ = c.Close()
			return nil, l.ctx.Err()
		}
	}
	return c, err
}

// mdsRolePeerReceipt is the public receipt of the fixture control
// mds-role-peer.
type mdsRolePeerReceipt struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Output   json.RawMessage `json:"output"`
	Pin      *struct {
		Ino uint64 `json:"ino"`
		Pin string `json:"pin"`
	} `json:"pin"`
	Log   []string `json:"log"`
	Error string   `json:"error"`
}

func mdsRolePeer(t *testing.T, ctx context.Context, controlDir, label string, args ...string) mdsRolePeerReceipt {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mds-role-peer", "mds-role-peer-completed", append([]string{label}, args...)...); err != nil {
		t.Fatal("MDS role peer control", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mds-role-peer.json"))
	var receipt mdsRolePeerReceipt
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || receipt.Action != args[0] {
		t.Fatal("MDS role peer receipt", label, err, string(data))
	}
	return receipt
}

// nativeSubtree is one entry of the stock MDS's `get subtrees`
// (MDCache::dump_subtrees).
type nativeSubtree struct {
	IsAuth     bool  `json:"is_auth"`
	AuthFirst  int32 `json:"auth_first"`
	AuthSecond int32 `json:"auth_second"`
	Dir        struct {
		Path    string `json:"path"`
		Dirfrag string `json:"dirfrag"`
	} `json:"dir"`
}

// stockSubtrees reads the stock MDS's subtree map.
func stockSubtrees(t *testing.T, ctx context.Context, controlDir, label string) []nativeSubtree {
	t.Helper()
	r := mdsRolePeer(t, ctx, controlDir, label, "subtrees")
	var subtrees []nativeSubtree
	if r.Error != "" || json.Unmarshal(r.Output, &subtrees) != nil {
		t.Fatal("stock subtree map", label, r.Error, string(r.Output))
	}
	return subtrees
}

// subtreeAuth is the authority of the subtree rooted at path in subtrees,
// and whether there is one.
func subtreeAuth(subtrees []nativeSubtree, path string) (int32, int32, bool) {
	for _, s := range subtrees {
		if s.Dir.Path == path {
			return s.AuthFirst, s.AuthSecond, true
		}
	}
	return 0, 0, false
}

// awaitSubtree repeats the stock subtree map until the subtree at path has
// the authority (first, -2).
func awaitSubtree(t *testing.T, ctx context.Context, controlDir, label, path string, first int32) []nativeSubtree {
	t.Helper()
	for attempt := 1; ; attempt++ {
		subtrees := stockSubtrees(t, ctx, controlDir, fmt.Sprintf("%s-%d", label, attempt))
		if a, b, ok := subtreeAuth(subtrees, path); ok && a == first && b == -2 {
			return subtrees
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the stock subtree map never gave %s to mds.%d: %+v", path, first, subtrees)
		case <-time.After(2 * time.Second):
		}
	}
}

// mdsMapRank returns the daemon holding rank in m and whether the rank is
// up (MDSMap::is_up: present in the up set).
func mdsMapRank(m *cephmds.MDSMap, rank int32) (cephmds.Daemon, bool) {
	if m == nil {
		return cephmds.Daemon{}, false
	}
	for _, u := range m.Up {
		if u.Rank != rank {
			continue
		}
		for _, d := range m.Daemons {
			if d.GID == u.GID {
				return d, true
			}
		}
	}
	return cephmds.Daemon{}, false
}

// Stale-source verdicts of mdsPeerStale.
const (
	mdsPeerFresh          = "fresh"
	mdsPeerDropDown       = "drop: source rank down"
	mdsPeerDropSession    = "drop: not the session of the rank's address vector"
	mdsPeerReadMap        = "read: MMDSMap from a stale source"
	mdsPeerReadExpire     = "read: MCacheExpire from the rank's address vector"
	mdsPeerUnknownSession = "drop: source is not a rank"
)

// mdsPeerStale is the consumer's stale-source rule, MDSRank::is_stale_message
// (ceph/ceph/blob/v20.2.4/src/mds/MDSRank.cc) in library terms: name is the
// presented messenger name of the session a message arrived on, addresses
// its address vector, and current reports whether that session is still
// the one the messenger holds for that vector (it has not ended). The
// source is stale when its rank is down in m or when the session is not
// the current one for the rank's address vector in m. A stale MMDSMap is
// still read, and so is a stale MCacheExpire whose source address vector is
// the rank's current one; every other stale message is dropped.
func mdsPeerStale(m *cephmds.MDSMap, name uint64, addresses []ceph.Address, current bool, kind uint16) string {
	verdict := mdsPeerFresh
	sameVector := false
	if name > 1<<31-1 {
		verdict = mdsPeerUnknownSession
	} else if d, up := mdsMapRank(m, int32(name)); !up {
		verdict = mdsPeerDropDown
	} else {
		sameVector = slices.Equal(d.Addresses, addresses)
		if !sameVector || !current {
			verdict = mdsPeerDropSession
		}
	}
	switch {
	case verdict == mdsPeerFresh:
	case kind == ceph.MDSMapMessage:
		verdict = mdsPeerReadMap
	case kind == ceph.MDSCacheExpireMessage && sameVector:
		verdict = mdsPeerReadExpire
	}
	return verdict
}

// mdsPeerRankConsumer is the test's MON-facing consumer of one Go MDS daemon:
// it beacons every second in the state the newest MDSMap gives the daemon,
// or in the state the test asked for until a map publishes it, and keeps
// the newest map of the filesystem, from the MON or from an MDS peer's
// MMDSMap. When a newer map shows that a rank the previous one had up is
// down or has a new incarnation, it marks that rank's previous address
// vector down on the daemon's messenger, as
// MDSRankDispatcher::handle_mds_map does.
type mdsPeerRankConsumer struct {
	mdsRankConsumer
	gid uint64

	messenger *mds.Messenger
	hold      bool
	current   *cephmds.MDSMap
	notes     []string
	markDowns []string
}

func (c *mdsPeerRankConsumer) note(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	c.notes = append(c.notes, line)
	c.t.Log(line)
}

// adopt takes m as the newest map when its epoch is newer; source names
// where it came from. mu held.
func (c *mdsPeerRankConsumer) adopt(m cephmds.MDSMap, source string) {
	if m.Epoch <= c.epoch && c.current != nil {
		return
	}
	previous := c.current
	c.current, c.epoch = &m, m.Epoch
	var states []string
	for _, u := range m.Up {
		if d, ok := mdsMapRank(&m, u.Rank); ok {
			states = append(states, fmt.Sprintf("%d:%s(gid %d inc %d state %d)", u.Rank, d.Name, d.GID, d.Incarnation, d.State))
		}
	}
	c.note("MDSMap epoch %d from %s: up %v failed %v max_mds %d", m.Epoch, source, states, m.Failed, m.MaxMDS)
	c.self = nil
	for i := range m.Daemons {
		if m.Daemons[i].GID == c.gid {
			self := m.Daemons[i]
			c.self = &self
		}
	}
	if c.self != nil && c.self.State != cephmds.StateBoot {
		if !c.hold {
			c.state = c.self.State
		} else if c.self.State == c.state {
			c.hold = false
		}
	}
	if previous == nil || c.messenger == nil {
		return
	}
	for _, u := range previous.Up {
		before, _ := mdsMapRank(previous, u.Rank)
		if before.GID == c.gid {
			continue
		}
		after, up := mdsMapRank(&m, u.Rank)
		if up && after.Incarnation == before.Incarnation {
			continue
		}
		closed := c.messenger.MarkDown(before.Addresses)
		c.markDowns = append(c.markDowns, fmt.Sprintf("epoch %d: rank %d (gid %d inc %d) marked down, an open session closed: %t", m.Epoch, u.Rank, before.GID, before.Incarnation, closed))
		c.note("%s", c.markDowns[len(c.markDowns)-1])
	}
}

func (c *mdsPeerRankConsumer) run(ctx context.Context) {
	c.consume(ctx, false, func(m mds.ControlMessage) {
		if m.MDSMap == nil {
			return
		}
		c.mu.Lock()
		if m.MDSMap.NullEpoch {
			if self := m.MDSMap.Self; self != nil && self.State != cephmds.StateBoot && !c.hold {
				c.state = self.State
			}
		} else {
			c.adopt(m.MDSMap.Update.Map, "MON")
		}
		c.mu.Unlock()
	})
}

// want makes the consumer beacon state until a map publishes it.
func (c *mdsPeerRankConsumer) want(state int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state, c.hold = state, true
	c.note("consumer beacons state %d", state)
}

// until polls ok under the consumer's lock.
func (c *mdsPeerRankConsumer) until(t *testing.T, ctx context.Context, what string, ok func() bool) {
	t.Helper()
	for {
		c.mu.Lock()
		done, errs := ok(), slices.Clone(c.errors)
		c.mu.Unlock()
		if len(errs) != 0 {
			t.Fatal("MDS rank consumer", errs)
		}
		if done {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("MDS rank consumer did not observe", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// published reports the daemon's own rank and state in the newest map.
func (c *mdsPeerRankConsumer) published() (int32, int32, bool) {
	if c.self == nil {
		return 0, 0, false
	}
	return c.self.Rank, c.self.State, true
}

// rankAddresses is the address vector of rank in the newest map.
func (c *mdsPeerRankConsumer) rankAddresses(rank int32) ([]ceph.Address, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, up := mdsMapRank(c.current, rank)
	return slices.Clone(d.Addresses), up
}

// mdsPeerEvent is one message an MDS peer delivered, as the consumer saw
// it: the session it arrived on, its generation and sequence, type, the
// stale-source verdict and a summary of its decoded fields.
type mdsPeerEvent struct {
	Session    int
	Generation uint64
	Sequence   uint64
	Type       uint16
	Verdict    string
	Summary    string
	Content    *cephmds.PeerMessage
}

// mdsPeerConsumer is the test's consumer of a Go MDS rank's peer sessions:
// it reads every session the stock rank opens, applies the stale-source
// rule to each delivered message against the rank consumer's newest map,
// and answers the migrator and cache messages with the minimum the stock
// sender needs (Migrator.cc and MDCache.cc at v20.2.4), claiming as its
// subtrees the directory fragments whose import it finished. It holds no
// cache: its resolve claims those subtrees, its strong rejoin and rejoin
// acks name no replica, and its import acks name no imported capability.
type mdsPeerConsumer struct {
	workers   sync.WaitGroup
	t         *testing.T
	label     string
	messenger *mds.Messenger
	rank      *mdsPeerRankConsumer

	mu       sync.Mutex
	sessions []*mds.Peer
	events   []mdsPeerEvent
	lastSeq  map[[2]uint64]uint64
	dups     []string
	verdicts map[string]int
	claims   []cephmds.SubtreeBounds
	bounds   map[cephmds.DirFrag][]cephmds.DirFrag
	// The consumer receives the prep and export of the directory inode
	// breakIno (0 for none) with a transport break before it acks.
	breakIno uint64
	breaks   []string
	sends    []presence.Send
	sendNote []string
	errors   []error
}

func newMDSPeerConsumer(t *testing.T, label string, messenger *mds.Messenger, rank *mdsPeerRankConsumer, claims []cephmds.SubtreeBounds) *mdsPeerConsumer {
	return &mdsPeerConsumer{t: t, label: label, messenger: messenger, rank: rank, lastSeq: map[[2]uint64]uint64{}, verdicts: map[string]int{},
		claims: slices.Clone(claims), bounds: map[cephmds.DirFrag][]cephmds.DirFrag{}}
}

func (c *mdsPeerConsumer) accept(ctx context.Context, active *mds.Messenger) {
	for {
		p, err := active.AcceptPeer(ctx)
		if err != nil {
			return
		}
		index, added := c.adopt(ctx, p)
		id := p.Identity()
		c.t.Logf("%s: accepted MDS-peer session %d (new %t) from %s (name %d) at %v, generation %d, peer restarted %t",
			c.label, index, added, id.Entity, id.PeerName, id.Addresses, id.Generation, id.PeerRestarted)
	}
}

// adopt starts reading p unless it is already read, and returns its index.
func (c *mdsPeerConsumer) adopt(ctx context.Context, p *mds.Peer) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if i := slices.Index(c.sessions, p); i >= 0 {
		return i, false
	}
	c.sessions = append(c.sessions, p)
	index := len(c.sessions) - 1
	c.workers.Go(func() { c.read(ctx, index, p) })
	return index, true
}

func (c *mdsPeerConsumer) read(ctx context.Context, index int, p *mds.Peer) {
	for {
		m, err := p.Next(ctx)
		if err != nil {
			c.t.Logf("%s: MDS-peer session %d ended: %v", c.label, index, err)
			return
		}
		c.receive(ctx, index, p, m)
	}
}

func summarize(m *mds.PeerMessage) string {
	switch {
	case m.MDSMap != nil:
		return fmt.Sprintf("MMDSMap epoch %d", m.MDSMap.Epoch)
	case m.Content == nil:
		return fmt.Sprintf("raw type %#x v%d (%d bytes)", m.Type, m.Version, len(m.Front))
	}
	p := m.Content
	switch {
	case p.Heartbeat != nil:
		return fmt.Sprintf("MHeartbeat beat %d", p.Heartbeat.Beat)
	case p.RankPing != nil:
		return fmt.Sprintf("MMDSPing sequence %d", p.RankPing.Sequence)
	case p.ExportDirDiscover != nil:
		v := p.ExportDirDiscover
		return fmt.Sprintf("MExportDirDiscover tid %d from %d dirfrag %#x.%x path %#x/%q", v.TID, v.From, v.DirFrag.Ino, v.DirFrag.Frag, v.Path.Ino, v.Path.Path)
	case p.ExportDirPrep != nil:
		v := p.ExportDirPrep
		return fmt.Sprintf("MExportDirPrep tid %d dirfrag %#x.%x basedir %d bytes bounds %v traces %d bystanders %v", v.TID, v.DirFrag.Ino, v.DirFrag.Frag, len(v.BaseDir), v.Bounds, len(v.Traces), v.Bystanders)
	case p.ExportDir != nil:
		v := p.ExportDir
		return fmt.Sprintf("MExportDir tid %d dirfrag %#x.%x bounds %v export %d bytes client map %d bytes", v.TID, v.DirFrag.Ino, v.DirFrag.Frag, v.Bounds, len(v.ExportData), len(v.ClientMap))
	case p.ExportDirFinish != nil:
		v := p.ExportDirFinish
		return fmt.Sprintf("MExportDirFinish tid %d dirfrag %#x.%x last %t", v.TID, v.DirFrag.Ino, v.DirFrag.Frag, v.Last)
	case p.ExportDirCancel != nil:
		v := p.ExportDirCancel
		return fmt.Sprintf("MExportDirCancel tid %d dirfrag %#x.%x", v.TID, v.DirFrag.Ino, v.DirFrag.Frag)
	case p.ExportDirNotify != nil:
		v := p.ExportDirNotify
		return fmt.Sprintf("MExportDirNotify tid %d base %#x ack %t old %v new %v", v.TID, v.Base.Ino, v.Ack, v.OldAuth, v.NewAuth)
	case p.Resolve != nil:
		v := p.Resolve
		return fmt.Sprintf("MMDSResolve subtrees %v ambiguous %v peer requests %d bytes table clients %d bytes", v.Subtrees, v.AmbiguousImports, len(v.PeerRequests), len(v.TableClients))
	case p.ResolveAck != nil:
		return fmt.Sprintf("MMDSResolveAck commit %d abort %d", len(p.ResolveAck.Commit), len(p.ResolveAck.Abort))
	case p.CacheRejoin != nil:
		v := p.CacheRejoin
		return fmt.Sprintf("MMDSCacheRejoin op %d weak dirfrags %d bytes weak inodes %d bytes strong inodes %d bytes strong dirfrags %d bytes imported caps %d bytes",
			v.Op, len(v.WeakDirfrags), len(v.WeakInodes), len(v.StrongInodes), len(v.StrongDirfrags), len(v.ImportedCaps))
	case p.Discover != nil:
		v := p.Discover
		return fmt.Sprintf("MDiscover tid %d base %#x.%x snap %#x want %q want base dir %t", v.TID, v.BaseIno, v.BaseFrag, v.SnapID, v.Want.Path, v.WantBaseDir)
	case p.CacheExpire != nil:
		return fmt.Sprintf("MCacheExpire from %d realms %d", p.CacheExpire.From, len(p.CacheExpire.Realms))
	case p.DirUpdate != nil:
		return fmt.Sprintf("MDirUpdate dirfrag %#x", p.DirUpdate.DirFrag.Ino)
	}
	return fmt.Sprintf("decoded type %#x", m.Type)
}

func (c *mdsPeerConsumer) receive(ctx context.Context, index int, p *mds.Peer, m *mds.PeerMessage) {
	// The source is the session the message arrived in, not the peer's
	// current one; it is current while the peer is open in that
	// generation.
	id := m.Identity
	current := p.Err() == nil && p.Identity().Generation == id.Generation
	c.rank.mu.Lock()
	if m.MDSMap != nil {
		// A peer's MMDSMap is read even from a stale source; a newer one
		// becomes the consumer's map before what follows it.
		c.rank.adopt(m.MDSMap.Map, fmt.Sprintf("mds.%d session %d", id.PeerName, index))
	}
	verdict := mdsPeerStale(c.rank.current, id.PeerName, id.Addresses, current, m.Type)
	// The consumer acts in the state it beacons, which a map publishes
	// only afterwards.
	selfState := c.rank.state
	selfRank, _, assigned := c.rank.published()
	c.rank.mu.Unlock()

	event := mdsPeerEvent{Session: index, Generation: m.Generation, Sequence: m.Sequence, Type: m.Type, Verdict: verdict, Summary: summarize(m), Content: m.Content}
	c.mu.Lock()
	key := [2]uint64{uint64(index), m.Generation}
	if last, ok := c.lastSeq[key]; ok && m.Sequence <= last {
		c.dups = append(c.dups, fmt.Sprintf("session %d generation %d seq %d after %d: %s", index, m.Generation, m.Sequence, last, event.Summary))
	}
	c.lastSeq[key] = m.Sequence
	c.events = append(c.events, event)
	c.verdicts[verdict]++
	breakOn := false
	if m.Content != nil {
		switch {
		case m.Content.ExportDirPrep != nil:
			breakOn = c.breakIno != 0 && c.breakIno == m.Content.ExportDirPrep.DirFrag.Ino
		case m.Content.ExportDir != nil:
			breakOn = c.breakIno != 0 && c.breakIno == m.Content.ExportDir.DirFrag.Ino
			c.bounds[m.Content.ExportDir.DirFrag] = m.Content.ExportDir.Bounds
		}
	}
	c.mu.Unlock()
	c.t.Logf("%s: session %d gen %d seq %d from mds.%d: %s [%s]", c.label, index, m.Generation, m.Sequence, id.PeerName, event.Summary, verdict)
	if !strings.HasPrefix(verdict, "fresh") || m.Content == nil {
		return
	}

	if breakOn {
		// Partial transfer: the transport breaks with the message received
		// and not yet answered; the answer resumes the session.
		before := p.State()
		p.Break()
		// Break faults the transport synchronously. The final export check
		// requires a separate successful resumption for each break.
		c.mu.Lock()
		c.breaks = append(c.breaks, fmt.Sprintf("broke session %d after %s (resumes %d, in seq %d, out seq %d)", index, event.Summary, before.Resumes, before.InSeq, before.OutSeq))
		c.mu.Unlock()
	}
	reply := func(what string, out cephmds.PeerMessage) {
		s, err := m.Reply(ctx, mds.PeerOutbound{Content: &out})
		c.mu.Lock()
		defer c.mu.Unlock()
		if err != nil {
			c.errors = append(c.errors, fmt.Errorf("%s: %w", what, err))
			return
		}
		c.sends = append(c.sends, s)
		c.sendNote = append(c.sendNote, what)
		c.t.Logf("%s: session %d answered %s (generation %d)", c.label, index, what, s.Generation())
	}
	content := m.Content
	switch {
	case content.RankPing != nil && assigned && selfRank == 1 && id.PeerName == 0:
		reply("MMDSMetrics", cephmds.PeerMessage{RankMetrics: &cephmds.RankMetrics{Sequence: content.RankPing.Sequence, Rank: selfRank}})
	case content.Heartbeat != nil && assigned && selfRank == 1 && id.PeerName == 0:
		reply("MHeartbeat", cephmds.PeerMessage{Heartbeat: &cephmds.Heartbeat{Beat: content.Heartbeat.Beat}})
	case content.ExportDirDiscover != nil:
		v := content.ExportDirDiscover
		reply("MExportDirDiscoverAck", cephmds.PeerMessage{ExportDirDiscoverAck: &cephmds.ExportDirDiscoverAck{TID: v.TID, DirFrag: v.DirFrag, Success: true}})
	case content.ExportDirPrep != nil:
		v := content.ExportDirPrep
		reply("MExportDirPrepAck", cephmds.PeerMessage{ExportDirPrepAck: &cephmds.ExportDirPrepAck{TID: v.TID, DirFrag: v.DirFrag, Success: true}})
	case content.ExportDir != nil:
		v := content.ExportDir
		// Migrator::handle_export_ack decodes the imported capabilities
		// as a std::map; this consumer imports none.
		reply("MExportDirAck", cephmds.PeerMessage{ExportDirAck: &cephmds.ExportDirAck{TID: v.TID, DirFrag: v.DirFrag, ImportedCaps: emptyCephMap()}})
	case content.ExportDirFinish != nil && content.ExportDirFinish.Last:
		v := content.ExportDirFinish
		c.mu.Lock()
		if !slices.ContainsFunc(c.claims, func(s cephmds.SubtreeBounds) bool { return s.Root == v.DirFrag }) {
			c.claims = append(c.claims, cephmds.SubtreeBounds{Root: v.DirFrag, Bounds: c.bounds[v.DirFrag]})
			slices.SortFunc(c.claims, func(a, b cephmds.SubtreeBounds) int {
				return cmp.Or(cmp.Compare(a.Root.Ino, b.Root.Ino), cmp.Compare(a.Root.Frag, b.Root.Frag))
			})
		}
		c.mu.Unlock()
	case content.Resolve != nil && selfState == cephmds.StateActive:
		// A survivor answers a recovering rank's resolve with its own
		// subtree claims (MDCache::send_subtree_resolves).
		reply("MMDSResolve", cephmds.PeerMessage{Resolve: c.resolve()})
	case content.CacheRejoin != nil && content.CacheRejoin.Op == cephmds.CacheRejoinWeak && selfState == cephmds.StateActive:
		// A survivor sends a recovering rank its strong rejoin
		// (rejoin_send_rejoins) and acks the weak one
		// (handle_cache_rejoin_weak); this consumer replicates nothing.
		reply("MMDSCacheRejoin strong", cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinStrong}})
		reply("MMDSCacheRejoin ack", cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinAck, ImportedCaps: emptyCephMap()}})
	case content.CacheRejoin != nil && content.CacheRejoin.Op == cephmds.CacheRejoinStrong && selfState == cephmds.StateRejoin:
		// A rejoining rank acks each survivor's strong rejoin
		// (rejoin_send_acks).
		reply("MMDSCacheRejoin ack", cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinAck, ImportedCaps: emptyCephMap()}})
	}
}

// emptyCephMap is an encoded empty std::map.
func emptyCephMap() []byte { return []byte{0, 0, 0, 0} }

// resolve is the consumer's MMDSResolve: its subtree claims and, as a
// stock rank always sends, the snap table client with no pending commit.
func (c *mdsPeerConsumer) resolve() *cephmds.Resolve {
	c.mu.Lock()
	defer c.mu.Unlock()
	// std::list<table_client>: one entry, TABLE_SNAP (1) and an empty set.
	return &cephmds.Resolve{Subtrees: slices.Clone(c.claims), TableClients: []byte{1, 0, 0, 0, 1, 0, 0, 0, 0}}
}

// send sends out to the peer at addresses, dialing it when no session
// exists.
func (c *mdsPeerConsumer) send(ctx context.Context, addresses []ceph.Address, what string, out cephmds.PeerMessage) presence.Send {
	c.t.Helper()
	p, err := c.messenger.DialPeer(ctx, addresses)
	if err != nil {
		c.t.Fatal(what, "dial", err)
	}
	index, _ := c.adopt(ctx, p)
	s, err := p.Send(ctx, p.Identity().Generation, mds.PeerOutbound{Content: &out})
	if err != nil {
		c.t.Fatal(what, err)
	}
	c.mu.Lock()
	c.sends = append(c.sends, s)
	c.sendNote = append(c.sendNote, what)
	c.mu.Unlock()
	c.t.Logf("%s: session %d sent %s (generation %d, dialed %t)", c.label, index, what, s.Generation(), p.Identity().Dialed)
	return s
}

// until polls ok under the consumer's lock.
func (c *mdsPeerConsumer) until(t *testing.T, ctx context.Context, what string, ok func() bool) {
	t.Helper()
	for {
		c.mu.Lock()
		done, errs := ok(), slices.Clone(c.errors)
		c.mu.Unlock()
		if len(errs) != 0 {
			t.Fatal("MDS peer consumer", errs)
		}
		if done {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("MDS peer consumer did not observe", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// count is the number of fresh events matching match. mu held.
func (c *mdsPeerConsumer) count(match func(mdsPeerEvent) bool) int {
	n := 0
	for _, e := range c.events {
		if e.Verdict == mdsPeerFresh && match(e) {
			n++
		}
	}
	return n
}

// exportEvents returns the migrator messages for dirfrag ino in arrival
// order, as summaries. mu held.
func (c *mdsPeerConsumer) exportEvents(ino uint64) []string {
	var out []string
	for _, e := range c.events {
		p := e.Content
		if p == nil {
			continue
		}
		var df cephmds.DirFrag
		switch {
		case p.ExportDirDiscover != nil:
			df = p.ExportDirDiscover.DirFrag
		case p.ExportDirPrep != nil:
			df = p.ExportDirPrep.DirFrag
		case p.ExportDir != nil:
			df = p.ExportDir.DirFrag
		case p.ExportDirFinish != nil:
			df = p.ExportDirFinish.DirFrag
		case p.ExportDirCancel != nil:
			df = p.ExportDirCancel.DirFrag
		case p.ExportDirNotify != nil:
			df = p.ExportDirNotify.Base
		default:
			continue
		}
		if df.Ino == ino {
			out = append(out, e.Summary)
		}
	}
	return out
}

// mdsRoleRank is one Go MDS daemon instance with its messenger and
// consumers.
type mdsRoleRank struct {
	daemon    *mds.Daemon
	messenger *mds.Messenger
	rank      *mdsPeerRankConsumer
	peers     *mdsPeerConsumer
	addresses []ceph.Address
	stop      context.CancelFunc
}

func (r *mdsRoleRank) close() {
	r.stop()
	_ = r.messenger.Close()
	_ = r.daemon.Close()
	r.peers.workers.Wait()
}

// TestCephMDSRolePeerIntegration runs a Go MDS daemon
// (mds.Dial and mds.Daemon.Serve) as rank 1 of the owned filesystem of
// mgr-peer-mds beside its stock MDS at rank 0, the test being the consumer
// above the library, and drives the stock inter-rank exchanges against it
// (daemon/mds part 2, "Finite fixtures" and "Restart oracle").
//
// Rank 1: after `fs set max_mds 2` the MON gives the Go standby rank 1 in
// up:creating; the consumer sets the messenger name to the rank and beacons
// up:active, which the MON publishes (MDSMap::state_transition_valid).
//
// Export: while the stock MDS is the only up rank (a libcephfs mount sends
// its first request to a random up rank, src/client/Client.cc
// choose_target_mds), a native libcephfs client creates two directories,
// pins the first to rank 1 (ceph.dir.pin) and unmounts; the stock rank
// holds the pin in its delayed export-pin queue (MDCache::handle_mdsmap).
// Once rank 1 is active, the stock rank 0 opens an MDS-peer session to the
// Go messenger and sends MExportDirDiscover, MExportDirPrep and
// MExportDir, which the consumer acknowledges with success and an empty
// imported-capability map, and MExportDirFinish (last); the decoded
// dirfrag, path, exporting rank, bounds and transaction IDs are checked
// against the native inode, and rank 0's own subtree map (`get subtrees`)
// shows the directory with authority mds.1.
//
// Restart the Go messenger at the same nonce and endpoint while
// leaving its monitor session intact. A pending dial lets the stock
// reconnect find a replacement link. Check the partial reset at rank 0
// and delivery of the queued discovery to that replacement.
//
// Partial transfer: the second directory is exported through the stock
// admin socket (`export dir`, MDSRank::_command_export_dir); the consumer
// breaks the transport right after MExportDirPrep and again after
// MExportDir arrive, before answering; each answer resumes the session
// (lossless_peer). The observed outcome is recorded: each message is
// delivered once, in the same generation, and rank 0 completes the export
// rather than cancelling it (no MExportDirCancel), because a resumed
// session is no fault at rank 0's MDS layer.
//
// After stock recovery, the fixture enables balance_automate. Rank 1
// answers each new ping with empty metrics using the same sequence and
// each heartbeat with zero load for that beat. Require the corresponding
// rank-0 handler logs for both. A Messenger ACK alone is insufficient.
//
// Stock restart: `ceph mds fail` of the stock GID; the stock daemon
// respawns with a new address vector and the MON gives it rank 0 again.
// The consumer marks the previous vector down when its map shows the rank
// with a new incarnation; the new instance reaches the Go messenger on a
// new connection, sends its MMDSMap first, its MMDSResolve, which the
// consumer answers with its subtree claims (the imported directories) and
// the snap table client, and its weak MMDSCacheRejoin, which the consumer
// answers with an empty strong rejoin and an empty ack; rank 0 then
// reaches up:active and its subtree map still gives both directories to
// mds.1.
//
// The Go daemon closes and a new instance boots with a new GID. CRC
// reuses the address and nonce. Secure uses a fresh pair. The MON assigns
// rank 1 in up:replay. The consumer walks it through resolve (its own MMDSResolve with the
// same claims, and rank 0's), reconnect, rejoin (rank 0, a survivor, sends
// its strong rejoin, which the consumer acks, and acks the consumer's weak
// rejoin) to up:active. Rank 0 reaches
// the new instance on new sessions only; nothing written to the previous
// instance arrives (every session of the new messenger starts at sequence
// 1 in generation 1), and the consumer's stale-source rule is applied to
// every delivered message with its verdicts recorded.
//
// The consumer holds no metadata cache: its acks claim no replica and no
// imported capability, which the pinned handlers accept
// (MDCache::handle_cache_rejoin_ack, Migrator::handle_export_ack).
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mds/Migrator.cc (export_dir,
// dispatch_export_dir, handle_export_discover_ack, export_frozen,
// handle_export_prep_ack, export_go_synced, handle_export_ack,
// export_logged_finish, export_finish, export_try_cancel),
// ceph/ceph/blob/v20.2.4/src/mds/MDCache.cc (send_subtree_resolves,
// handle_resolve, rejoin_send_rejoins, handle_cache_rejoin_weak,
// handle_cache_rejoin_strong, handle_cache_rejoin_ack),
// ceph/ceph/blob/v20.2.4/src/mds/MDSRank.cc (is_stale_message,
// send_message_mds, MDSRankDispatcher::handle_mds_map),
// ceph/ceph/blob/v20.2.4/src/mds/MDBalancer.cc (handle_export_pins),
// ceph/ceph/blob/v20.2.4/src/mds/MDSMap.cc (state_transition_valid).
//
//spec:live MDS daemon peer and client sessions
//ceph:cluster osd=1 capabilities=mds-role-control,mds-role-peer,mgr-daemon-control,mgr-peer-mds
//mixed:cluster ceph=21.2.2 peers_ceph=20.2.6 key_type=aes connection_mode=crc osd=1 capabilities=mds-role-control,mds-role-peer,mgr-daemon-control,mgr-peer-mds
//ceph:cluster key_type=aes connection_mode=crc osd=1 capabilities=mds-role-control,mds-role-peer,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
func TestCephMDSRolePeerIntegration(t *testing.T) {
	controlDir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	answer, err := mgrPeerMDS(ctx, controlDir, "mds-peer-mds-admission", "admission")
	if err != nil {
		t.Fatal("MDS admission", err)
	}
	if !answer.Admitted {
		t.Skip("an owned MDS requires this test alone with fixture capability mgr-peer-mds")
	}
	if !mdsRole(t, ctx, controlDir, "mds-peer-role-admission", "admission").Admitted || !mdsRolePeer(t, ctx, controlDir, "mds-peer-admission", "admission").Admitted {
		t.Skip("the Go MDS rank requires this test alone with fixture capabilities mds-role-control and mds-role-peer")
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
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)

	started, err := mgrPeerMDS(ctx, controlDir, "mds-peer-start", "start")
	finished := false
	defer func() {
		if finished {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		mdsRolePeer(t, cleanup, controlDir, "mds-peer-fs-fail-deferred", "fs-fail")
		receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-peer-finish-deferred", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("owned filesystem cleanup: %v %+v", err, receipt)
		}
	}()
	if err != nil || started.Error != "" || len(started.MDS) != 1 || started.FSCID == 0 {
		t.Fatalf("owned filesystem with one MDS: %v %+v", err, started)
	}
	stockGID := started.MDS[0].GID
	stock, _, ok := fsDump(t, ctx, controlDir, "mds-peer-stock").find(stockGID)
	if !ok {
		t.Fatal("the stock MDS is not in the native FSMap")
	}
	t.Logf("owned filesystem %s (fscid %d), stock mds.%s GID %d %s", started.Filesystem, started.FSCID, stock.Name, stockGID, stock.State)
	if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-debug", "debug", "7"); r.Error != "" {
		t.Fatal("stock MDS debug level", r.Error)
	}

	name := fmt.Sprintf("gomds%d", time.Now().UnixNano()%1_000_000)
	entity := "mds." + name
	key, err := testcluster.CreateKey(ctx, admin, base.ConnectionMode, entity, "mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds")
	if err != nil {
		t.Fatal("MDS credential", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	fsid := admin.Snapshot().FSID
	fsidBytes, err := hexUUID(fsid.String())
	if err != nil {
		t.Fatal(err)
	}

	// start boots one Go MDS instance with the requested listener, the
	// daemon, its MDS messenger and both consumers.
	serve := func(daemon *mds.Daemon, l *rankListener) (*mds.Messenger, error) {
		return daemon.Serve(mds.MessengerOptions{Listener: l, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 10 * time.Second,
			AuthorizePeer: func(_ context.Context, id mds.PeerIdentity) error {
				if !id.Dialed && !strings.HasPrefix(id.Entity, "mds.") {
					return errors.New("only MDS peers are expected")
				}
				return nil
			}})
	}
	var listener *rankListener
	start := func(label string, claims []cephmds.SubtreeBounds, reuse *ceph.Address) *mdsRoleRank {
		localMu.Lock()
		host := local
		localMu.Unlock()
		endpoint := net.JoinHostPort(host.String(), "0")
		if reuse != nil {
			endpoint = reuse.Endpoint.String()
		}
		bound, err := net.Listen("tcp4", endpoint)
		if err != nil {
			t.Fatal(err)
		}
		var nonce [4]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			t.Fatal(err)
		}
		addresses := []ceph.Address{{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
		// Put the first instance above the stock nonce in Messenger address
		// order so that the inbound connection wins a simultaneous dial.
		if label == "go-1" {
			addresses[0].Nonce = 0x7fffffff
		}
		if reuse != nil {
			addresses[0].Nonce = reuse.Nonce
		}
		l := &rankListener{Listener: bound, ctx: ctx}
		listener = l
		dial := func(call context.Context, network, endpoint string) (net.Conn, error) {
			if g := l.restart.Load(); g != nil && g.endpoint == endpoint {
				g.once.Do(func() { close(g.dialing) })
				<-call.Done()
				return nil, call.Err()
			}
			return base.DialContext(call, network, endpoint)
		}
		daemon, err := mds.Dial(ctx, mds.Options{Monitors: base.Monitors, Identity: entity, Key: key,
			ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, Addresses: addresses, DialContext: dial})
		if err != nil {
			_ = bound.Close()
			t.Fatal(label, err)
		}
		if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
			t.Fatal(label, "rotating MDS secrets", err)
		}
		messenger, err := serve(daemon, l)
		if err != nil {
			t.Fatal(label, err)
		}
		gid := daemon.Identity().GlobalID
		rank := &mdsPeerRankConsumer{gid: gid, messenger: messenger, mdsRankConsumer: mdsRankConsumer{t: t, daemon: daemon, state: cephmds.StateBoot,
			base: cephmds.Beacon{FSID: fsidBytes, Name: name, GlobalID: gid, MDSFeatures: stock.Features,
				Compat:  cephmds.CompatSet{Compatible: nativeFeatureSet(t, stock.Compat.Compat), ReadOnlyCompatible: nativeFeatureSet(t, stock.Compat.ROCompat), Incompatible: nativeFeatureSet(t, stock.Compat.Incompat)},
				SysInfo: mdsSysInfo(t, addresses[0].Endpoint.String())}}}
		peers := newMDSPeerConsumer(t, label, messenger, rank, claims)
		run, stop := context.WithCancel(ctx)
		peers.workers.Go(func() { rank.run(run) })
		peers.workers.Go(func() { rank.beacons(run) })
		peers.workers.Go(func() { peers.accept(run, messenger) })
		t.Logf("%s: mds.%s GID %d messenger at %v", label, name, gid, addresses)
		return &mdsRoleRank{daemon: daemon, messenger: messenger, rank: rank, peers: peers, addresses: addresses, stop: stop}
	}

	first := start("go-1", nil, nil)
	defer first.close()
	gid := first.daemon.Identity().GlobalID
	awaitFSDump(t, ctx, controlDir, "mds-peer-standby", func(d nativeFSDump) bool {
		info, fs, ok := d.find(gid)
		return ok && fs == 0 && info.State == "up:standby"
	})

	var (
		dirA string
		dirB string
		inoA uint64
		inoB uint64
	)
	mdsPhase(t, "prepare_directories", func() {
		// The directories, while the stock MDS is the only up rank.
		directory := func(label, action, dir, pin string) uint64 {
			r := mdsRolePeer(t, ctx, controlDir, label, action, dir)
			if r.Error != "" || r.Pin == nil || r.Pin.Pin != pin {
				t.Fatalf("%s /%s: %+v", action, dir, r)
			}
			t.Logf("libcephfs created /%s (inode %#x) with ceph.dir.pin %s", dir, r.Pin.Ino, r.Pin.Pin)
			return r.Pin.Ino
		}
		dirA = fmt.Sprintf("peera%d", time.Now().UnixNano()%1_000_000)
		dirB = fmt.Sprintf("peerb%d", time.Now().UnixNano()%1_000_000)
		inoA = directory("mds-peer-pin-a", "pin", dirA, "1")
		inoB = directory("mds-peer-mkdir-b", "mkdir", dirB, "-1")
	})
	var stock0 []ceph.Address
	mdsPhase(t, "acquire_rank_one", func() {
		// Rank 1: max_mds 2 gives the standby a new rank.
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-max-mds", "max-mds", "2"); r.Error != "" {
			t.Fatal("max_mds 2", r.Error)
		}
		var assigned int32
		first.rank.until(t, ctx, "rank 1", func() bool {
			rank, state, ok := first.rank.published()
			assigned = state
			return ok && rank == 1 && (state == cephmds.StateCreating || state == cephmds.StateStarting)
		})
		t.Logf("the MON gave GID %d rank 1 in state %d", gid, assigned)
		if err := first.daemon.SetMessengerName(1); err != nil {
			t.Fatal(err)
		}
		first.rank.want(cephmds.StateActive)
		awaitFSDump(t, ctx, controlDir, "mds-peer-rank1-active", func(d nativeFSDump) bool {
			info, fs, ok := d.find(gid)
			return ok && fs == started.FSCID && info.Rank == 1 && info.State == "up:active"
		})
		stock0, ok = first.rank.rankAddresses(0)
		if !ok {
			t.Fatal("rank 0 is not up in the consumer's map")
		}
		t.Logf("rank 1 up:active beside rank 0 at %v", stock0)
	})
	var (
		finishedExport func(c *mdsPeerConsumer, ino uint64) func() bool
		peers          *mdsPeerConsumer
	)
	mdsPhase(t, "export_pinned_directory", func() {
		// Export: the directory pinned to rank 1.
		finishedExport = func(c *mdsPeerConsumer, ino uint64) func() bool {
			return func() bool {
				return c.count(func(e mdsPeerEvent) bool {
					return e.Content != nil && e.Content.ExportDirFinish != nil && e.Content.ExportDirFinish.DirFrag.Ino == ino && e.Content.ExportDirFinish.Last
				}) == 1
			}
		}
		peers = first.peers
		peers.until(t, ctx, "the export of /"+dirA, finishedExport(peers, inoA))
		peers.mu.Lock()
		sequenceA := peers.exportEvents(inoA)
		var discover *cephmds.ExportDirDiscover
		var prep *cephmds.ExportDirPrep
		var export *cephmds.ExportDir
		for _, e := range peers.events {
			if p := e.Content; p != nil && e.Verdict == mdsPeerFresh {
				switch {
				case p.ExportDirDiscover != nil && p.ExportDirDiscover.DirFrag.Ino == inoA:
					discover = p.ExportDirDiscover
				case p.ExportDirPrep != nil && p.ExportDirPrep.DirFrag.Ino == inoA:
					prep = p.ExportDirPrep
				case p.ExportDir != nil && p.ExportDir.DirFrag.Ino == inoA:
					export = p.ExportDir
				}
			}
		}
		peers.mu.Unlock()
		t.Logf("stock export sequence of /%s: %v", dirA, sequenceA)
		if discover == nil || prep == nil || export == nil || len(sequenceA) != 4 ||
			discover.From != 0 || discover.Path.Path != dirA || discover.Path.Ino != 1 || discover.DirFrag.Frag != 0 ||
			prep.TID != discover.TID || export.TID != discover.TID || len(prep.BaseDir) == 0 || len(export.ExportData) == 0 || len(prep.Bystanders) != 0 {
			t.Fatalf("export of /%s: discover %+v prep %+v export %+v sequence %v", dirA, discover, prep, export, sequenceA)
		}
		awaitSubtree(t, ctx, controlDir, "mds-peer-subtrees-a", "/"+dirA, 1)
		t.Logf("rank 0's subtree map gives /%s to mds.1", dirA)
	})
	var claims []cephmds.SubtreeBounds
	mdsPhase(t, "resume_partial_export", func() {
		// Partial transfer: breaks after MExportDirPrep and MExportDir arrive.
		peers.mu.Lock()
		resumesBefore := map[int]uint64{}
		for i, s := range peers.sessions {
			resumesBefore[i] = s.State().Resumes
		}
		peers.mu.Unlock()
		peers.mu.Lock()
		peers.breakIno = inoB
		peers.mu.Unlock()
		// Recreate the rank's messenger at exactly the advertised address.
		// An empty local link answers the old SESSION_RECONNECT with a partial
		// reset. The retained MExportDirDiscover must reach the new link.
		var endpoint string
		for _, a := range stock0 {
			if a.Type == 2 {
				endpoint = a.Endpoint.String()
				break
			}
		}
		g := &rankRestart{endpoint: endpoint, dialing: make(chan struct{}), release: make(chan struct{})}
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-trace-reset", "trace-reset"); r.Error != "" {
			t.Fatal(r.Error)
		}
		listener.restart.Store(g)
		restartCtx, endRestart := context.WithTimeout(ctx, 45*time.Second)
		defer endRestart()
		unblock := sync.OnceFunc(func() { close(g.release) })
		defer unblock()
		if endpoint == "" {
			t.Fatal("no stock msgr2 address")
		}
		if err := first.messenger.Close(); err != nil {
			t.Fatal(err)
		}
		rebound, err := net.Listen("tcp4", first.addresses[0].Endpoint.String())
		if err != nil {
			t.Fatal(err)
		}
		listener.Listener = rebound
		replacement, err := serve(first.daemon, listener)
		if err != nil {
			t.Fatal(err)
		}
		first.rank.mu.Lock()
		first.rank.messenger = replacement
		first.rank.mu.Unlock()
		first.messenger, peers.messenger = replacement, replacement
		peers.workers.Go(func() { peers.accept(ctx, replacement) })
		type dialResult struct {
			p   *mds.Peer
			err error
		}
		connected := make(chan dialResult, 1)
		go func() { p, e := first.messenger.DialPeer(restartCtx, stock0); connected <- dialResult{p, e} }()
		select {
		case <-g.dialing:
		case <-restartCtx.Done():
			t.Fatal("replacement peer did not dial")
		}
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-export-b", "export", dirB); r.Error != "" || !exportDirSucceeded(r.Output) {
			t.Fatalf("export dir /%s: %+v", dirB, r)
		}
		unblock()
		select {
		case result := <-connected:
			if result.err != nil {
				t.Fatal(result.err)
			}
			listener.restart.Store(nil)
			id := result.p.Identity()
			if id.Dialed || id.Generation != 1 || id.PeerName != 0 || !slices.Equal(id.Addresses, stock0) {
				t.Fatalf("replacement peer %+v", id)
			}
			index, _ := peers.adopt(ctx, result.p)
			peers.until(t, restartCtx, "retained discover on replacement session", func() bool {
				return peers.count(func(e mdsPeerEvent) bool {
					return e.Session == index && e.Generation == 1 && e.Verdict == mdsPeerFresh && e.Content != nil && e.Content.ExportDirDiscover != nil && e.Content.ExportDirDiscover.DirFrag.Ino == inoB
				}) == 1
			})
			r := mdsRolePeer(t, ctx, controlDir, "mds-peer-reset-log", "log")
			if r.Error != "" || !slices.ContainsFunc(r.Log, func(line string) bool {
				return strings.Contains(line, first.addresses[0].Endpoint.String()) && (strings.Contains(line, "received session reset full=0") || strings.Contains(line, "received session reset full=false"))
			}) {
				t.Fatalf("stock peer did not report partial reset: %s %v", r.Error, r.Log)
			}
			t.Logf("same-address peer restart: stock rank 0 delivered discover on session %d generation 1", index)
		case <-restartCtx.Done():
			t.Fatal("rank 0 did not continue the replacement session")
		}
		t.Logf("rank 0's admin socket exports /%s to rank 1", dirB)
		peers.until(t, ctx, "the export of /"+dirB+" or its cancel", func() bool {
			return finishedExport(peers, inoB)() || peers.count(func(e mdsPeerEvent) bool {
				return e.Content != nil && e.Content.ExportDirCancel != nil && e.Content.ExportDirCancel.DirFrag.Ino == inoB
			}) != 0
		})
		peers.mu.Lock()
		sequenceB := peers.exportEvents(inoB)
		breaks := slices.Clone(peers.breaks)
		dups := slices.Clone(peers.dups)
		resumed := map[int][2]uint64{}
		for i, s := range peers.sessions {
			resumed[i] = [2]uint64{resumesBefore[i], s.State().Resumes}
		}
		preps := peers.count(func(e mdsPeerEvent) bool {
			return e.Content != nil && e.Content.ExportDirPrep != nil && e.Content.ExportDirPrep.DirFrag.Ino == inoB
		})
		exports := peers.count(func(e mdsPeerEvent) bool {
			return e.Content != nil && e.Content.ExportDir != nil && e.Content.ExportDir.DirFrag.Ino == inoB
		})
		peers.mu.Unlock()
		t.Logf("stock export sequence of /%s with breaks %v: %v; resumes per session (before, after) %v", dirB, breaks, sequenceB, resumed)
		var twice bool
		for _, pair := range resumed {
			if pair[1] >= pair[0]+2 {
				twice = true
			}
		}
		if !twice || len(breaks) != 2 || preps != 1 || exports != 1 || len(dups) != 0 {
			t.Fatalf("partial transfer of /%s: breaks %v, preps %d, exports %d, duplicates %v", dirB, breaks, preps, exports, dups)
		}
		peers.mu.Lock()
		completed := finishedExport(peers, inoB)()
		peers.mu.Unlock()
		if !completed {
			t.Fatalf("rank 0 cancelled the export of /%s after a resumed session: %v", dirB, sequenceB)
		}
		awaitSubtree(t, ctx, controlDir, "mds-peer-subtrees-b", "/"+dirB, 1)
		t.Logf("rank 0 completed the export of /%s across two resumed transports; its subtree map gives it to mds.1", dirB)
		peers.mu.Lock()
		claims = slices.Clone(peers.claims)
		peers.mu.Unlock()
		if len(claims) != 2 {
			t.Fatalf("consumer subtree claims %v", claims)
		}
	})
	var subtrees []nativeSubtree
	mdsPhase(t, "restart_stock_rank", func() {
		// Stock restart: rank 0 fails, respawns and recovers with the Go rank.
		if r := mdsRole(t, ctx, controlDir, "mds-peer-fail-stock", "fail", strconv.FormatUint(stockGID, 10)); r.Error != "" {
			t.Fatal("fail the stock MDS", r.Error)
		}
		var stockAgain nativeMDSInfo
		awaitFSDump(t, ctx, controlDir, "mds-peer-stock-recovered", func(d nativeFSDump) bool {
			for _, fs := range d.Filesystems {
				for _, info := range fs.MDSMap.Info {
					if info.Rank == 0 && info.GID != stockGID && info.State == "up:active" {
						stockAgain = info
						return true
					}
				}
			}
			return false
		})
		t.Logf("stock mds.%s back at rank 0 as GID %d incarnation %d", stockAgain.Name, stockAgain.GID, stockAgain.Incarnation)
		peers.mu.Lock()
		resolves := peers.count(func(e mdsPeerEvent) bool { return e.Content != nil && e.Content.Resolve != nil })
		weak := peers.count(func(e mdsPeerEvent) bool {
			return e.Content != nil && e.Content.CacheRejoin != nil && e.Content.CacheRejoin.Op == cephmds.CacheRejoinWeak
		})
		answered := slices.Clone(peers.sendNote)
		peers.mu.Unlock()
		first.rank.mu.Lock()
		markDowns := slices.Clone(first.rank.markDowns)
		first.rank.mu.Unlock()
		t.Logf("stock restart: resolves %d, weak rejoins %d, consumer sends %v, mark-downs %v", resolves, weak, answered, markDowns)
		if resolves == 0 || weak == 0 || len(markDowns) == 0 {
			t.Fatalf("stock restart: resolves %d, weak rejoins %d, mark-downs %v", resolves, weak, markDowns)
		}
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-debug-again", "debug", "7"); r.Error != "" {
			t.Fatal("stock MDS debug level", r.Error)
		}
		subtrees = stockSubtrees(t, ctx, controlDir, "mds-peer-subtrees-restarted")
		for _, dir := range []string{dirA, dirB} {
			if a, b, ok := subtreeAuth(subtrees, "/"+dir); !ok || a != 1 || b != -2 {
				t.Fatalf("after its restart rank 0 does not give /%s to mds.1: %+v", dir, subtrees)
			}
		}
	})
	mdsPhase(t, "match_peer_heartbeats", func() {
		// Match independent rank-0 handler logs to the two separate counters.
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-services", "services"); r.Error != "" {
			t.Fatal(r.Error)
		}
		serviceCtx, stopServices := context.WithTimeout(ctx, 90*time.Second)
		defer stopServices()
		peers.mu.Lock()
		startEvent := len(peers.events)
		peers.mu.Unlock()
		updates := "0"
		if testcluster.ReleaseOf(t, "mds").Number >= 21 {
			updates = "0+0" // client and subvolume metrics (MetricAggregator.cc)
		}
		var ping, beat bool
		for round := 0; !ping || !beat; round++ {
			select {
			case <-serviceCtx.Done():
				t.Fatalf("stock responses: ping %t heartbeat %t", ping, beat)
			case <-time.After(time.Second):
			}
			r := mdsRolePeer(t, ctx, controlDir, fmt.Sprintf("mds-peer-service-log-%d", round), "log")
			if r.Error != "" {
				t.Fatal(r.Error)
			}
			peers.mu.Lock()
			for _, event := range peers.events[startEvent:] {
				if event.Content == nil || event.Verdict != mdsPeerFresh {
					continue
				}
				for _, line := range r.Log {
					if v := event.Content.RankPing; !ping && v != nil && strings.HasSuffix(line, fmt.Sprintf("applying %s updates for rank=1 with sequence number %d", updates, v.Sequence)) {
						ping = true
						t.Log("stock:", line)
					}
					if v := event.Content.Heartbeat; !beat && v != nil && strings.Contains(line, fmt.Sprintf("got heartbeat %d from 1 ", v.Beat)) {
						beat = true
						t.Log("stock:", line)
					}
				}
			}
			peers.mu.Unlock()
		}
	})
	var second *mdsRoleRank
	defer func() {
		if second != nil {
			second.close()
		}
	}()
	mdsPhase(t, "restart_go_rank", func() {
		// Recreate the entire role, including its MON connection.
		first.close()
		if r := mdsRole(t, ctx, controlDir, "mds-peer-fail-go", "fail", strconv.FormatUint(gid, 10)); r.Error != "" {
			t.Fatal("fail the Go MDS", r.Error)
		}
		var reuse *ceph.Address
		if nativeProfile().ConnectionMode == "crc" {
			reuse = &first.addresses[0]
		}
		second = start("go-2", claims, reuse)
		gid2 := second.daemon.Identity().GlobalID
		if gid2 == 0 || gid2 == gid {
			t.Fatal("Go MDS did not acquire a new GID")
		}
		second.rank.until(t, ctx, "rank 1 in up:replay", func() bool {
			rank, state, ok := second.rank.published()
			return ok && rank == 1 && state == cephmds.StateReplay
		})
		if err := second.daemon.SetMessengerName(1); err != nil {
			t.Fatal(err)
		}
		second.rank.want(cephmds.StateResolve)
		second.rank.until(t, ctx, "up:resolve", func() bool { _, state, _ := second.rank.published(); return state == cephmds.StateResolve })
		stock0, ok = second.rank.rankAddresses(0)
		if !ok {
			t.Fatal("rank 0 is not up in the new instance's map")
		}
		if reuse != nil {
			published, up := second.rank.rankAddresses(1)
			if !up || !slices.Equal(published, first.addresses) || !slices.Equal(second.addresses, first.addresses) {
				t.Fatal("restarted Go rank changed its endpoint or nonce", published)
			}
		}
		second.peers.send(ctx, stock0, "MMDSResolve", cephmds.PeerMessage{Resolve: second.peers.resolve()})
		second.peers.until(t, ctx, "rank 0's MMDSResolve", func() bool {
			return second.peers.count(func(e mdsPeerEvent) bool { return e.Content != nil && e.Content.Resolve != nil }) != 0
		})
		second.rank.want(cephmds.StateReconnect)
		second.rank.until(t, ctx, "up:reconnect", func() bool { _, state, _ := second.rank.published(); return state == cephmds.StateReconnect })
		second.rank.want(cephmds.StateRejoin)
		second.rank.until(t, ctx, "up:rejoin", func() bool { _, state, _ := second.rank.published(); return state == cephmds.StateRejoin })
		second.peers.send(ctx, stock0, "MMDSCacheRejoin weak", cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinWeak}})
		second.peers.until(t, ctx, "rank 0's rejoin ack and strong rejoin", func() bool {
			ack := second.peers.count(func(e mdsPeerEvent) bool {
				return e.Content != nil && e.Content.CacheRejoin != nil && e.Content.CacheRejoin.Op == cephmds.CacheRejoinAck
			})
			strong := second.peers.count(func(e mdsPeerEvent) bool {
				return e.Content != nil && e.Content.CacheRejoin != nil && e.Content.CacheRejoin.Op == cephmds.CacheRejoinStrong
			})
			return ack != 0 && strong != 0
		})
		second.rank.want(cephmds.StateActive)
		awaitFSDump(t, ctx, controlDir, "mds-peer-go-recovered", func(d nativeFSDump) bool {
			info, fs, ok := d.find(gid2)
			return ok && fs == started.FSCID && info.Rank == 1 && info.State == "up:active"
		})
		second.rank.until(t, ctx, "recovered Go rank in the local map", func() bool {
			rank, state, up := second.rank.published()
			return up && rank == 1 && state == cephmds.StateActive
		})
		second.peers.mu.Lock()
		var firstSeq []string
		seen := map[[2]uint64]bool{}
		for _, e := range second.peers.events {
			key := [2]uint64{uint64(e.Session), e.Generation}
			if !seen[key] {
				seen[key] = true
				firstSeq = append(firstSeq, fmt.Sprintf("session %d generation %d first seq %d (%s)", e.Session, e.Generation, e.Sequence, e.Summary))
				if e.Generation != 1 || e.Sequence != 1 {
					second.peers.errors = append(second.peers.errors, fmt.Errorf("the new instance's session %d began at generation %d seq %d", e.Session, e.Generation, e.Sequence))
				}
			}
		}
		verdicts := map[string]int{}
		for k, v := range second.peers.verdicts {
			verdicts[k] = v
		}
		var restarted []string
		for i, s := range second.peers.sessions {
			id := s.Identity()
			restarted = append(restarted, fmt.Sprintf("session %d dialed %t generation %d peer restarted %t", i, id.Dialed, id.Generation, id.PeerRestarted))
		}
		errs := slices.Clone(second.peers.errors)
		second.peers.mu.Unlock()
		t.Logf("new instance GID %d: sessions %v; first messages %v; stale-source verdicts %v", gid2, restarted, firstSeq, verdicts)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		subtrees = awaitSubtree(t, ctx, controlDir, "mds-peer-subtrees-go-restarted", "/"+dirB, 1)
		for _, dir := range []string{dirA, dirB} {
			if a, b, ok := subtreeAuth(subtrees, "/"+dir); !ok || a != 1 || b != -2 {
				t.Fatalf("after the Go restart rank 0 does not give /%s to mds.1: %+v", dir, subtrees)
			}
		}
		first.peers.mu.Lock()
		t.Logf("first instance stale-source verdicts %v", first.peers.verdicts)
		first.peers.mu.Unlock()
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-log", "log"); r.Error == "" {
			for _, line := range r.Log {
				t.Log("stock:", line)
			}
		}
	})
	mdsPhase(t, "remove_filesystem", func() {
		if r := mdsRolePeer(t, ctx, controlDir, "mds-peer-fs-fail", "fs-fail"); r.Error != "" {
			t.Fatal("fail the filesystem", r.Error)
		}
		second.close()
		finish, err := mgrPeerMDS(ctx, controlDir, "mds-peer-finish", "finish")
		finished = true
		if err != nil || finish.Error != "" || !finish.Cleanup.Confirmed {
			t.Fatalf("owned filesystem cleanup: %v %+v", err, finish)
		}
		t.Logf("cleanup: filesystem and pools removed, %d MDS container(s) gone", finish.Cleanup.Containers)
	})
}

// TestMDSPeerStaleSourceRule checks the consumer's stale-source rule of
// TestCephMDSRolePeerIntegration against the cases of
// MDSRank::is_stale_message.
func TestMDSPeerStaleSourceRule(t *testing.T) {
	endpoint := netip.MustParseAddrPort("192.0.2.10:6800")
	current := []ceph.Address{{Type: 2, Nonce: 7, Endpoint: endpoint}}
	m := &cephmds.MDSMap{Up: []cephmds.RankGID{{Rank: 0, GID: 41}},
		Daemons: []cephmds.Daemon{{GID: 41, Rank: 0, State: cephmds.StateActive, Addresses: current}, {GID: 42, Rank: -1, State: cephmds.StateStandby}}}
	same := slices.Clone(current)
	old := []ceph.Address{{Type: 2, Nonce: 6, Endpoint: endpoint}}
	resolve, expire, mdsMap := ceph.MDSResolveMessage, ceph.MDSCacheExpireMessage, ceph.MDSMapMessage
	for _, c := range []struct {
		name      string
		m         *cephmds.MDSMap
		rank      uint64
		addresses []ceph.Address
		current   bool
		kind      uint16
		want      string
	}{
		{"current session", m, 0, same, true, resolve, mdsPeerFresh},
		{"rank down", m, 1, same, true, resolve, mdsPeerDropDown},
		{"no map", nil, 0, same, true, resolve, mdsPeerDropDown},
		{"previous instance", m, 0, old, true, resolve, mdsPeerDropSession},
		{"ended session of the current vector", m, 0, same, false, resolve, mdsPeerDropSession},
		{"map from a down rank", m, 1, old, true, mdsMap, mdsPeerReadMap},
		{"map from a previous instance", m, 0, old, false, mdsMap, mdsPeerReadMap},
		{"expire on an ended session of the current vector", m, 0, same, false, expire, mdsPeerReadExpire},
		{"expire from a previous instance", m, 0, old, true, expire, mdsPeerDropSession},
		{"expire from a down rank", m, 1, same, true, expire, mdsPeerDropDown},
		{"name past the rank range", m, mds.RankNone, same, true, resolve, mdsPeerUnknownSession},
	} {
		if got := mdsPeerStale(c.m, c.rank, c.addresses, c.current, c.kind); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// exportDirSucceeded reports whether the output of the stock admin socket
// command `export dir` (MDSRank::command_export_dir) carries return_code 0.
func exportDirSucceeded(output json.RawMessage) bool {
	var result struct {
		ReturnCode *int `json:"return_code"`
		Results    *struct {
			ReturnCode *int `json:"return_code"`
		} `json:"results"`
	}
	if json.Unmarshal(output, &result) != nil {
		return false
	}
	if result.Results != nil {
		result.ReturnCode = result.Results.ReturnCode
	}
	return result.ReturnCode != nil && *result.ReturnCode == 0
}
