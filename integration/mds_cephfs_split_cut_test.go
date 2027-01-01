package integration_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// The test cuts the connection between two split reconnect fragments.
// The client's MDS dials go straight to the daemon, without the
// recovery relay, so the cut sees the byte stream the Messenger writes. A
// write is no unit of the protocol: the Messenger sends queued small frames
// with one write, so one write may carry both fragments, and each may also
// have its own. The cut therefore works on the end of the first
// fragment's frame, a position in the stream, wherever the writes begin and
// end. It is armed for the next dial of the replacement's endpoint. On that
// connection every byte up to that position reaches the daemon connection,
// no byte after it does, and the connection is closed: at once if the same
// write holds more, or at the next write. The product then resumes its
// Messenger session on a new connection. Nothing here changes frame contents.
//
// What locates the end of the first fragment depends on the connection mode:
//
//   - crc: frames are plaintext. Each write is decoded into its Messenger
//     frames (transport.Reader, CRCs checked) and each MESSAGE frame as
//     MClientReconnect (mds.DecodeReconnect). The passed frame must be the
//     first MClientReconnect, marked "more"; the first withheld frame must be
//     the MClientReconnect of the next message sequence.
//   - secure: frames are encrypted and only lengths are observable. The test
//     splits the same state under the same bound (planSplitCut) and takes
//     each fragment's exact on-wire length from the secure frame codec. The
//     first fragment is located only in a write of exactly its length or of
//     exactly both lengths together, so a write with any other frame in it is
//     never cut, and the check fails.
//
// Two observations that do not depend on that position confirm it in both
// modes. The replacement's per-capability log must place the inodes of the
// two fragments in its first two reconnect messages. And the first
// message-sized write on the resumed connection must be the second
// fragment alone: the client sends again exactly what the daemon's resume
// answer did not acknowledge, so the daemon had received the first fragment
// in full and nothing of the second as a message.

// splitCutFragment is one planned fragment: its inodes and the length of its
// frame on a secure connection.
type splitCutFragment struct {
	Bytes  int
	Inodes []uint64
}

// planSplitCut splits a reconnect state as the client does (capabilities in
// inode order, as many as the message bound admits, realms in the last
// message) and measures the secure frame of each fragment.
func planSplitCut(caps []cephmds.CapReconnect, realms []cephmds.RealmReconnect, limit uint32) ([]splitCutFragment, error) {
	caps = slices.Clone(caps)
	slices.SortFunc(caps, func(a, b cephmds.CapReconnect) int { return cmp.Compare(a.Ino, b.Ino) })
	var plan []splitCutFragment
	for {
		n, more := len(caps), false
		m, err := mdsproto.EncodeReconnect(caps, realms, false)
		for err == nil && m.FrameSize() > uint64(limit) {
			// The realms alone may need another message.
			if more {
				n--
			}
			if more = true; n == 0 {
				return nil, errors.New("a reconnect capability exceeds the message bound")
			}
			m, err = mdsproto.EncodeReconnect(caps[:n], nil, true)
		}
		if err != nil {
			return nil, err
		}
		var frame bytes.Buffer
		w := transport.NewWriter(&frame, 1<<20)
		// The length does not depend on the key.
		if err := w.EnableSecure(make([]byte, 16), make([]byte, 12)); err != nil {
			return nil, err
		}
		if err := w.Write(transport.MessageFrame(m)); err != nil {
			return nil, err
		}
		f := splitCutFragment{Bytes: frame.Len()}
		for _, c := range caps[:n] {
			f.Inodes = append(f.Inodes, c.Ino)
		}
		if plan = append(plan, f); !more {
			return plan, nil
		}
		caps = caps[n:]
	}
}

// splitCutFrame is one decoded frame on the crc row, Bytes long on the wire.
type splitCutFrame struct {
	Bytes    int
	Tag      uint8
	Type     uint16 `json:",omitempty"`
	Sequence uint64 `json:",omitempty"`
	More     bool   `json:",omitempty"`
	Inodes   []uint64
	Error    string `json:",omitempty"`
}

// splitCutWrite is one write: its length, the bytes the daemon connection
// accepted and, on the crc row, its frames. A write that is not a run of
// whole frames (the banner) has one frame with an error.
type splitCutWrite struct {
	Bytes, Forwarded int
	Frames           []*splitCutFrame `json:",omitempty"`
}

// splitCutEvidence is the retained record of the cut.
type splitCutEvidence struct {
	Endpoint string
	// Mode is the connection mode, Witness "frame" (crc) or "length".
	Mode, Witness string
	// Plan is the test's own split of the state.
	Plan []splitCutFragment
	// Writes are the writes on the cut connection in order, up to the cut.
	Writes []splitCutWrite
	// PassedFragmentBytes is the length of the first fragment's frame, which
	// passed in full. WithheldBytes counts the bytes of the write at the cut
	// that were not forwarded, and SharedWrite tells that this write also
	// held the first fragment.
	PassedFragmentBytes, WithheldBytes int
	SharedWrite                        bool
	// Passed is the first fragment's frame and Withheld the first frame
	// after the cut, on the crc row.
	Passed, Withheld *splitCutFrame `json:",omitempty"`
	// ShortWrite records a write the daemon connection did not accept in
	// full, or that failed; the cut is then not evidence.
	ShortWrite string `json:",omitempty"`
	CutAt      time.Time
	// DialsAfterCut counts dials of the endpoint after the cut, and Resumes
	// is the connection's Messenger resume count once the session opened.
	DialsAfterCut int
	Resumes       uint64
	// Resent is the first message-sized write after the cut on a resumed
	// connection (splitCut.resent).
	Resent *splitCutWrite `json:",omitempty"`
}

// splitCut arms and records the cut.
type splitCut struct {
	mu        sync.Mutex
	record    *splitCutEvidence
	crc       bool
	armed     string
	used, cut bool
}

// newSplitCut records into record; crc selects the frame witness.
func newSplitCut(record *splitCutEvidence, crc bool) *splitCut {
	record.Mode, record.Witness = "secure", "length"
	if crc {
		record.Mode, record.Witness = "crc", "frame"
	}
	return &splitCut{record: record, crc: crc}
}

// arm makes the next dial of endpoint the cut connection of the planned
// fragments.
func (c *splitCut) arm(endpoint string, plan []splitCutFragment) error {
	if len(plan) < 2 {
		return fmt.Errorf("the reconnect state has %d fragments; the cut needs two", len(plan))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.armed, c.record.Endpoint, c.record.Plan = endpoint, endpoint, plan
	return nil
}

// wrap returns the connection of one dial of address.
func (c *splitCut) wrap(address string, conn net.Conn) net.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if address != c.armed || c.armed == "" {
		return conn
	}
	if c.used {
		if !c.cut {
			return conn
		}
		c.record.DialsAfterCut++
		return &splitCutResumed{Conn: conn, cut: c}
	}
	c.used = true
	return &splitCutConn{Conn: conn, cut: c}
}

// decodeSplitCutFrames decodes p as a run of whole crc-mode frames.
func decodeSplitCutFrames(p []byte) []*splitCutFrame {
	input := bytes.NewReader(p)
	reader := transport.NewReader(input, 1<<20)
	var frames []*splitCutFrame
	for input.Len() != 0 {
		before := input.Len()
		f, err := reader.Read()
		if err != nil {
			return []*splitCutFrame{{Bytes: len(p), Error: "not whole crc-mode frames: " + err.Error()}}
		}
		out := decodeSplitCutFrame(f)
		out.Bytes = before - input.Len()
		frames = append(frames, out)
	}
	return frames
}

// decodeSplitCutFrame describes f and decodes a MESSAGE frame as
// MClientReconnect. Any other frame keeps its tag only.
func decodeSplitCutFrame(f transport.Frame) *splitCutFrame {
	out := &splitCutFrame{Tag: uint8(f.Tag)}
	if f.Tag != transport.Message {
		return out
	}
	m, err := transport.DecodeMessage(f)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.Type, out.Sequence = m.Type, m.Sequence
	if m.Type != ceph.ClientReconnectMessage {
		return out
	}
	caps, _, more, err := mdsproto.DecodeReconnect(m, 1<<20)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.More = more
	for _, c := range caps {
		out.Inodes = append(out.Inodes, c.Ino)
	}
	return out
}

// reconnect reports whether f is a decoded MClientReconnect.
func (f *splitCutFrame) reconnect() bool {
	return f != nil && f.Error == "" && f.Tag == uint8(transport.Message) && f.Type == ceph.ClientReconnectMessage
}

// check requires a completed cut after the first fragment, accepted in full,
// the second fragment as what the cut withheld, and a resumed connection that
// carried the second fragment and not the first.
func (c *splitCut) check(resumes uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.record
	r.Resumes = resumes
	switch {
	case !c.used || !c.cut:
		return errors.New("the reconnect connection was not cut between fragments")
	case r.ShortWrite != "":
		return fmt.Errorf("a write on the cut connection was not accepted in full: %s", r.ShortWrite)
	case c.crc && (!r.Passed.More || len(r.Passed.Inodes) == 0):
		return fmt.Errorf("the frame that passed is not a nonfinal MClientReconnect: %+v", r.Passed)
	case c.crc && (!r.Withheld.reconnect() || r.Withheld.Sequence != r.Passed.Sequence+1 || len(r.Withheld.Inodes) == 0):
		return fmt.Errorf("the withheld frame is not the next MClientReconnect after sequence %d: %+v", r.Passed.Sequence, r.Withheld)
	case !c.crc && r.WithheldBytes != r.Plan[1].Bytes:
		return fmt.Errorf("the cut withheld %d bytes after the first fragment, the second fragment has %d", r.WithheldBytes, r.Plan[1].Bytes)
	case r.DialsAfterCut == 0 || resumes == 0:
		return fmt.Errorf("the cut connection was not resumed: %d dials after the cut, %d resumes", r.DialsAfterCut, resumes)
	case r.Resent == nil:
		return errors.New("the resumed connection carried no reconnect fragment")
	case c.crc && (len(r.Resent.Frames) != 1 || r.Resent.Frames[0].Sequence != r.Withheld.Sequence || !slices.Equal(r.Resent.Frames[0].Inodes, r.Withheld.Inodes)):
		return fmt.Errorf("the resumed connection did not start with the withheld fragment of sequence %d alone: %+v", r.Withheld.Sequence, r.Resent.Frames)
	case !c.crc && r.Resent.Bytes != r.Plan[1].Bytes:
		return fmt.Errorf("the resumed connection sent %d bytes first, the second fragment has %d and the first %d", r.Resent.Bytes, r.Plan[1].Bytes, r.Plan[0].Bytes)
	}
	return nil
}

// checkFragments compares the inodes of the first two fragments, decoded on
// the crc row and planned on the secure row, with the replacement's
// per-capability log: the fragment the cut withheld is the one the MDS
// handled second, and each exactly once.
func (c *splitCut) checkFragments(fragments []splitReconnectFragment) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.record
	if len(r.Plan) < 2 || len(fragments) != len(r.Plan) {
		return fmt.Errorf("the replacement handled %d fragments, planned %d", len(fragments), len(r.Plan))
	}
	passed, withheld := r.Plan[0].Inodes, r.Plan[1].Inodes
	if c.crc {
		if r.Passed == nil || r.Withheld == nil || r.Withheld.More != fragments[1].More {
			return fmt.Errorf("the cut fragments differ from the fragments the replacement handled: passed %+v withheld %+v log %+v", r.Passed, r.Withheld, fragments)
		}
		passed, withheld = r.Passed.Inodes, r.Withheld.Inodes
	}
	if !slices.Equal(passed, fragments[0].Inodes) || !slices.Equal(withheld, fragments[1].Inodes) {
		return fmt.Errorf("the cut fragments differ from the fragments the replacement handled: passed %v withheld %v log %+v", passed, withheld, fragments)
	}
	return nil
}

// splitCutConn is the armed connection.
type splitCutConn struct {
	net.Conn
	cut    *splitCut
	passed bool
}

// fragmentEnd returns the position in p after the first fragment's frame, or
// zero if p does not hold it.
func (c *splitCut) fragmentEnd(p []byte, frames []*splitCutFrame) int {
	r := c.record
	if !c.crc {
		if first := r.Plan[0].Bytes; len(p) == first || len(p) == first+r.Plan[1].Bytes {
			r.PassedFragmentBytes = first
			return first
		}
		return 0
	}
	end := 0
	for _, f := range frames {
		end += f.Bytes
		if f.reconnect() {
			r.Passed, r.PassedFragmentBytes = f, f.Bytes
			return end
		}
	}
	return 0
}

func (c *splitCutConn) Write(p []byte) (int, error) {
	c.cut.mu.Lock()
	defer c.cut.mu.Unlock()
	r := c.cut.record
	if c.cut.cut {
		return 0, net.ErrClosed
	}
	w := splitCutWrite{Bytes: len(p)}
	if c.cut.crc {
		w.Frames = decodeSplitCutFrames(p)
	}
	pass := len(p)
	if c.passed {
		pass = 0
	} else if end := c.cut.fragmentEnd(p, w.Frames); end != 0 {
		c.passed, pass, r.SharedWrite = true, end, end < len(p)
	}
	var err error
	if pass != 0 {
		w.Forwarded, err = c.Conn.Write(p[:pass])
	}
	r.Writes = append(r.Writes, w)
	if w.Forwarded != pass || err != nil {
		// A partly forwarded frame is never counted as the first fragment.
		if r.ShortWrite == "" {
			r.ShortWrite = fmt.Sprintf("write %d forwarded %d of %d bytes: %v", len(r.Writes)-1, w.Forwarded, pass, err)
		}
		return w.Forwarded, err
	}
	if pass == len(p) {
		return pass, nil
	}
	// Whatever follows the first fragment stays unsent; check decides
	// whether it was the second fragment.
	c.cut.cut, r.WithheldBytes, r.CutAt = true, len(p)-pass, time.Now()
	at := 0
	for _, f := range w.Frames {
		if at == pass {
			r.Withheld = f
			break
		}
		at += f.Bytes
	}
	_ = c.Close()
	return pass, errors.New("test cut of the split reconnect connection between fragments")
}

// splitCutResumed is a connection dialed after the cut. It forwards every
// write and records the first one that carries a message as large as a
// reconnect fragment.
type splitCutResumed struct {
	net.Conn
	cut *splitCut
}

func (c *splitCutResumed) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.cut.mu.Lock()
	defer c.cut.mu.Unlock()
	if r := c.cut.record; r.Resent == nil && c.cut.resent(p) {
		r.Resent = &splitCutWrite{Bytes: len(p), Forwarded: n}
		if c.cut.crc {
			r.Resent.Frames = decodeSplitCutFrames(p)
		}
	}
	return n, err
}

// resent reports whether a write after the cut carries a reconnect fragment:
// a decoded one on the crc row, or on the secure row at least the length of
// the smaller planned one, which no handshake frame reaches.
func (c *splitCut) resent(p []byte) bool {
	if c.crc {
		return slices.ContainsFunc(decodeSplitCutFrames(p), (*splitCutFrame).reconnect)
	}
	return len(p) >= min(c.record.Plan[0].Bytes, c.record.Plan[1].Bytes)
}

// splitCutClient dials one client of the completion identity whose MDS dials
// go through the cut and are recorded in dials, as recoveryClient's are. It
// admits no OSD dial.
func splitCutClient(t *testing.T, ctx context.Context, identity, keyPath string, dials *recoveryDials, cut *splitCut) *control.Client {
	t.Helper()
	encoded, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal("read split credential", err)
	}
	private, err := cephx.ParseKey(strings.TrimSpace(string(encoded)))
	want, profileErr := mdsFreshExpectedKeyType(nativeProfile().KeyType)
	if err != nil || profileErr != nil || private.Type() != want {
		t.Fatal("split credential does not match selected key profile")
	}
	options := integrationOptions(t)
	if options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		t.Fatal(err)
	}
	options.Identity, options.MaxMDSConnections, options.EnableMDSMaps = identity, 1, false
	options.KeepaliveInterval, options.KeepaliveTimeout = time.Hour, 2*time.Hour
	options.ConnectTimeout, options.MaxFrameSize = 5*time.Second, 1<<20
	options.EnableMDS, options.EnableCephFS = true, true
	dial := options.DialContext
	options.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(address)
		if strings.HasPrefix(role, "osd.") {
			dials.OSD.Add(1)
			return nil, errors.New("the split client must not dial an OSD")
		}
		dials.mu.Lock()
		isMDS := dials.mds[address]
		dials.mu.Unlock()
		if !isMDS {
			return dial(call, network, address)
		}
		dials.MDS.Add(1)
		record := recoveryDial{At: time.Now(), Address: address}
		conn, err := dial(call, network, address)
		if err != nil {
			record.Err = err.Error()
		}
		dials.mu.Lock()
		dials.log = append(dials.log, record)
		dials.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return cut.wrap(address, conn), nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("authenticate split client", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// splitCutTestState is a reconnect state of two fragments under an 8 KiB
// message bound.
func splitCutTestState() []cephmds.CapReconnect {
	var caps []cephmds.CapReconnect
	for i := range 34 {
		caps = append(caps, cephmds.CapReconnect{Ino: 0x10000000001 + uint64(i), Path: strings.Repeat("s", 225), PathBase: 0x10000000000})
	}
	return caps
}

// splitCutTestFrames are the frames of that state's two fragments, of a later
// reconnect message and of an acknowledgement, in one connection mode.
func splitCutTestFrames(t *testing.T, crc bool, plan []splitCutFragment) (first, second, other, control []byte) {
	t.Helper()
	frame := func(f transport.Frame) []byte {
		var b bytes.Buffer
		w := transport.NewWriter(&b, 1<<20)
		if !crc {
			if err := w.EnableSecure(make([]byte, 16), make([]byte, 12)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	caps := splitCutTestState()
	reconnect := func(seq uint64, chunk []cephmds.CapReconnect, more bool) []byte {
		m, err := mdsproto.EncodeReconnect(chunk, nil, more)
		if err != nil {
			t.Fatal(err)
		}
		m.Sequence = seq
		return frame(transport.MessageFrame(m))
	}
	n := len(plan[0].Inodes)
	return reconnect(7, caps[:n], true), reconnect(8, caps[n:], false), reconnect(9, caps[n+1:], false),
		frame(transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 8)}})
}

// splitCutTestConn accepts at most limit bytes of each write.
type splitCutTestConn struct {
	net.Conn
	limit   int
	written []byte
}

func (c *splitCutTestConn) Write(p []byte) (int, error) {
	n := min(len(p), c.limit)
	c.written = append(c.written, p[:n]...)
	if n < len(p) {
		return n, errors.New("short write")
	}
	return n, nil
}

func (c *splitCutTestConn) Close() error { return nil }

// TestCephFSSplitCutPlanMatchesTheClientSplit is a cluster-free check of
// the test's own split: every fragment keeps to the bound, the next
// capability would exceed it, and realms go with the last one.
func TestCephFSSplitCutPlanMatchesTheClientSplit(t *testing.T) {
	caps := splitCutTestState()
	slices.Reverse(caps)
	for _, limit := range []uint32{3 << 10, 8 << 10, 64 << 10} {
		plan, err := planSplitCut(caps, []cephmds.RealmReconnect{{Ino: 1, Seq: 1}}, limit)
		if err != nil {
			t.Fatal(err)
		}
		var inodes []uint64
		for i, f := range plan {
			inodes = append(inodes, f.Inodes...)
			// A secure frame adds at most 256 bytes to the message.
			if f.Bytes > int(limit)+256 || i < len(plan)-1 && f.Bytes < int(limit)-300 {
				t.Fatal("fragment does not fill its bound", limit, i, f.Bytes)
			}
		}
		if len(inodes) != len(caps) || !slices.IsSorted(inodes) || (len(plan) == 1) != (limit == 64<<10) {
			t.Fatal("the plan lost, repeated or misplaced a capability", limit, len(plan), inodes)
		}
	}
	if _, err := planSplitCut(caps, nil, 100); err == nil {
		t.Fatal("a capability beyond the bound was planned")
	}
}

// TestCephFSSplitCutWithholdsTheSecondFragment is a cluster-free check of
// the cut in both modes: the first fragment reaches the daemon connection in
// full and the second not at all, whether they share one write or not. A
// short first fragment, a frame between the two, a withheld frame that is
// not the next fragment, an unused or unresumed cut, a resumed connection
// that repeats the first fragment and inodes that differ from the
// replacement's log are refused.
func TestCephFSSplitCutWithholdsTheSecondFragment(t *testing.T) {
	plan, err := planSplitCut(splitCutTestState(), nil, 8<<10)
	if err != nil || len(plan) != 2 {
		t.Fatal("test state does not have two fragments", len(plan), err)
	}
	join := func(frames ...[]byte) []byte { return slices.Concat(frames...) }
	handshake := [][]byte{make([]byte, 26), make([]byte, 300)}
	run := func(crc bool, limit int, resumed []byte, writes ...[]byte) (*splitCut, []byte, error) {
		cut := newSplitCut(&splitCutEvidence{}, crc)
		under := &splitCutTestConn{limit: limit}
		if cut.wrap("e", under) != under {
			t.Fatal("an unarmed dial was wrapped")
		}
		if cut.arm("e", plan[:1]) == nil {
			t.Fatal("a state of one fragment was armed")
		}
		if err := cut.arm("e", plan); err != nil {
			t.Fatal(err)
		}
		conn := cut.wrap("e", under)
		if conn == under || cut.wrap("other", under) != under {
			t.Fatal("the armed dial was not wrapped, or another endpoint was")
		}
		var last error
		for _, w := range append(slices.Clone(handshake), writes...) {
			_, last = conn.Write(w)
		}
		next := cut.wrap("e", &splitCutTestConn{limit: 1 << 30})
		for _, w := range append(slices.Clone(handshake), resumed) {
			if _, err := next.Write(w); err != nil {
				t.Fatal("a write on the resumed connection failed", err)
			}
		}
		return cut, under.written[min(len(under.written), 326):], last
	}
	for _, crc := range []bool{true, false} {
		first, second, other, control := splitCutTestFrames(t, crc, plan)
		if !crc && (len(first) != plan[0].Bytes || len(second) != plan[1].Bytes) {
			t.Fatal("planned secure lengths differ", len(first), len(second), plan[0].Bytes, plan[1].Bytes)
		}
		for name, writes := range map[string][][]byte{
			"one write each":   {first, second},
			"one shared write": {join(first, second)},
		} {
			cut, sent, last := run(crc, 1<<30, second, writes...)
			if err := cut.check(1); err != nil {
				t.Fatal("a cut between the two fragments was refused:", name, crc, err)
			}
			r := cut.record
			if !bytes.Equal(sent, first) || last == nil || r.WithheldBytes != len(second) || r.PassedFragmentBytes != len(first) || r.SharedWrite != (len(writes) == 1) {
				t.Fatal("the daemon did not get exactly the first fragment, or the record differs:", name, crc, len(sent), *r)
			}
			if crc && (r.Passed.Sequence != 7 || r.Withheld.Sequence != 8 || r.Withheld.More) {
				t.Fatal("the crc witness differs", *r.Passed, *r.Withheld)
			}
			log := []splitReconnectFragment{{More: true, Inodes: plan[0].Inodes}, {Inodes: plan[1].Inodes}}
			if err := cut.checkFragments(log); err != nil {
				t.Fatal(err)
			}
			if cut.checkFragments([]splitReconnectFragment{{More: true, Inodes: log[0].Inodes[1:]}, log[1]}) == nil || cut.checkFragments(log[:1]) == nil {
				t.Fatal("inodes that differ from the replacement's log were accepted")
			}
			if cut.check(0) == nil {
				t.Fatal("a cut without a resume was accepted", crc)
			}
		}
		for name, tc := range map[string]struct {
			limit   int
			resumed []byte
			writes  [][]byte
		}{
			"short first fragment":                   {2000, second, [][]byte{first, second}},
			"short first fragment of a shared write": {2000, second, [][]byte{join(first, second)}},
			"control write after the fragment":       {1 << 30, second, [][]byte{first, control, second}},
			"control frame between the fragments":    {1 << 30, second, [][]byte{join(first, control, second)}},
			"withheld frame is not the next one":     {1 << 30, second, [][]byte{first, other}},
			"withheld frame is the first fragment":   {1 << 30, second, [][]byte{first, first}},
			"final fragment first":                   {1 << 30, second, [][]byte{second, first}},
			"no fragment at all":                     {1 << 30, second, [][]byte{control, control}},
			"first fragment sent again":              {1 << 30, first, [][]byte{join(first, second)}},
			"both fragments sent again":              {1 << 30, join(first, second), [][]byte{join(first, second)}},
			"no fragment after the resume":           {1 << 30, control, [][]byte{join(first, second)}},
		} {
			cut, _, _ := run(crc, tc.limit, tc.resumed, tc.writes...)
			if err := cut.check(1); err == nil {
				t.Fatal("wrong cut accepted:", name, crc, *cut.record)
			}
		}
	}
	// Writes that are no whole frames never pass as a fragment on the crc row.
	first, second, _, _ := splitCutTestFrames(t, true, plan)
	for _, p := range [][]byte{make([]byte, plan[0].Bytes), join(first, second)[:len(first)+10]} {
		if cut, _, _ := run(true, 1<<30, second, p); cut.record.Passed != nil || cut.cut {
			t.Fatal("a write of no whole frames was cut on the crc row", *cut.record)
		}
	}
}
