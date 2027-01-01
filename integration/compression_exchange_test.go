package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// compressionTap copies what one test client writes to and reads from every
// connection it dials, per connection and direction. It is test-only and
// changes no byte. A CRC-mode connection carries its frames in the clear, so
// the copies can be read back as banners and frames afterwards, however the
// socket split or joined them.
type compressionTap struct {
	mu    sync.Mutex
	conns []*compressionTapConn
}

type compressionTapConn struct {
	net.Conn
	tap      *compressionTap
	endpoint string
	out, in  []byte
	closed   bool
}

func (t *compressionTap) dialer(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return conn, err
		}
		return t.record(conn, endpoint), nil
	}
}

func (t *compressionTap) record(conn net.Conn, endpoint string) net.Conn {
	c := &compressionTapConn{Conn: conn, tap: t, endpoint: endpoint}
	t.mu.Lock()
	t.conns = append(t.conns, c)
	t.mu.Unlock()
	return c
}

func (c *compressionTapConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.tap.mu.Lock()
	c.out = append(c.out, p[:n]...)
	c.tap.mu.Unlock()
	return n, err
}

func (c *compressionTapConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.tap.mu.Lock()
	c.in = append(c.in, p[:n]...)
	c.tap.mu.Unlock()
	return n, err
}

func (c *compressionTapConn) Close() error {
	c.tap.mu.Lock()
	c.closed = true
	c.tap.mu.Unlock()
	return c.Conn.Close()
}

// compressionTapped is the copy of one connection at the time of the call.
type compressionTapped struct {
	endpoint string
	closed   bool
	out, in  []byte
}

func (t *compressionTap) connections() []compressionTapped {
	t.mu.Lock()
	defer t.mu.Unlock()
	var all []compressionTapped
	for _, c := range t.conns {
		all = append(all, compressionTapped{c.endpoint, c.closed, slices.Clone(c.out), slices.Clone(c.in)})
	}
	return all
}

// compressionExchange is what the two byte streams of one CRC-mode connection
// show about compression negotiation. It keeps tags and the decoded fields of
// the banner, CompressionRequest and CompressionDone only: no authentication
// payload, address or message is retained.
type compressionExchange struct {
	// peerSupported is the peer banner's supported feature mask.
	peerBanner    bool
	peerSupported uint64
	// localSupported is the mask this client sent.
	localBanner    bool
	localSupported uint64

	// request is the client's CompressionRequest (tag 21).
	request        bool
	requestEnabled bool
	requestMethods []uint32
	requestAfter   transport.Tag // the client's frame before it

	// done is the peer's CompressionDone (tag 22).
	done        bool
	doneEnabled bool
	doneMethod  uint32
	doneAfter   transport.Tag // the peer's frame before it

	// The frames of each direction after its negotiation frame, and how
	// many preambles of the direction carried the compressed-frame flag.
	laterOut, laterIn, compressedOut, compressedIn int

	// The message types of each direction, in order, and whether each
	// followed the direction's negotiation frame.
	messagesOut, messagesIn []compressionMessage

	// outEnd and inEnd say why reading a direction stopped: io.EOF at a
	// frame boundary, io.ErrUnexpectedEOF inside a frame that had not been
	// received in full, or a real framing error.
	outEnd, inEnd error
}

type compressionMessage struct {
	kind       uint16
	negotiated bool
	compressed bool
	logical    int
}

// The limit of one recorded frame segment. A map can be large; the copies
// are bounded by what the test client actually exchanged.
const compressionTapFrameLimit = 1 << 28

// readCompressionExchange reads back the two directions of one connection.
// Read the response first to learn the codec for both streams. Nothing depends on how the
// directions interleaved, and stops a direction at its first incomplete
// frame.
func readCompressionExchange(out, in []byte) compressionExchange {
	var x compressionExchange
	var method []uint32
	x.peerSupported, x.peerBanner, x.done, x.doneAfter, x.doneEnabled, method, x.laterIn, x.compressedIn, x.messagesIn, x.inEnd =
		readCompressionDirection(in, transport.CompressionDone, 0)
	if len(method) == 1 {
		x.doneMethod = method[0]
	}
	var selected transport.CompressionAlgorithm
	if x.doneEnabled {
		selected = transport.CompressionAlgorithm(x.doneMethod)
	}
	x.localSupported, x.localBanner, x.request, x.requestAfter, x.requestEnabled, x.requestMethods, x.laterOut, x.compressedOut, x.messagesOut, x.outEnd =
		readCompressionDirection(out, transport.CompressionRequest, selected)
	return x
}

func readCompressionDirection(stream []byte, subject transport.Tag, selected transport.CompressionAlgorithm) (supported uint64, banner, found bool, after transport.Tag, enabled bool, methods []uint32, later, compressed int, messages []compressionMessage, end error) {
	// The banner: the prefix, a 16-bit length of 16, then the supported
	// and required masks.
	const head = len(transport.BannerPrefix) + 2
	if len(stream) < head+16 {
		return 0, false, false, 0, false, nil, 0, 0, nil, io.ErrUnexpectedEOF
	}
	if !bytes.HasPrefix(stream, []byte(transport.BannerPrefix)) || binary.LittleEndian.Uint16(stream[len(transport.BannerPrefix):]) != 16 {
		return 0, false, false, 0, false, nil, 0, 0, nil, errors.New("not a msgr2 banner")
	}
	supported, banner = binary.LittleEndian.Uint64(stream[head:]), true
	rest := stream[head+16:]
	var last transport.Tag
	for len(rest) > 0 {
		// The compressed-frame flag is the flags byte of a preamble whose
		// own CRC holds. A plain reader refuses such a frame, and a
		// snapshot may end inside its body, so the complete preamble alone
		// counts.
		flagged := len(rest) >= 32 && rest[26]&transport.FrameEarlyDataCompressed != 0 &&
			wire.CRC(0, rest[:28]) == binary.LittleEndian.Uint32(rest[28:])
		input := bytes.NewReader(rest)
		reader := transport.NewReader(input, compressionTapFrameLimit)
		if found && selected != 0 {
			if err := reader.EnableCompression(selected); err != nil {
				return supported, banner, found, after, enabled, methods, later, compressed, messages, err
			}
		}
		f, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				// A frame cut inside its preamble or body.
				err = io.ErrUnexpectedEOF
			}
			if flagged {
				compressed++
			}
			return supported, banner, found, after, enabled, methods, later, compressed, messages, err
		}
		rest = rest[len(rest)-input.Len():]
		if flagged {
			compressed++
		}
		if f.Tag == transport.Message {
			// The type field of the message header: after the sequence
			// and the transaction ID.
			if len(f.Segments) == 0 || len(f.Segments[0]) < 18 {
				return supported, banner, found, after, enabled, methods, later, compressed, messages, errors.New("a message frame without a header")
			}
			size := 0
			for _, seg := range f.Segments {
				size += len(seg)
			}
			messages = append(messages, compressionMessage{kind: binary.LittleEndian.Uint16(f.Segments[0][16:]), negotiated: found, compressed: flagged, logical: size})
		}
		switch {
		case found:
			later++
		case f.Tag == subject:
			found, after = true, last
			if len(f.Segments) != 1 {
				return supported, banner, found, after, false, nil, later, compressed, messages, fmt.Errorf("tag %d with %d segments", subject, len(f.Segments))
			}
			d := wire.NewDecoder(f.Segments[0])
			enabled = d.Bool()
			if subject == transport.CompressionRequest {
				for n := d.Count(4, 64); n > 0; n-- {
					methods = append(methods, d.U32())
				}
			} else {
				methods = []uint32{d.U32()}
				if enabled {
					selected = transport.CompressionAlgorithm(methods[0])
				}
			}
			if err := d.Done(); err != nil {
				return supported, banner, found, after, enabled, methods, later, compressed, messages, fmt.Errorf("tag %d payload: %w", subject, err)
			}
		}
		last = f.Tag
	}
	return supported, banner, found, after, enabled, methods, later, compressed, messages, io.EOF
}

// declinedOffer reports why the exchange is not the one this client expects
// of the selected daemon on a CRC-mode connection: both banners carry the
// compression bit, the client then offers zstd and snappy in that order
// right after its AUTH_SIGNATURE, the daemon answers right after its own
// AUTH_SIGNATURE with compression disabled and method 0, and no later frame
// of either direction is compressed. An empty result means every one of
// those observations is present on this one connection.
func (x compressionExchange) declinedOffer() []string {
	var missing []string
	add := func(format string, args ...any) { missing = append(missing, fmt.Sprintf(format, args...)) }
	switch {
	case !x.peerBanner:
		add("no peer banner (%v)", x.inEnd)
	case x.peerSupported&transport.Compression == 0:
		add("the peer banner supports %#x, without the compression bit", x.peerSupported)
	}
	switch {
	case !x.localBanner:
		add("no client banner (%v)", x.outEnd)
	case x.localSupported&transport.Compression == 0:
		add("the client banner supports %#x, without the compression bit", x.localSupported)
	}
	switch {
	case !x.request:
		add("no CompressionRequest from the client (%v)", x.outEnd)
	case !x.requestEnabled || !slices.Equal(x.requestMethods, []uint32{uint32(transport.CompAlgZstd), uint32(transport.CompAlgSnappy)}):
		add("the CompressionRequest was enabled=%v methods=%v, not an offer of zstd then snappy", x.requestEnabled, x.requestMethods)
	case x.requestAfter != transport.AuthSignature:
		add("the CompressionRequest followed the client's tag %d, not its AUTH_SIGNATURE", x.requestAfter)
	}
	switch {
	case !x.done:
		add("no CompressionDone from the peer (%v)", x.inEnd)
	case x.doneEnabled || x.doneMethod != uint32(transport.CompAlgNone):
		add("the CompressionDone was enabled=%v method=%d, not a refusal", x.doneEnabled, x.doneMethod)
	case x.doneAfter != transport.AuthSignature:
		add("the CompressionDone followed the peer's tag %d, not its AUTH_SIGNATURE", x.doneAfter)
	}
	if x.compressedOut != 0 || x.compressedIn != 0 {
		add("%d sent and %d received frames carried the compressed-frame flag", x.compressedOut, x.compressedIn)
	}
	for direction, end := range map[string]error{"sent": x.outEnd, "received": x.inEnd} {
		if end != nil && !errors.Is(end, io.EOF) && !errors.Is(end, io.ErrUnexpectedEOF) {
			add("the %s stream is not a CRC-mode frame stream: %v", direction, end)
		}
	}
	slices.Sort(missing)
	return missing
}

// servedCommand finds, among the recorded connections of one daemon role, the
// one connection whose own bytes carry the command message and its reply,
// and reports why that connection does not show a refused offer followed by
// that command. Open or closed makes no difference: the command and the
// reply are read from the recording itself. A command or reply on more than
// one connection, or a reply without its command on the same connection,
// leaves the serving connection ambiguous and is reported, so an idle
// replacement with a complete negotiation cannot stand in for it.
func servedCommand(recorded []compressionTapped, selects func(string) bool, command, reply uint16) (index int, exchange compressionExchange, problems []string) {
	count := func(messages []compressionMessage, kind uint16) (all, negotiated int) {
		for _, m := range messages {
			if m.kind == kind {
				all++
				if m.negotiated {
					negotiated++
				}
			}
		}
		return all, negotiated
	}
	index = -1
	carried := 0
	for i, c := range recorded {
		if !selects(c.endpoint) {
			continue
		}
		x := readCompressionExchange(c.out, c.in)
		commands, _ := count(x.messagesOut, command)
		replies, _ := count(x.messagesIn, reply)
		if commands == 0 && replies == 0 {
			continue
		}
		carried++
		index, exchange = i, x
	}
	if carried != 1 {
		return -1, compressionExchange{}, []string{fmt.Sprintf("%d connections carried message type %d or %d; exactly one must have served the command", carried, command, reply)}
	}
	problems = exchange.declinedOffer()
	if commands, negotiated := count(exchange.messagesOut, command); commands == 0 || negotiated != commands {
		problems = append(problems, fmt.Sprintf("%d commands of type %d were sent, %d of them after the CompressionRequest", commands, command, negotiated))
	}
	if replies, negotiated := count(exchange.messagesIn, reply); replies == 0 || negotiated != replies {
		problems = append(problems, fmt.Sprintf("%d replies of type %d were received, %d of them after the CompressionDone", replies, reply, negotiated))
	}
	return index, exchange, problems
}

func (x compressionExchange) String() string {
	return fmt.Sprintf("peer banner supported=%#x; client banner supported=%#x; tag 21 present=%v enabled=%v methods=%v after tag %d; tag 22 present=%v enabled=%v method=%d after tag %d; later frames sent=%d received=%d, compressed sent=%d received=%d",
		x.peerSupported, x.localSupported, x.request, x.requestEnabled, x.requestMethods, x.requestAfter,
		x.done, x.doneEnabled, x.doneMethod, x.doneAfter, x.laterOut, x.laterIn, x.compressedOut, x.compressedIn)
}
