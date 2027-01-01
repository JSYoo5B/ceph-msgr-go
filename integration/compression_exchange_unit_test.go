package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The reader finds the banner bit, the offer and the refusal of one
// connection whatever the socket did with the bytes, and each missing or
// different observation is reported.
func TestCompressionExchangeReadsOneConnection(t *testing.T) {
	banner := func(supported uint64) []byte {
		return transport.Banner{Supported: supported, Required: transport.Revision1}.Encode()
	}
	frames := func(t *testing.T, list ...transport.Frame) []byte {
		t.Helper()
		var b bytes.Buffer
		w := transport.NewWriter(&b, 0)
		for _, f := range list {
			if err := w.Write(f); err != nil {
				t.Fatal(err)
			}
		}
		return b.Bytes()
	}
	one := func(tag transport.Tag, payload ...byte) transport.Frame {
		return transport.Frame{Tag: tag, Segments: [][]byte{payload}}
	}
	offer := func(enabled bool, methods ...uint32) transport.Frame {
		e := wire.Encoder{}
		if enabled {
			e.U8(1)
		} else {
			e.U8(0)
		}
		e.U32(uint32(len(methods)))
		for _, m := range methods {
			e.U32(m)
		}
		return transport.Frame{Tag: transport.CompressionRequest, Segments: [][]byte{e.Data}}
	}
	answer := func(enabled bool, method uint32) transport.Frame {
		e := wire.Encoder{}
		if enabled {
			e.U8(1)
		} else {
			e.U8(0)
		}
		e.U32(method)
		return transport.Frame{Tag: transport.CompressionDone, Segments: [][]byte{e.Data}}
	}
	both := transport.Revision1 | transport.Compression
	msg := transport.Frame{Tag: transport.Message, Segments: [][]byte{bytes.Repeat([]byte{7}, 41), {1, 2}, nil, bytes.Repeat([]byte{9}, 600)}}
	// The handshake of a client, as far as tags go, with opaque payloads.
	sent := func(t *testing.T, supported uint64, request ...transport.Frame) []byte {
		list := []transport.Frame{one(transport.Hello, 1), one(transport.AuthRequest, 2), one(transport.AuthRequestMore, 3), one(transport.AuthSignature, 4)}
		list = append(list, request...)
		list = append(list, one(transport.ClientIdent, 5), msg, one(transport.Keepalive, 6))
		return append(banner(supported), frames(t, list...)...)
	}
	received := func(t *testing.T, supported uint64, done ...transport.Frame) []byte {
		list := []transport.Frame{one(transport.Hello, 1), one(transport.AuthReplyMore, 2), one(transport.AuthDone, 3), one(transport.AuthSignature, 4)}
		list = append(list, done...)
		list = append(list, one(transport.ServerIdent, 5), msg)
		return append(banner(supported), frames(t, list...)...)
	}
	zstd, snappy := uint32(transport.CompAlgZstd), uint32(transport.CompAlgSnappy)
	out, in := sent(t, both, offer(true, zstd, snappy)), received(t, both, answer(false, 0))

	t.Run("a declined offer is read in full", func(t *testing.T) {
		x := readCompressionExchange(out, in)
		if problems := x.declinedOffer(); len(problems) != 0 {
			t.Fatal(problems, x)
		}
		if x.laterOut != 3 || x.laterIn != 2 || !errors.Is(x.outEnd, io.EOF) || errors.Is(x.outEnd, io.ErrUnexpectedEOF) {
			t.Fatal("later frames", x, x.outEnd, x.inEnd)
		}
	})
	t.Run("the socket may split and join the bytes", func(t *testing.T) {
		// The client writes whole and reads one byte at a time; the peer
		// writes one byte at a time. The copies must equal the streams.
		tap := &compressionTap{}
		client, server := net.Pipe()
		conn, err := tap.dialer(func(context.Context, string, string) (net.Conn, error) { return client, nil })(context.Background(), "tcp", "192.0.2.1:3300")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 2)
		go func() {
			got, err := io.ReadAll(server)
			if err == nil && !bytes.Equal(got, out) {
				err = errors.New("the peer received other bytes")
			}
			done <- err
		}()
		go func() {
			for i := range in {
				if _, err := server.Write(in[i : i+1]); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		// Cut inside the first frame, the copy concludes nothing.
		const cut = 40
		if _, err := conn.Write(out[:cut]); err != nil {
			t.Fatal(err)
		}
		partial := readCompressionExchange(tap.connections()[0].out, nil)
		if !errors.Is(partial.outEnd, io.ErrUnexpectedEOF) || partial.request {
			t.Fatal("a cut sent stream", partial, partial.outEnd)
		}
		if _, err := conn.Write(out[cut:]); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 0, len(in))
		buffer := make([]byte, 1)
		for len(got) < len(in) {
			n, err := conn.Read(buffer)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, buffer[:n]...)
		}
		_ = conn.Close()
		for i := 0; i < 2; i++ {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		recorded := tap.connections()
		if len(recorded) != 1 || recorded[0].endpoint != "192.0.2.1:3300" || !recorded[0].closed || !bytes.Equal(recorded[0].out, out) || !bytes.Equal(recorded[0].in, in) || !bytes.Equal(got, in) {
			t.Fatal("the tap changed or lost bytes")
		}
		if problems := readCompressionExchange(recorded[0].out, recorded[0].in).declinedOffer(); len(problems) != 0 {
			t.Fatal(problems)
		}
	})
	t.Run("every missing or different observation is reported", func(t *testing.T) {
		compressed := func(stream []byte) []byte {
			// Set the flag on the last frame's preamble the way a
			// compressing writer would mark it; the frame is then not a
			// plain frame any more.
			tail := frames(t, one(transport.Keepalive, 6))
			marked := slices.Clone(stream)
			preamble := marked[len(marked)-len(tail):]
			preamble[26] |= transport.FrameEarlyDataCompressed
			binary.LittleEndian.PutUint32(preamble[28:], wire.CRC(0, preamble[:28]))
			return marked
		}
		for name, tc := range map[string]struct {
			out, in []byte
			want    int
		}{
			"the peer banner lacks the bit":       {out, received(t, transport.Revision1, answer(false, 0)), 1},
			"the client banner lacks the bit":     {sent(t, transport.Revision1, offer(true, zstd, snappy)), in, 1},
			"the client offered nothing":          {sent(t, both, offer(false)), in, 1},
			"the client offered another order":    {sent(t, both, offer(true, snappy, zstd)), in, 1},
			"the client sent no request":          {sent(t, both), in, 1},
			"the peer sent no answer":             {out, received(t, both), 1},
			"the peer enabled compression":        {out, received(t, both, answer(true, zstd)), 1},
			"the peer named a method but refused": {out, received(t, both, answer(false, snappy)), 1},
			"the request came before the signature": {append(banner(both), frames(t, one(transport.Hello, 1), offer(true, zstd, snappy),
				one(transport.AuthSignature, 4))...), in, 1},
			"only the sent direction":           {out, nil, 2},
			"only the received direction":       {nil, in, 2},
			"the received stream stops early":   {out, in[:60], 1},
			"a later sent frame was compressed": {compressed(out), in, 2},
			// The snapshot ends right after the flagged preamble, inside
			// the frame: the flag is direct evidence all the same.
			"a later sent frame was compressed and cut after its preamble": {compressed(out)[:len(out)-len(frames(t, one(transport.Keepalive, 6)))+32], in, 1},
			"the received stream is not frames":                            {out, append(slices.Clone(in[:26]), bytes.Repeat([]byte{0xff}, 64)...), 2},
			"the sent stream is not a banner":                              {bytes.Repeat([]byte{1}, 64), in, 3},
		} {
			x := readCompressionExchange(tc.out, tc.in)
			if problems := x.declinedOffer(); len(problems) != tc.want {
				t.Errorf("%s: %d problems %q (%s)", name, len(problems), problems, x)
			}
		}
	})
	t.Run("the command binds the check to the connection that carried it", func(t *testing.T) {
		const command, reply = ceph.MonCommandMessage, ceph.MonCommandReplyMessage
		typed := func(kind uint16) transport.Frame {
			return transport.MessageFrame(message.Message{Sequence: 1, Transaction: 1, Type: kind})
		}
		// A connection up to and including session identification, with
		// optional negotiation frames and messages after it.
		stream := func(t *testing.T, client bool, negotiation []transport.Frame, messages ...transport.Frame) []byte {
			list := []transport.Frame{one(transport.Hello, 1), one(transport.AuthRequest, 2), one(transport.AuthSignature, 4)}
			ident := one(transport.ClientIdent, 5)
			if !client {
				list, ident = []transport.Frame{one(transport.Hello, 1), one(transport.AuthDone, 3), one(transport.AuthSignature, 4)}, one(transport.ServerIdent, 5)
			}
			list = append(append(append(list, negotiation...), ident), messages...)
			return append(banner(both), frames(t, list...)...)
		}
		offered, refused := []transport.Frame{offer(true, zstd, snappy)}, []transport.Frame{answer(false, 0)}
		idle := compressionTapped{endpoint: "192.0.2.1:3300", out: stream(t, true, offered), in: stream(t, false, refused)}
		serving := compressionTapped{endpoint: "192.0.2.1:3300", out: stream(t, true, offered, typed(command)), in: stream(t, false, refused, typed(reply))}
		// The command succeeded on a connection that never negotiated and
		// has since closed.
		silent := compressionTapped{endpoint: "192.0.2.1:3300", closed: true, out: stream(t, true, nil, typed(command)), in: stream(t, false, nil, typed(reply))}
		elsewhere := serving
		elsewhere.endpoint = "192.0.2.9:6800"
		all := func(string) bool { return true }
		mon := func(endpoint string) bool { return endpoint == "192.0.2.1:3300" }

		if index, _, problems := servedCommand([]compressionTapped{idle, serving, elsewhere}, mon, command, reply); index != 1 || len(problems) != 0 {
			t.Fatal("the serving connection", index, problems)
		}
		closed := serving
		closed.closed = true
		if index, _, problems := servedCommand([]compressionTapped{closed, idle}, mon, command, reply); index != 0 || len(problems) != 0 {
			t.Fatal("a closed serving connection still shows its own exchange", index, problems)
		}
		for name, tc := range map[string]struct {
			recorded []compressionTapped
			selects  func(string) bool
			index    int
		}{
			"the command ran on a closed connection without negotiation, beside an idle negotiated replacement": {[]compressionTapped{silent, idle}, mon, 0},
			"only idle connections":                {[]compressionTapped{idle, idle}, mon, -1},
			"the command on two connections":       {[]compressionTapped{serving, serving}, mon, -1},
			"the command on another role":          {[]compressionTapped{idle, elsewhere}, mon, -1},
			"the command and its reply apart":      {[]compressionTapped{{endpoint: idle.endpoint, out: serving.out, in: idle.in}, {endpoint: idle.endpoint, out: idle.out, in: serving.in}}, all, -1},
			"the reply never arrived":              {[]compressionTapped{{endpoint: idle.endpoint, out: serving.out, in: idle.in}}, all, 0},
			"the command preceded the negotiation": {[]compressionTapped{{endpoint: idle.endpoint, out: append(banner(both), frames(t, one(transport.Hello, 1), one(transport.AuthSignature, 4), typed(command), offer(true, zstd, snappy))...), in: serving.in}}, all, 0},
		} {
			index, x, problems := servedCommand(tc.recorded, tc.selects, command, reply)
			if index != tc.index || len(problems) == 0 {
				t.Errorf("%s: connection %d, problems %q (%s)", name, index, problems, x)
			}
		}
	})
	t.Run("a native capture that stops before authentication concludes nothing", func(t *testing.T) {
		// The archived Tentacle MON capture holds the daemon's banner and
		// HELLO only. No Go encoder produced it.
		capture, err := os.ReadFile("../internal/transport/testdata/ceph-mon-hello-v20.2.4.bin")
		if err != nil {
			t.Fatal(err)
		}
		x := readCompressionExchange(nil, capture)
		if !x.peerBanner || x.peerSupported != transport.Revision1|transport.Compression || x.done || !errors.Is(x.inEnd, io.EOF) || errors.Is(x.inEnd, io.ErrUnexpectedEOF) {
			t.Fatal("the native banner", x, x.inEnd)
		}
		problems := x.declinedOffer()
		if !slices.ContainsFunc(problems, func(p string) bool { return bytes.Contains([]byte(p), []byte("no CompressionDone")) }) {
			t.Fatal("the capture was taken for a refusal", problems)
		}
	})
}
