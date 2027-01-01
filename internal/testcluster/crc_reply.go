package testcluster

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// CRCReplyHooks selects a request and its reply. Written sees each complete
// outgoing frame before its last bytes leave, with a zero message for control
// frames. Withhold decides incoming messages. Both sizes include framing.
// Held reports a blocked read. Fail reports a stream that cannot be decoded.
type CRCReplyHooks struct {
	Written  func(message.Message, int)
	Withhold func(message.Message, int) bool
	Held     func()
	Fail     func(error)
}

// NewCRCReplyConn gates uncompressed CRC traffic from the banner onward.
// It releases every frame preceding the selected reply, then parks the reader
// until Close. Repeated closes return the first result.
func NewCRCReplyConn(conn net.Conn, h CRCReplyHooks) net.Conn {
	return &crcReplyConn{Conn: conn, hooks: h, closed: make(chan struct{})}
}

type crcReplyConn struct {
	net.Conn
	hooks              CRCReplyHooks
	closed             chan struct{}
	closeOnce          sync.Once
	closeErr           error
	readMu, writeMu    sync.Mutex
	incoming, outgoing crcStream
	ready              []byte
	readErr            error
	held               bool
}

type crcStream struct {
	pending            []byte
	bannerDone, failed bool
}

// next returns one complete unit. A zero size needs more bytes. Synthetic
// writers that start directly at a frame may omit the outbound banner.
func (s *crcStream) next(outgoing bool) (int, message.Message, error) {
	var m message.Message
	p := s.pending
	if len(p) == 0 {
		return 0, m, nil
	}
	if !s.bannerDone {
		prefix := transport.BannerPrefix
		if !outgoing || p[0] == prefix[0] {
			header := len(prefix) + 2
			if len(p) < header {
				return 0, m, nil
			}
			if !bytes.HasPrefix(p, []byte(prefix)) {
				return 0, m, errors.New("missing msgr2 banner")
			}
			size := header + int(binary.LittleEndian.Uint16(p[len(prefix):]))
			if len(p) < size {
				return 0, m, nil
			}
			s.bannerDone = true
			return size, m, nil
		}
		s.bannerDone = true
	}
	input := bytes.NewReader(p)
	const frameLimit = 4 << 20
	f, err := transport.NewReader(input, frameLimit).Read()
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return 0, m, nil
	}
	if err != nil {
		return 0, m, err
	}
	if f.Tag == transport.Message {
		m, err = transport.DecodeMessage(f)
	}
	return len(p) - input.Len(), m, err
}

func (c *crcReplyConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	s := &c.outgoing
	if !s.failed {
		s.pending = append(s.pending, p...)
		for len(s.pending) > 0 {
			bannerDone := s.bannerDone
			n, m, err := s.next(true)
			if err != nil {
				c.hooks.Fail(err)
				s.pending, s.failed = nil, true
				break
			}
			if n == 0 {
				break
			}
			if bannerDone || s.pending[0] != transport.BannerPrefix[0] {
				c.hooks.Written(m, n)
			}
			s.pending = s.pending[n:]
		}
		if len(s.pending) == 0 {
			s.pending = nil
		}
	}
	return c.Conn.Write(p)
}

func (c *crcReplyConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	s := &c.incoming
	for {
		if len(c.ready) > 0 {
			n := copy(p, c.ready)
			c.ready = c.ready[n:]
			return n, nil
		}
		if c.held {
			<-c.closed
			return 0, net.ErrClosed
		}
		if s.failed {
			return c.Conn.Read(p)
		}
		n, m, err := s.next(false)
		if err != nil {
			c.hooks.Fail(err)
			c.ready, s.pending, s.failed = s.pending, nil, true
			continue
		}
		if n > 0 {
			if m.Type != 0 && c.hooks.Withhold(m, n) {
				c.held = true
				c.hooks.Held()
				continue
			}
			c.ready, s.pending = s.pending[:n], s.pending[n:]
			continue
		}
		if c.readErr != nil {
			if len(s.pending) == 0 {
				return 0, c.readErr
			}
			c.ready, s.pending = s.pending, nil
			continue
		}
		buf := make([]byte, 32<<10)
		n, c.readErr = c.Conn.Read(buf)
		s.pending = append(s.pending, buf[:n]...)
	}
}

func (c *crcReplyConn) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close(); close(c.closed) })
	return c.closeErr
}
