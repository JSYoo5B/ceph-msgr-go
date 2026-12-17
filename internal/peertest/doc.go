// Package peertest implements scripted msgr2 steps shared by test peers.
package peertest

import (
	"bytes"
	"crypto/hmac"
	"errors"
	"io"
	"net"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type TraceReader struct {
	io.Reader
	Active bool
	Data   bytes.Buffer
}

func (r *TraceReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.Active {
		r.Data.Write(p[:n])
	}
	return n, err
}

type TraceWriter struct {
	io.Writer
	Active bool
	Data   bytes.Buffer
}

func (w *TraceWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if w.Active {
		w.Data.Write(p[:n])
	}
	return n, err
}

// EncodedKey is the encoded CephX key of kind (cephx.AES or
// cephx.AES256K) whose secret bytes are all fill.
func EncodedKey(kind uint16, fill byte) []byte {
	n := 16
	if kind == cephx.AES256K {
		n = 32
	}
	e := wire.Encoder{}
	e.U16(kind)
	e.U32(0)
	e.U32(0)
	e.U16(uint16(n))
	e.Raw(bytes.Repeat([]byte{fill}, n))
	return e.Data
}

// Ticket seals ticket info for a scripted peer. Return errors to the peer
// runner so the test goroutine can report them after joining the worker.
func Ticket(service cephx.Key, session []byte, entity uint32, id string, globalID uint64, created, expires uint32) ([]byte, error) {
	e := wire.Encoder{}
	e.U8(1)
	e.U8(2)
	e.U32(entity)
	e.String(id)
	e.U64(globalID)
	e.U64(^uint64(0))
	e.U32(created)
	e.U32(0)
	e.U32(expires)
	e.U32(0)
	e.U8(1)
	e.U8(0)
	caps := wire.Encoder{}
	caps.String("allow profile osd")
	e.Bytes(caps.Data)
	e.U32(0)
	e.Raw(session)
	return service.Seal(0x30, e.Data)
}

// Script records banner and role-specific authentication traffic up to
// AUTH_SIGNATURE. A client writes first. An accepting peer reads first.
type Script struct {
	R       *transport.Reader
	W       *transport.Writer
	rx      *TraceReader
	tx      *TraceWriter
	Client  bool
	Payload func(transport.Tag, []byte) []byte
}

func Begin(conn net.Conn, b transport.Banner, limit uint32, client bool) (*Script, error) {
	rx := &TraceReader{Reader: conn, Active: true}
	tx := &TraceWriter{Writer: conn, Active: true}
	if client {
		if err := transport.WriteFull(tx, b.Encode()); err != nil {
			return nil, err
		}
	}
	if _, err := transport.ReadBanner(rx, b); err != nil {
		return nil, err
	}
	if !client {
		if err := transport.WriteFull(tx, b.Encode()); err != nil {
			return nil, err
		}
	}
	return &Script{R: transport.NewReader(rx, limit), W: transport.NewWriter(tx, limit), rx: rx, tx: tx, Client: client}, nil
}
func (s *Script) Write(tag transport.Tag, p []byte) error {
	if s.Payload != nil {
		p = s.Payload(tag, p)
	}
	return s.W.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
}

// Authenticate runs the role-specific exchange and verifies the transcript.
// mutate can deliberately damage the outgoing signature for refusal tests.
func (s *Script) Authenticate(auth func() (cephx.Key, []byte, error), mutate func([]byte) []byte) error {
	key, secret, err := auth()
	if err != nil {
		return err
	}
	sig, expected := key.Signature(s.rx.Data.Bytes()), key.Signature(s.tx.Data.Bytes())
	s.rx.Active, s.tx.Active = false, false
	if secret != nil {
		if len(secret) < 40 {
			return errors.New("short secure secret")
		}
		read, write := secret[28:40], secret[16:28]
		if s.Client {
			read, write = write, read
		}
		if err := s.R.EnableSecure(secret[:16], read); err != nil {
			return err
		}
		if err := s.W.EnableSecure(secret[:16], write); err != nil {
			return err
		}
	}
	if mutate != nil {
		sig = mutate(sig)
	}
	if s.Client {
		if err := s.Write(transport.AuthSignature, sig); err != nil {
			return err
		}
	}
	f, err := s.R.Read()
	if err != nil {
		return err
	}
	if f.Tag != transport.AuthSignature || len(f.Segments) != 1 || !hmac.Equal(f.Segments[0], expected) {
		return errors.New("invalid transcript signature")
	}
	if s.Client {
		return nil
	}
	return s.Write(transport.AuthSignature, sig)
}
