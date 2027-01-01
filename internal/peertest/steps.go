package peertest

import (
	"errors"
	"fmt"
	"net/netip"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Steps customizes the exchanges after Begin. Auth returns false when a
// refusal script ends early. When both handlers are present, Reconnect
// handles SESSION_RECONNECT and Identify handles CLIENT_IDENT. With only
// Reconnect, the hook receives every identification frame so a resume
// script can reject an unexpected fresh identification. Returning true
// requests another frame.
type Steps struct {
	Role                       uint8
	Hello                      func([]byte) error
	Auth                       func() (bool, error)
	Compression                bool
	AcceptMethod, RefuseMethod transport.CompressionAlgorithm
	StopAfterCompression       bool
	Reconnect                  func(transport.Frame) (bool, error)
	Identify                   func(Identity) error
}

// Identity is the common identification record. Target occurs only on the
// client side. Raw preserves the request for tests of the exact wire bytes.
type Identity struct {
	Raw                                                 []byte
	Addresses                                           []ceph.Address
	Target                                              ceph.Address
	Name, GlobalSeq, Supported, Required, Flags, Cookie uint64
}

func (s *Script) Read(tag transport.Tag) ([]byte, error) {
	f, err := s.R.Read()
	if err != nil {
		return nil, err
	}
	if f.Tag != tag || len(f.Segments) != 1 {
		return nil, fmt.Errorf("expected single-segment tag %d, got %d", tag, f.Tag)
	}
	return f.Segments[0], nil
}

func (s *Script) Hello(role uint8, address ceph.Address, check func([]byte) error) error {
	e := wire.Encoder{}
	e.U8(role)
	codec.EncodeAddress(&e, address)
	if s.Client {
		if err := s.Write(transport.Hello, e.Data); err != nil {
			return err
		}
	}
	p, err := s.Read(transport.Hello)
	if err != nil {
		return err
	}
	d := wire.NewDecoder(p)
	d.U8()
	codec.DecodeAddress(d)
	if err := d.Done(); err != nil {
		return err
	}
	if check != nil {
		if err := check(p); err != nil {
			return err
		}
	}
	if s.Client {
		return nil
	}
	return s.Write(transport.Hello, e.Data)
}

func (s *Script) Accept(c Steps) error {
	if err := s.Hello(c.Role, ceph.Address{Type: ceph.AddressMsgr2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")}, c.Hello); err != nil {
		return err
	}
	proceed, err := c.Auth()
	if err != nil || !proceed {
		return err
	}
	if c.Compression {
		if err := s.compress(c.AcceptMethod, c.RefuseMethod); err != nil {
			return err
		}
		if c.StopAfterCompression || c.RefuseMethod != transport.CompAlgNone {
			return nil
		}
	}
	for {
		f, err := s.R.Read()
		if err != nil {
			return err
		}
		if c.Reconnect != nil && (c.Identify == nil || f.Tag == transport.SessionReconnect) {
			again, err := c.Reconnect(f)
			if err != nil || !again {
				return err
			}
			continue
		}
		if c.Identify == nil {
			return errors.New("missing identification handler")
		}
		if f.Tag != transport.ClientIdent || len(f.Segments) != 1 {
			return fmt.Errorf("expected CLIENT_IDENT, got %d", f.Tag)
		}
		d := wire.NewDecoder(f.Segments[0])
		i := Identity{Raw: f.Segments[0], Addresses: codec.DecodeAddresses(d), Target: codec.DecodeAddress(d)}
		i.Name, i.GlobalSeq, i.Supported, i.Required, i.Flags, i.Cookie = d.U64(), d.U64(), d.U64(), d.U64(), d.U64(), d.U64()
		if err := d.Done(); err != nil {
			return err
		}
		return c.Identify(i)
	}
}

func (s *Script) compress(accept, refuse transport.CompressionAlgorithm) error {
	p, err := s.Read(transport.CompressionRequest)
	if err != nil {
		return err
	}
	d := wire.NewDecoder(p)
	enabled := d.Bool()
	method := accept
	if refuse != transport.CompAlgNone {
		method = refuse
	}
	offered := false
	for range d.Count(4, 16) {
		if transport.CompressionAlgorithm(d.U32()) == method && enabled {
			offered = true
		}
	}
	if err := d.Done(); err != nil {
		return err
	}
	if accept != transport.CompAlgNone && !offered {
		return errors.New("client did not offer the accepted compression method")
	}
	if refuse != transport.CompAlgNone && offered {
		return errors.New("refusal test selected an offered compression method")
	}
	e := wire.Encoder{}
	if method != transport.CompAlgNone {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.U32(uint32(method))
	if err := s.Write(transport.CompressionDone, e.Data); err != nil {
		return err
	}
	if accept == transport.CompAlgNone {
		return nil
	}
	if err := s.R.EnableCompression(accept); err != nil {
		return err
	}
	return s.W.EnableCompression(accept)
}

// WriteIdent supports deliberately malformed address vectors in refusal tests.
func (s *Script) WriteIdent(i Identity, addressWire []byte) error {
	e := wire.Encoder{}
	if addressWire == nil {
		codec.EncodeAddresses(&e, i.Addresses)
	} else {
		e.Raw(addressWire)
	}
	tag := transport.ServerIdent
	if s.Client {
		tag = transport.ClientIdent
		codec.EncodeAddress(&e, i.Target)
	}
	for _, n := range []uint64{i.Name, i.GlobalSeq, i.Supported, i.Required, i.Flags, i.Cookie} {
		e.U64(n)
	}
	return s.Write(tag, e.Data)
}
