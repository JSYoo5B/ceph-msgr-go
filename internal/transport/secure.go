package transport

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"io"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrAuthentication is ceph.ErrAuthentication: a frame or peer that failed a
// local authentication check.
var ErrAuthentication = ceph.ErrAuthentication

// ErrNonce is a frame-layer sentinel; messenger declares the public kind it
// matches (ErrorKinds).
var ErrNonce error = &connectionError{msg: "ceph messenger: nonce counter exhausted"}

type gcmState struct {
	aead      cipher.AEAD
	nonce     [12]byte
	current   [12]byte // nonce of the record in progress
	exhausted bool
}

func newGCM(key, nonce []byte) (*gcmState, error) {
	if len(key) != 16 || len(nonce) != 12 {
		return nil, errors.New("ceph messenger: invalid connection secret")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	s := &gcmState{aead: aead}
	copy(s.nonce[:], nonce)
	return s, nil
}

// next consumes one nonce. The result is valid until the following call.
// Stop after MaxUint64 even when the initial counter was nonzero.
func (s *gcmState) next() ([]byte, error) {
	if s.exhausted {
		return nil, ErrNonce
	}
	s.current = s.nonce
	v := binary.LittleEndian.Uint64(s.nonce[4:])
	if v == math.MaxUint64 {
		s.exhausted = true
	} else {
		binary.LittleEndian.PutUint64(s.nonce[4:], v+1)
	}
	return s.current[:], nil
}

// sealRecord seals one privately assembled record with space for its tag.
func (s *gcmState) sealRecord(record []byte) error {
	n, err := s.next()
	if err != nil {
		return err
	}
	s.aead.Seal(record[:0], n, record[:len(record)-16], nil)
	return nil
}
func (s *gcmState) open(p []byte) ([]byte, error) {
	n, err := s.next()
	if err != nil {
		return nil, err
	}
	plain, err := s.aead.Open(p[:0], n, p, nil)
	if err != nil {
		return nil, ErrAuthentication
	}
	return plain, nil
}

// EnableSecure is called once, after AUTH_DONE, before AUTH_SIGNATURE. Readers
// and writers have independent nonce state and must each have a single owner.
func (r *Reader) EnableSecure(key, nonce []byte) error {
	if r.crypto != nil || r.err != nil {
		return errors.New("ceph messenger: invalid secure transition")
	}
	s, err := newGCM(key, nonce)
	if err == nil {
		r.crypto = s
	}
	return err
}

// EnableSecure installs the outbound key and nonce once after AUTH_DONE. A failed or secure writer refuses the transition.
func (w *Writer) EnableSecure(key, nonce []byte) error {
	if w.crypto != nil || w.err != nil {
		return errors.New("ceph messenger: invalid secure transition")
	}
	s, err := newGCM(key, nonce)
	if err == nil {
		w.crypto = s
	}
	return err
}

func padded(n uint64) uint64 { const mask = aes.BlockSize - 1; return (n + mask) &^ mask }

func (w *Writer) secureFrame(p []byte, segs [][]byte) ([]byte, error) {
	// buildPreamble has bounded the logical total to uint32. Include
	// padding and tags before narrowing the allocation size to int.
	total := uint64(secureHeadSize)
	if len(segs[0]) > secureInlineSize {
		total += padded(uint64(len(segs[0])-secureInlineSize)) + secureTagSize
	}
	if len(segs) > 1 {
		total += secureEpilogueSize + secureTagSize
		for _, seg := range segs[1:] {
			total += padded(uint64(len(seg)))
		}
	}
	if total > math.MaxInt {
		return nil, wire.ErrLimit
	}
	out := w.assemble(int(total))
	copy(out, p)
	copy(out[preambleSize:secureHeaderSize], segs[0])
	if err := w.crypto.sealRecord(out[:secureHeadSize]); err != nil {
		return nil, err
	}
	rest := out[secureHeadSize:]
	if len(segs[0]) > secureInlineSize {
		extra := segs[0][secureInlineSize:]
		end := int(padded(uint64(len(extra)))) + secureTagSize
		copy(rest, extra)
		if err := w.crypto.sealRecord(rest[:end]); err != nil {
			return nil, err
		}
		rest = rest[end:]
	}
	if len(segs) > 1 {
		pos := 0
		for _, seg := range segs[1:] {
			copy(rest[pos:], seg)
			pos += int(padded(uint64(len(seg))))
		}
		rest[pos] = 0x0e
		if err := w.crypto.sealRecord(rest); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (r *Reader) readSecure() (Frame, error) {
	p := r.scratch[:]
	if _, err := io.ReadFull(r.input, p); err != nil {
		return Frame{}, err
	}
	first, err := r.crypto.open(p)
	if err != nil {
		return Frame{}, err
	}
	f, sizes, flags, err := parsePreamble(first[:preambleSize], r.limit)
	if err != nil {
		return Frame{}, err
	}
	var rest []byte
	if sizes[0] > secureInlineSize {
		p, err = r.readBytes(padded(uint64(sizes[0]-secureInlineSize)) + secureTagSize)
		if err != nil {
			return Frame{}, err
		}
		part, err := r.crypto.open(p)
		if err != nil {
			return Frame{}, err
		}
		rest = part[:sizes[0]-secureInlineSize]
	}
	if sizes[0] > 0 {
		f.Segments[0] = make([]byte, sizes[0])
		n := copy(f.Segments[0], first[preambleSize:secureHeaderSize])
		copy(f.Segments[0][n:], rest)
	}
	if len(f.Segments) > 1 {
		var total uint64 = secureEpilogueSize + secureTagSize // epilogue and auth tag
		for _, size := range sizes[1:len(f.Segments)] {
			total += padded(uint64(size))
		}
		p, err = r.readBytes(total)
		if err != nil {
			return Frame{}, err
		}
		tail, err := r.crypto.open(p)
		if err != nil {
			return Frame{}, err
		}
		pos := 0
		for i, size := range sizes[1:len(f.Segments)] {
			f.Segments[i+1] = tail[pos : pos+int(size) : pos+int(size)]
			pos += int(padded(uint64(size)))
		}
		if err := checkStatus(tail[pos]); err != nil {
			return Frame{}, err
		}
	}
	if err := r.decompressFrame(&f, flags); err != nil {
		return Frame{}, err
	}
	return f, nil
}
