// Package wire implements the bounded encoding primitives Ceph uses for its
// messages and maps (Ceph v20.2.4 src/include/encoding.h and denc.h).
//
// Every integer is little-endian. A byte string is a 32-bit length followed by
// its bytes, and a versioned struct is a version byte, a compatibility byte and
// a length-delimited payload (ENCODE_START/DECODE_START). The package encodes
// and decodes these primitives only; it knows no message or map layout.
//
// A Decoder never reads past its input and never allocates by a decoded
// length alone: every length is checked against the remaining input and
// against the decoder's limit first, and a length above the limit fails with
// ErrLimit. The first error is sticky: once a read fails, every later read
// returns the zero value and Err and Done report that first error.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var (
	// ErrLimit means a decoded length or count exceeded the decoder's limit,
	// or the whole input exceeded it.
	ErrLimit = errors.New("ceph wire: length limit exceeded")
	// ErrVersion means a versioned struct is malformed (version zero or a
	// compatibility version above its version) or requires a newer decoder
	// than the caller supports.
	ErrVersion = errors.New("ceph wire: unsupported encoding version")
)

// DefaultLimit is the limit of NewDecoder: 16 MiB.
const DefaultLimit = 16 << 20

// Encoder appends Ceph encodings to Data. Its methods never fail; bounding
// what is encoded is the caller's responsibility.
type Encoder struct{ Data []byte }

func (e *Encoder) U8(v uint8)      { e.Data = append(e.Data, v) }
func (e *Encoder) U16(v uint16)    { e.Data = binary.LittleEndian.AppendUint16(e.Data, v) }
func (e *Encoder) U32(v uint32)    { e.Data = binary.LittleEndian.AppendUint32(e.Data, v) }
func (e *Encoder) U64(v uint64)    { e.Data = binary.LittleEndian.AppendUint64(e.Data, v) }
func (e *Encoder) Raw(v []byte)    { e.Data = append(e.Data, v...) }
func (e *Encoder) Bytes(v []byte)  { e.U32(uint32(len(v))); e.Raw(v) }
func (e *Encoder) String(v string) { e.Bytes([]byte(v)) }

// Struct appends a versioned struct: version, compat and the length-prefixed
// payload.
func (e *Encoder) Struct(version, compat uint8, payload []byte) {
	e.U8(version)
	e.U8(compat)
	e.Bytes(payload)
}

// Decoder owns no input memory. Slice-returning methods borrow from the input.
// The first error is sticky; failed reads do not move the cursor.
type Decoder struct {
	data  []byte
	pos   int
	limit uint32
	err   error
}

// NewDecoder returns a decoder of data with DefaultLimit.
func NewDecoder(data []byte) *Decoder { return NewDecoderLimit(data, DefaultLimit) }

// NewDecoderLimit returns a decoder of data whose single lengths, and whole
// input, may not exceed limit. An input longer than limit fails at once.
func NewDecoderLimit(data []byte, limit uint32) *Decoder {
	d := &Decoder{data: data, limit: limit}
	if uint64(len(data)) > uint64(limit) {
		d.err = ErrLimit
	}
	return d
}

// Err returns the first error, or nil.
func (d *Decoder) Err() error { return d.err }

// Remaining returns the number of unread input bytes.
func (d *Decoder) Remaining() int { return len(d.data) - d.pos }

// Fail records err as the decoder's error unless one is already recorded.
func (d *Decoder) Fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

// Raw returns the next n bytes, borrowed from the input. It fails with
// ErrLimit when n exceeds the limit and io.ErrUnexpectedEOF when fewer than n
// bytes remain.
func (d *Decoder) Raw(n uint32) []byte {
	if d.err != nil {
		return nil
	}
	if n > d.limit {
		d.Fail(ErrLimit)
		return nil
	}
	if uint64(n) > uint64(d.Remaining()) {
		d.Fail(io.ErrUnexpectedEOF)
		return nil
	}
	p := d.data[d.pos : d.pos+int(n)]
	d.pos += int(n)
	return p
}
func (d *Decoder) U8() uint8 {
	p := d.Raw(1)
	if p == nil {
		return 0
	}
	return p[0]
}
func (d *Decoder) U16() uint16 {
	p := d.Raw(2)
	if p == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(p)
}
func (d *Decoder) U32() uint32 {
	p := d.Raw(4)
	if p == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(p)
}
func (d *Decoder) U64() uint64 {
	p := d.Raw(8)
	if p == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(p)
}

// Bytes reads a length-prefixed byte string, borrowed from the input.
func (d *Decoder) Bytes() []byte { return d.Raw(d.U32()) }

// String reads a length-prefixed byte string as a copy.
func (d *Decoder) String() string { return string(d.Bytes()) }

// Bool reads one byte that must be 0 or 1.
func (d *Decoder) Bool() bool {
	v := d.U8()
	if v > 1 {
		d.Fail(errors.New("ceph wire: invalid bool"))
	}
	return v == 1
}

// Count validates a collection before allocating. minSize is the minimum wire
// size of one element; maxCount caps even collections of empty elements.
func (d *Decoder) Count(minSize, maxCount uint32) int {
	n := d.U32()
	if n > maxCount || uint64(n)*uint64(minSize) > uint64(d.Remaining()) {
		d.Fail(ErrLimit)
		return 0
	}
	if d.err != nil {
		return 0
	}
	return int(n)
}

// Struct consumes a length-delimited versioned envelope. A newer version can be
// read when its compatibility version permits it; the caller may skip appended
// fields in the returned decoder without affecting the containing stream.
func (d *Decoder) Struct(supported uint8) (uint8, *Decoder) {
	v, compat := d.U8(), d.U8()
	p := d.Bytes()
	if v == 0 || compat > v || compat > supported {
		d.Fail(ErrVersion)
	}
	child := NewDecoderLimit(p, d.limit)
	child.Fail(d.err)
	return v, child
}

// Done returns the first error, or an error when unread bytes remain.
func (d *Decoder) Done() error {
	if d.err != nil {
		return d.err
	}
	if d.Remaining() != 0 {
		return fmt.Errorf("ceph wire: %d trailing bytes", d.Remaining())
	}
	return nil
}
