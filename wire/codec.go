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

// U8 appends v as a byte.
func (e *Encoder) U8(v uint8) { e.Data = append(e.Data, v) }

// U16 appends v as a little-endian uint16.
func (e *Encoder) U16(v uint16) { e.Data = binary.LittleEndian.AppendUint16(e.Data, v) }

// U32 appends v as a little-endian uint32.
func (e *Encoder) U32(v uint32) { e.Data = binary.LittleEndian.AppendUint32(e.Data, v) }

// U64 appends v as a little-endian uint64.
func (e *Encoder) U64(v uint64) { e.Data = binary.LittleEndian.AppendUint64(e.Data, v) }

// Raw appends a copy of v without a length prefix.
func (e *Encoder) Raw(v []byte) { e.Data = append(e.Data, v...) }

// Bytes appends a uint32 length followed by a copy of v. Its length must fit in uint32.
func (e *Encoder) Bytes(v []byte) { e.U32(uint32(len(v))); e.Raw(v) }

// String appends the bytes of v with a uint32 length prefix.
func (e *Encoder) String(v string) { e.U32(uint32(len(v))); e.Data = append(e.Data, v...) }

// Struct appends a versioned struct: version, compat and the length-prefixed
// payload.
func (e *Encoder) Struct(version, compat uint8, payload []byte) {
	e.U8(version)
	e.U8(compat)
	e.Bytes(payload)
}

// Decoder owns no input memory. Slice-returning methods borrow from the input.
// A failed Raw or fixed-width integer read leaves the cursor unchanged.
// Bytes and String can consume a length prefix before failing. Bool and
// Count can consume an invalid value, and Struct can consume the entire
// envelope before rejecting its version. Once an error is recorded, later
// reads preserve both the first error and the cursor position.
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

// U8 reads a byte or returns zero on error. Check Err after reading.
func (d *Decoder) U8() uint8 {
	p := d.Raw(1)
	if p == nil {
		return 0
	}
	return p[0]
}

// U16 reads a little-endian uint16 or returns zero on error. Check Err after reading.
func (d *Decoder) U16() uint16 {
	p := d.Raw(2)
	if p == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(p)
}

// U32 reads a little-endian uint32 or returns zero on error. Check Err after reading.
func (d *Decoder) U32() uint32 {
	p := d.Raw(4)
	if p == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(p)
}

// U64 reads a little-endian uint64 or returns zero on error. Check Err after reading.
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
	// Keep this wrapper inlinable so a child that stays in its caller needs
	// no heap allocation.
	child := new(Decoder)
	return d.structInto(child, supported), child
}

func (d *Decoder) structInto(child *Decoder, supported uint8) uint8 {
	v, compat := d.U8(), d.U8()
	p := d.Bytes()
	if v == 0 || compat > v || compat > supported {
		d.Fail(ErrVersion)
	}
	*child = Decoder{data: p, limit: d.limit, err: d.err}
	return v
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
