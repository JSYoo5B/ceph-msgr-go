// Package codec provides shared framing and wire helpers for client and
// daemon messages. ClientDecoder admits compatible extensions to a declared
// layout. ExactDecoder and MonDecoder require a specific version pair.
// FrontDecoder bounds both ends of a daemon's supported version range.
// MonDecoder preserves ceph.ErrMonMessageVersion on a version mismatch.
//
// In Ceph v20.2.6 src/msg/Message.cc, Message::encode replaces a zero
// compatibility version with the header version. A prefilled payload such
// as the MON's MPing reply can keep a zero compatibility version.
//
// Bounds. Every decoder checks the whole received message (the 41-byte
// message header, front, middle and data) against the caller's limit before
// any field is allocated, and every collection count against the bytes
// that remain. Every encoder writes through a bounded encoder that refuses,
// before copying, any field that would take the message past the limit, so
// a refused message copies at most limit bytes; the built message is then
// checked whole. A refusal is wire.ErrLimit. Segments a pinned encoder
// never writes for a type are refused with message.ErrFrame when present.
//
// Content. Nested structures the library does not interpret travel as
// complete raw structures (version, compat, u32 length, payload) whose
// header is checked against the pinned version; their content is the
// consumer's. Bufferlists that are consumer bytes (maps, Paxos values,
// sync chunks, scoring and tracker blobs) are carried unchanged and never
// re-encoded. Maps are written in ascending key order, as std::map encodes
// them, and decoders refuse a map whose keys are not strictly ascending.
// Priorities are not checked by decoders; encoders write the priority the
// pinned sender sets, or CEPH_MSG_PRIO_DEFAULT (127), which
// AsyncConnection::send_message substitutes for an unset one.
package codec

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodeSortedStringMap reads at most max pairs and fails d with orderErr
// for duplicate or descending keys. A nil orderErr selects message.ErrFrame.
func DecodeSortedStringMap(d *wire.Decoder, max uint32, orderErr error) map[string]string {
	n := d.Count(8, max)
	out := make(map[string]string, n)
	previous := ""
	for i := 0; i < n && d.Err() == nil; i++ {
		k, v := d.String(), d.String()
		if i > 0 && k <= previous {
			// A std::map encodes strictly ascending keys.
			if orderErr == nil {
				orderErr = fmt.Errorf("%w: map keys not strictly ascending", message.ErrFrame)
			}
			d.Fail(orderErr)
		}
		previous = k
		out[k] = v
	}
	return out
}

// DecodeStrings reads up to max length-prefixed strings.
func DecodeStrings(d *wire.Decoder, max uint32) []string {
	n := d.Count(4, max)
	out := make([]string, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, d.String())
	}
	return out
}

// End requires a structure of a known version to be consumed exactly and
// lets a newer one's appended tail go, as DECODE_FINISH skips it.
func End(d *wire.Decoder, version, known uint8, payload *wire.Decoder) {
	if err := payload.Err(); err != nil {
		d.Fail(err)
		return
	}
	if version <= known {
		if err := payload.Done(); err != nil {
			d.Fail(err)
		}
	}
}

// RawStructure returns one complete versioned structure (version, compat,
// u32 length and payload) whose compat this decoder meets.
func RawStructure(d *wire.Decoder, known uint8) []byte {
	header := d.Raw(2)
	if header != nil && (header[0] == 0 || header[1] > header[0] || header[1] > known) {
		d.Fail(wire.ErrVersion)
	}
	payload := d.Bytes()
	if d.Err() != nil {
		return nil
	}
	out := make([]byte, 0, 6+len(payload))
	out = append(out, header...)
	out = append(out, byte(len(payload)), byte(len(payload)>>8), byte(len(payload)>>16), byte(len(payload)>>24))
	return append(out, payload...)
}

// CheckRawStructure validates only the envelope. The enclosing message owns
// the size check so an oversized field reports a frame limit error.
func CheckRawStructure(b []byte, known uint8) bool {
	d := wire.NewDecoderLimit(b, uint32(len(b)))
	d.Struct(known)
	return d.Done() == nil
}

// Limit resolves a zero protocol frame limit to the wire default.
func Limit(n uint32) uint32 {
	if n == 0 {
		return wire.DefaultLimit
	}
	return n
}

// WrapDecode retains the underlying cause and marks invalid payloads as frames.
func WrapDecode(what string, err *error) {
	if errors.Is(*err, message.ErrFrame) {
		*err = fmt.Errorf("%s: %w", what, *err)
	} else if *err != nil {
		*err = fmt.Errorf("%w: invalid %s: %w", message.ErrFrame, what, *err)
	}
}

// Message priorities (msg/Message.h).
const (
	MonPriorityDefault uint16 = 127
	MonPriorityHigh    uint16 = 196
)

// Feature bits read by the MON-role encoders (include/ceph_features.h).
const (
	MonFeatureMonEnc         = 1 << ceph.FeatureMonEnc
	MonFeatureMsgAddr2       = 1 << ceph.FeatureMsgAddr2
	MonFeatureServerNautilus = 1<<ceph.FeatureServerNautilus | 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureServerJewel
	MonFeaturePGID64         = 1 << ceph.FeaturePGID64
	MonFeaturePGPool3        = 1 << ceph.FeaturePGPool3
	MonFeatureOSDEnc         = 1 << ceph.FeatureOSDEnc
	MonFeatureSubscribe2     = 1 << ceph.FeatureSubscribe2
	MonFeatureMDSEnc         = 1 << ceph.FeatureMDSEnc
)

// MaxMonEntries caps every decoded collection independently of the bytes
// left, so collections of empty elements stay bounded.
const MaxMonEntries = 1 << 20

// Header describes a message on the wire. Priority applies only on send.
type Header struct {
	Type, Version, Compat, Priority uint16
	Middle, Data                    bool
}

// MonDecoder admits exactly one type, header version and compat; middle and
// data only where the type carries them; and the whole message within
// limit.
func MonDecoder(m message.Message, h Header, limit uint32) (*wire.Decoder, error) {
	d, err := ExactDecoder(m, h, limit)
	if errors.Is(err, wire.ErrVersion) {
		return nil, fmt.Errorf("%w: %w", ceph.ErrMonMessageVersion, err)
	}
	return d, err
}

// MonEncoder appends only while the message stays within its limit; the
// first refusal is sticky and nothing more is copied.
type MonEncoder struct {
	wire.Encoder
	limit uint32
	room  uint64 // bytes the front may still take
	err   error
}

// Room is the number of bytes the front may still take.
func (e *MonEncoder) Room() uint64 { return e.room }

// Err is the encoder's first refusal, or nil.
func (e *MonEncoder) Err() error { return e.err }

// NewMonEncoder reserves room for the header and supplied segment sizes. A zero limit selects wire.DefaultLimit.
func NewMonEncoder(limit uint32, segments ...int) *MonEncoder {
	limit = Limit(limit)
	room := int64(limit) - message.HeaderSize
	for _, s := range segments {
		room -= int64(s)
	}
	e := &MonEncoder{limit: limit}
	if room < 0 {
		e.err = wire.ErrLimit
	} else {
		e.room = uint64(room)
	}
	return e
}

func (e *MonEncoder) Take(n uint64) bool {
	if e.err != nil {
		return false
	}
	if n > e.room {
		e.err = wire.ErrLimit
		return false
	}
	e.room -= n
	return true
}

func (e *MonEncoder) U8(v uint8) {
	if e.Take(1) {
		e.Encoder.U8(v)
	}
}

func (e *MonEncoder) U16(v uint16) {
	if e.Take(2) {
		e.Encoder.U16(v)
	}
}

func (e *MonEncoder) U32(v uint32) {
	if e.Take(4) {
		e.Encoder.U32(v)
	}
}

func (e *MonEncoder) U64(v uint64) {
	if e.Take(8) {
		e.Encoder.U64(v)
	}
}

func (e *MonEncoder) Raw(v []byte) {
	if e.Take(uint64(len(v))) {
		e.Encoder.Raw(v)
	}
}

func (e *MonEncoder) Bytes(v []byte) {
	if uint64(len(v)) > math.MaxUint32 {
		e.Fail(wire.ErrLimit)
		return
	}
	if e.Take(4 + uint64(len(v))) {
		e.Encoder.Bytes(v)
	}
}

func (e *MonEncoder) String(v string) {
	if e.Take(4 + uint64(len(v))) {
		e.Encoder.String(v)
	}
}

func (e *MonEncoder) Bool(v bool) {
	if v {
		e.U8(1)
	} else {
		e.U8(0)
	}
}

func (e *MonEncoder) Fail(err error) {
	if e.err == nil {
		e.err = err
	}
}

// Struct writes a versioned envelope around body, which build fills.
func (e *MonEncoder) Struct(version, compat uint8, build func(*MonEncoder)) {
	if !e.Take(6) {
		return
	}
	body := &MonEncoder{room: e.room, err: e.err}
	build(body)
	if body.err != nil {
		e.Fail(body.err)
		return
	}
	e.room = body.room
	e.Encoder.Struct(version, compat, body.Data)
}

func (e *MonEncoder) Addresses(addrs []ceph.Address) {
	if len(addrs) > 64 {
		e.Fail(fmt.Errorf("%w: more than 64 addresses", ceph.ErrMonMessageContent))
		return
	}
	var w wire.Encoder
	EncodeAddresses(&w, addrs)
	e.Raw(w.Data)
}

func (e *MonEncoder) Address(a ceph.Address) {
	var w wire.Encoder
	EncodeAddress(&w, a)
	e.Raw(w.Data)
}

// EncodeSortedStringMap writes a count and key/value pairs in bytewise key order.
func EncodeSortedStringMap(e interface {
	U32(uint32)
	String(string)
}, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	e.U32(uint32(len(keys)))
	for _, k := range keys {
		e.String(k)
		e.String(m[k])
	}
}

func (e *MonEncoder) Strings(v []string) {
	e.U32(uint32(len(v)))
	for _, s := range v {
		e.String(s)
	}
}

func (e *MonEncoder) Int32Set(v []int32) {
	if !Ascending(v, cmp.Compare[int32]) {
		e.Fail(fmt.Errorf("%w: set values are not strictly ascending", ceph.ErrMonMessageContent))
		return
	}
	e.U32(uint32(len(v)))
	for _, x := range v {
		e.U32(uint32(x))
	}
}

// RawStructure writes one consumer-supplied complete structure.
func (e *MonEncoder) RawStructure(what string, b []byte, known uint8) {
	if !CheckRawStructure(b, known) {
		e.Fail(fmt.Errorf("%w: %s is not one complete structure", ceph.ErrMonMessageContent, what))
		return
	}
	e.Raw(b)
}

// Message returns the built Message, checked whole against limit.
func (e *MonEncoder) Message(h Header, middle, data []byte) (message.Message, error) {
	if !h.Middle && len(middle) > 0 || !h.Data && len(data) > 0 {
		return message.Message{}, message.ErrFrame
	}
	if e.err != nil {
		return message.Message{}, e.err
	}
	m := message.Message{Type: h.Type, Version: h.Version, CompatVersion: h.Compat, Priority: h.Priority, Front: e.Data, Middle: middle, Data: data}
	if m.FrameSize() > uint64(e.limit) {
		return message.Message{}, wire.ErrLimit
	}
	return m, nil
}

// DecodeFSID reads a 16-byte cluster identifier.
func DecodeFSID(d *wire.Decoder) (f ceph.FSID) {
	copy(f[:], d.Raw(16))
	return f
}

// DecodeInt32Set reads a strictly increasing set of signed integers.
func DecodeInt32Set(d *wire.Decoder) []int32 {
	n := d.Count(4, MaxMonEntries)
	out := make([]int32, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, int32(d.U32()))
	}
	if !Ascending(out, cmp.Compare[int32]) {
		d.Fail(fmt.Errorf("%w: set values are not strictly ascending", message.ErrFrame))
	}
	return out
}

// EncodeFloat64 writes the IEEE 754 binary64 representation.
func EncodeFloat64(e *MonEncoder, v float64) { e.U64(math.Float64bits(v)) }

// DecodeFloat64 reads an IEEE 754 binary64 value.
func DecodeFloat64(d *wire.Decoder) float64 { return math.Float64frombits(d.U64()) }

// Ascending reports whether keys are strictly ascending, as a std::map
// encodes them.
func Ascending[T any](items []T, compare func(a, b T) int) bool {
	for i := 1; i < len(items); i++ {
		if compare(items[i-1], items[i]) >= 0 {
			return false
		}
	}
	return true
}

// DecodePaxos reads the version and consumes both deprecated session fields.
func DecodePaxos(d *wire.Decoder) uint64 {
	version := d.U64()
	d.U16() // deprecated_session_mon
	d.U64() // deprecated_session_mon_tid
	return version
}

// DecodeUTime reads seconds followed by nanoseconds.
func DecodeUTime(d *wire.Decoder) ceph.UTime {
	return ceph.UTime{Seconds: d.U32(), Nanoseconds: d.U32()}
}

// MaxMgrMapEntries caps the entries of a decoded string map.
const MaxMgrMapEntries = 1 << 16

// PaxosPrefix writes a PaxosServiceMessage prefix: the version, a deprecated
// session_mon of -1 and a session_mon_tid of 0. Client-built messages use
// version 0.
func PaxosPrefix(e interface {
	U64(uint64)
	U16(uint16)
}, version uint64) {
	e.U64(version)
	e.U16(0xffff)
	e.U64(0)
}

// EncodeUTime writes seconds followed by nanoseconds.
func EncodeUTime(e interface{ U32(uint32) }, t ceph.UTime) { e.U32(t.Seconds); e.U32(t.Nanoseconds) }

// FrontDecoder admits a bounded daemon message in the inclusive version
// range h.Compat through h.Version. Compat must not exceed h.Compat.
func FrontDecoder(m message.Message, h Header, limit uint32) (*wire.Decoder, error) {
	if err := CheckFrame(m, h, limit); err != nil {
		return nil, err
	}
	if m.Version < h.Compat || m.Version > h.Version || m.CompatVersion > h.Compat {
		return nil, fmt.Errorf("%w: type %d header %d/%d, admitted versions %d..%d with compat <= %d", wire.ErrVersion, h.Type, m.Version, m.CompatVersion, h.Compat, h.Version, h.Compat)
	}
	return wire.NewDecoderLimit(m.Front, Limit(limit)), nil
}

// FitsFrame refuses a front that, with the 41-byte message header, exceeds
// limit (zero selects wire.DefaultLimit).
func FitsFrame(front []byte, limit uint32) error {
	limit = Limit(limit)
	if uint64(len(front))+message.HeaderSize > uint64(limit) {
		return fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, wire.ErrLimit)
	}
	return nil
}
