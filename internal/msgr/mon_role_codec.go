package msgr

import (
	"cmp"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Shared codec rules of the MON role's messages (internal/monrole parts 2
// and 3; mon_quorum.go, mon_service_inbound.go and mon_service_outbound.go).
//
// Versions. Each decoder admits exactly the header version and compat a
// pinned Tentacle encoder writes on the session (stated on each type) and
// refuses any other, even inside the compat range, with an error wrapping
// ErrMonMessageVersion. A message class that leaves its compat at 0 goes
// out with compat equal to its version, because Message::encode replaces a
// zero compat (ceph/ceph/blob/v20.2.4/src/msg/Message.cc); a message whose
// payload a pinned sender fills before Message::encode keeps compat 0 (the
// MON's MPing reply).
//
// Bounds. Every decoder checks the whole received message (the 41-byte
// message header, front, middle and data) against the caller's limit before
// any field is allocated, and every collection count against the bytes
// that remain. Every encoder writes through a bounded encoder that refuses,
// before copying, any field that would take the message past the limit, so
// a refused message copies at most limit bytes; the built message is then
// checked whole. A refusal is wire.ErrLimit. Segments a pinned encoder
// never writes for a type are refused with ErrFrame when present.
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

// ErrMonMessageVersion refuses a MON-role message header other than the
// admitted one.
var ErrMonMessageVersion = fmt.Errorf("%w: MON-role message header not admitted", wire.ErrVersion)

// ErrMonMessageContent refuses consumer content a pinned encoder could not
// have produced: keys out of order or repeated, a malformed raw structure,
// or a field out of its wire range.
var ErrMonMessageContent = errors.New("ceph messenger: invalid MON-role message content")

// ErrMonMessageFeature refuses an encoding the session's negotiated
// features do not select (the pinned encoder would write another form).
var ErrMonMessageFeature = errors.New("ceph messenger: session features do not select this MON-role message encoding")

// Message priorities (msg/Message.h).
const (
	monPriorityDefault uint16 = 127
	monPriorityHigh    uint16 = 196
)

// Feature bits read by the MON-role encoders (include/ceph_features.h).
const (
	monFeatureMonEnc         = 1 << 15
	monFeatureMsgAddr2       = 1 << 59
	monFeatureServerNautilus = 1<<2 | 1<<28 | 1<<57
	monFeaturePGID64         = 1 << 9
	monFeaturePGPool3        = 1 << 11
	monFeatureOSDEnc         = 1 << 13
	monFeatureSubscribe2     = 1 << 4
	monFeatureMDSEnc         = 1 << 29
)

// maxMonEntries caps every decoded collection independently of the bytes
// left, so collections of empty elements stay bounded.
const maxMonEntries = 1 << 20

// monDecoder admits exactly one type, header version and compat; middle and
// data only where the type carries them; and the whole message within
// limit.
func monDecoder(m message.Message, typ, version, compat uint16, middle, data bool, limit uint32) (*wire.Decoder, error) {
	if m.Type != typ || (!middle && len(m.Middle) != 0) || (!data && len(m.Data) != 0) {
		return nil, ErrFrame
	}
	if m.FrameSize() > uint64(limit) {
		return nil, wire.ErrLimit
	}
	if m.Version != version || m.CompatVersion != compat {
		return nil, fmt.Errorf("%w: type %d header %d/%d, admitted %d/%d", ErrMonMessageVersion, typ, m.Version, m.CompatVersion, version, compat)
	}
	return wire.NewDecoderLimit(m.Front, limit), nil
}

// monEncoder appends only while the message stays within its limit; the
// first refusal is sticky and nothing more is copied.
type monEncoder struct {
	wire.Encoder
	room uint64 // bytes the front may still take
	err  error
}

func newMonEncoder(limit uint32, segments ...int) *monEncoder {
	room := int64(limit) - 41
	for _, s := range segments {
		room -= int64(s)
	}
	e := &monEncoder{}
	if room < 0 {
		e.err = wire.ErrLimit
	} else {
		e.room = uint64(room)
	}
	return e
}

func (e *monEncoder) take(n uint64) bool {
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

func (e *monEncoder) U8(v uint8) {
	if e.take(1) {
		e.Encoder.U8(v)
	}
}
func (e *monEncoder) U16(v uint16) {
	if e.take(2) {
		e.Encoder.U16(v)
	}
}
func (e *monEncoder) U32(v uint32) {
	if e.take(4) {
		e.Encoder.U32(v)
	}
}
func (e *monEncoder) U64(v uint64) {
	if e.take(8) {
		e.Encoder.U64(v)
	}
}
func (e *monEncoder) Raw(v []byte) {
	if e.take(uint64(len(v))) {
		e.Encoder.Raw(v)
	}
}
func (e *monEncoder) Bytes(v []byte) {
	if uint64(len(v)) > math.MaxUint32 {
		e.fail(wire.ErrLimit)
		return
	}
	if e.take(4 + uint64(len(v))) {
		e.Encoder.Bytes(v)
	}
}
func (e *monEncoder) String(v string) {
	if e.take(4 + uint64(len(v))) {
		e.Encoder.String(v)
	}
}
func (e *monEncoder) Bool(v bool) {
	if v {
		e.U8(1)
	} else {
		e.U8(0)
	}
}
func (e *monEncoder) fail(err error) {
	if e.err == nil {
		e.err = err
	}
}

// Struct writes a versioned envelope around body, which build fills.
func (e *monEncoder) Struct(version, compat uint8, build func(*monEncoder)) {
	if !e.take(6) {
		return
	}
	body := &monEncoder{room: e.room, err: e.err}
	build(body)
	if body.err != nil {
		e.fail(body.err)
		return
	}
	e.room = body.room
	e.Encoder.Struct(version, compat, body.Data)
}

func (e *monEncoder) Addresses(addrs []Address) {
	if len(addrs) > 64 {
		e.fail(fmt.Errorf("%w: more than 64 addresses", ErrMonMessageContent))
		return
	}
	var w wire.Encoder
	EncodeAddresses(&w, addrs)
	e.Raw(w.Data)
}

func (e *monEncoder) Address(a Address) {
	var w wire.Encoder
	a.Encode(&w)
	e.Raw(w.Data)
}

func (e *monEncoder) StringMap(m map[string]string) {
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

func (e *monEncoder) Strings(v []string) {
	e.U32(uint32(len(v)))
	for _, s := range v {
		e.String(s)
	}
}

func (e *monEncoder) Paxos(version uint64) { e.U64(version); e.U16(0xffff); e.U64(0) }

func (e *monEncoder) UTime(t UTime) { e.U32(t.Seconds); e.U32(t.Nanoseconds) }

// Int32Set writes a std::set<int32_t>; values must be strictly ascending.
func (e *monEncoder) Int32Set(v []int32) {
	if !ascending(v, cmp.Compare[int32]) {
		e.fail(fmt.Errorf("%w: set values are not strictly ascending", ErrMonMessageContent))
		return
	}
	e.U32(uint32(len(v)))
	for _, x := range v {
		e.U32(uint32(x))
	}
}

// RawStructure writes one consumer-supplied complete structure.
func (e *monEncoder) RawStructure(what string, b []byte, known uint8) {
	if !checkRawStructure(b, known) {
		e.fail(fmt.Errorf("%w: %s is not one complete structure", ErrMonMessageContent, what))
		return
	}
	e.Raw(b)
}

// message returns the built message, checked whole against limit.
func (e *monEncoder) message(typ, version, compat, priority uint16, middle, data []byte, limit uint32) (message.Message, error) {
	if e.err != nil {
		return message.Message{}, e.err
	}
	m := message.Message{Type: typ, Version: version, CompatVersion: compat, Priority: priority, Front: e.Data, Middle: middle, Data: data}
	if m.FrameSize() > uint64(limit) {
		return message.Message{}, wire.ErrLimit
	}
	return m, nil
}

func monDone(d *wire.Decoder) error { return d.Done() }

func decodeMonPaxos(d *wire.Decoder) uint64 { return decodePaxos(d) }

func decodeFSID(d *wire.Decoder) (f [16]byte) {
	copy(f[:], d.Raw(16))
	return f
}

func decodeInt32Set(d *wire.Decoder) []int32 {
	n := d.Count(4, maxMonEntries)
	out := make([]int32, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, int32(d.U32()))
	}
	if !ascending(out, cmp.Compare[int32]) {
		d.Fail(fmt.Errorf("%w: set values are not strictly ascending", ErrFrame))
	}
	return out
}

func decodeMonRaw(d *wire.Decoder, known uint8) []byte { return rawStructure(d, known) }

func encodeFloat64(e *monEncoder, v float64) { e.U64(math.Float64bits(v)) }
func decodeFloat64(d *wire.Decoder) float64  { return math.Float64frombits(d.U64()) }

func monWrap(what string, err *error) {
	if *err != nil && !errors.Is(*err, ErrMonMessageVersion) && !errors.Is(*err, wire.ErrLimit) {
		*err = fmt.Errorf("%w: invalid %s: %w", ErrFrame, what, *err)
	} else if *err != nil {
		*err = fmt.Errorf("%s: %w", what, *err)
	}
}
