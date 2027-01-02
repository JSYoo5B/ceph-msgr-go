package mgr

import (
	"fmt"
	"maps"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MGR-side daemon messages:
// what a MGR daemon role receives from the daemons and clients connected to
// it, and what it sends back. Wire layout determined from Ceph v20.2.4
// 7f793731f1b39eb4f465e960113d2363c311b964:
// ceph/ceph/blob/v20.2.4/src/messages/MMgrOpen.h, MMgrUpdate.h, MMgrReport.h
// (PerfCounterType), MMgrClose.h, MMgrConfigure.h, MMgrCommand.h,
// MMgrCommandReply.h, MCommand.h, MCommandReply.h and MPGStats.h (PG statistics codecs);
// ceph/ceph/blob/v20.2.4/src/mgr/MetricTypes.h, OSDPerfMetricTypes.h and
// DaemonHealthMetric.h for the nested metric types;
// ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc (_send_report: how packed
// counters are written) and ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.cc
// (DaemonPerfCounters::update: how they are read).
//
// The decoders read exactly the fields of each header version the pinned
// decode_payload reads, check every count against the remaining bytes and
// require the front to be consumed. A nested versioned structure of the
// version the decoder knows must be consumed exactly; one of a newer version
// whose compat the decoder supports has its appended tail skipped, as
// DECODE_FINISH does. Nothing is interpreted: which daemon a message
// belongs to, what a counter or a PG statistic means, and every reply are
// the consumer's. The OSD performance-metric queries, limits and reports
// and the metric payload variants are kept opaque, each as its complete
// length-delimited encoding, whose boundary the decoder proves.

// The retained counter-type bounds of one connection (MgrCounterSchema).
const (
	MaxMgrCounterSchemaTypes     = 1 << 16
	MaxMgrCounterSchemaPathBytes = 4 << 20
)

// MgrDaemonClose is a received MMgrClose. Its front is kept so that the
// acknowledgement repeats it exactly (MgrCloseEcho).
type MgrDaemonClose struct {
	DaemonName, ServiceName string
	front                   []byte
}

// MgrPerfCounterLongRunAvg is PERFCOUNTER_LONGRUNAVG: such a counter's
// packed value is followed by its two average counts.
const MgrPerfCounterLongRunAvg = 0x4

// Metric payload variant types (MetricReportType, MetricConfigType).
const (
	MgrMetricOSD uint32 = 0
	MgrMetricMDS uint32 = 1
)

const (
	maxMgrCounterTypes = 1 << 20
)

func decodeOptionalStringMap(d *wire.Decoder) map[string]string {
	if !d.Bool() {
		return nil
	}
	return codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
}

// DecodeMgrDaemonOpen reads MMgrOpen versions 1 to 3 as DaemonServer
// receives it. The data segment carries nothing and must be empty.
func DecodeMgrDaemonOpen(m message.Message, limit uint32) (o cephmgr.MgrDaemonOpen, err error) {
	defer codec.AbortDecode("MGR open", &o, &err)
	d, err := codec.FrontDecoder(m, codec.Header{Type: ceph.MgrOpenMessage, Version: 3, Compat: 1, Data: true}, limit)
	if err != nil {
		return o, err
	}
	if len(m.Data) != 0 {
		return o, message.ErrFrame
	}
	o.Version = m.Version
	o.DaemonName = d.String()
	if m.Version >= 2 {
		o.ServiceName = d.String()
		o.ServiceDaemon = d.Bool()
		if o.ServiceDaemon {
			o.Metadata = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
			o.Status = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
		}
	}
	if m.Version >= 3 {
		o.Config = slices.Clone(d.Bytes())
		o.ConfigDefaults = slices.Clone(d.Bytes())
	}
	if err := d.Done(); err != nil {
		return cephmgr.MgrDaemonOpen{}, err
	}
	return o, nil
}

// DecodeMgrDaemonUpdate reads MMgrUpdate versions 1 and 2.
func DecodeMgrDaemonUpdate(m message.Message, limit uint32) (u cephmgr.MgrDaemonUpdate, err error) {
	defer codec.AbortDecode("MGR update", &u, &err)
	d, err := codec.FrontDecoder(m, codec.Header{Type: ceph.MgrUpdateMessage, Version: 2, Compat: 1, Data: true}, limit)
	if err != nil {
		return u, err
	}
	if len(m.Data) != 0 {
		return u, message.ErrFrame
	}
	u.Version = m.Version
	u.DaemonName = d.String()
	if m.Version >= 2 {
		u.ServiceName = d.String()
		u.NeedMetadataUpdate = d.Bool()
		if u.NeedMetadataUpdate {
			u.Metadata = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
			u.Status = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
		}
	}
	if err := d.Done(); err != nil {
		return cephmgr.MgrDaemonUpdate{}, err
	}
	return u, nil
}

// DecodeMgrDaemonClose reads an MMgrClose a daemon or client sent (header
// 1/1, empty middle and data).
func DecodeMgrDaemonClose(m message.Message, limit uint32) (c MgrDaemonClose, err error) {
	defer codec.AbortDecode("MGR close", &c, &err)
	// MgrCloseEcho reuses the whole front under a 1/1 header. A client
	// may ignore a compatible tail, but this acknowledgement cannot.
	d, err := codec.ExactDecoder(m, codec.Header{Type: ceph.MgrCloseMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return c, err
	}
	c.DaemonName, c.ServiceName = readMgrClose(d)
	if err = d.Done(); err != nil {
		return c, err
	}
	c.front = slices.Clone(m.Front)
	return c, nil
}

// MgrCloseEcho is native handle_close's acknowledgement: the same MMgrClose
// sent back, header 1/1, its front byte for byte.
func MgrCloseEcho(c MgrDaemonClose) (message.Message, error) {
	if c.front == nil {
		return message.Message{}, fmt.Errorf("%w: no received MGR close to acknowledge", message.ErrFrame)
	}
	return message.Message{Type: ceph.MgrCloseMessage, Version: 1, CompatVersion: 1, Priority: 127, Front: slices.Clone(c.front)}, nil
}

func decodePerfCounterType(d *wire.Decoder) cephmgr.MgrPerfCounterType {
	v, p := d.Struct(3)
	t := cephmgr.MgrPerfCounterType{Version: v, Priority: 5}
	t.Path, t.Description, t.Nick = p.String(), p.String(), p.String()
	t.Type = p.U8()
	if v >= 2 {
		t.Priority = p.U8()
	}
	if v >= 3 {
		t.Unit = p.U8()
	}
	codec.End(d, v, 3, p)
	return t
}

func decodeHealthMetric(d *wire.Decoder) cephmgr.MgrHealthMetric {
	v, p := d.Struct(1)
	h := cephmgr.MgrHealthMetric{Type: p.U8(), Value: p.U64()}
	codec.End(d, v, 1, p)
	return h
}

// decodeMetricPayload reads boost::optional<Metric*Message>: a presence
// byte, the u32 variant type and its 1/1 payload structure. Native decode
// aborts on an unknown variant; it is refused here.
func decodeMetricPayload(d *wire.Decoder) *cephmgr.MgrMetricPayload {
	if !d.Bool() {
		return nil
	}
	typ := d.U32()
	if d.Err() == nil && typ != MgrMetricOSD && typ != MgrMetricMDS {
		d.Fail(fmt.Errorf("%w: unknown metric payload type %d", message.ErrFrame, typ))
	}
	payload := codec.RawStructure(d, 1)
	if d.Err() != nil {
		return nil
	}
	return &cephmgr.MgrMetricPayload{Type: typ, Payload: payload}
}

// DecodeMgrDaemonReport reads MMgrReport versions 1 to 9. Declarations,
// withdrawals and the packed buffer are returned together and in order;
// MgrCounterSchema reads the packed values.
func DecodeMgrDaemonReport(m message.Message, limit uint32) (r cephmgr.MgrDaemonReport, err error) {
	defer codec.AbortDecode("MGR report", &r, &err)
	d, err := codec.FrontDecoder(m, codec.Header{Type: ceph.MgrReportMessage, Version: 9, Compat: 1, Data: true}, limit)
	if err != nil {
		return r, err
	}
	if len(m.Data) != 0 {
		return r, message.ErrFrame
	}
	r.Version = m.Version
	r.DaemonName = d.String()
	n := d.Count(6+12, maxMgrCounterTypes)
	r.Declare = make([]cephmgr.MgrPerfCounterType, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		r.Declare = append(r.Declare, decodePerfCounterType(d))
	}
	r.Packed = slices.Clone(d.Bytes())
	if m.Version >= 2 {
		r.Undeclare = codec.DecodeStrings(d, maxMgrCounterTypes)
	}
	if m.Version >= 3 {
		r.ServiceName = d.String()
		r.Status = decodeOptionalStringMap(d)
	}
	if m.Version >= 5 {
		n := d.Count(6+9, codec.MaxMgrMapEntries)
		r.HealthMetrics = make([]cephmgr.MgrHealthMetric, 0, n)
		for i := 0; i < n && d.Err() == nil; i++ {
			r.HealthMetrics = append(r.HealthMetrics, decodeHealthMetric(d))
		}
	}
	if m.Version >= 6 {
		r.Config = slices.Clone(d.Bytes())
	}
	if m.Version >= 7 {
		n := d.Count(12, codec.MaxMgrMapEntries)
		r.OSDPerfMetricReports = make([]cephmgr.MgrOpaqueEntry, 0, n)
		for i := 0; i < n && d.Err() == nil; i++ {
			r.OSDPerfMetricReports = append(r.OSDPerfMetricReports, cephmgr.MgrOpaqueEntry{Key: codec.RawStructure(d, 1), Value: codec.RawStructure(d, 1)})
		}
	}
	if m.Version >= 8 {
		r.TaskStatus = decodeOptionalStringMap(d)
	}
	if m.Version >= 9 {
		r.MetricReport = decodeMetricPayload(d)
	}
	if err := d.Done(); err != nil {
		return cephmgr.MgrDaemonReport{}, err
	}
	return r, nil
}

// MgrCounterSchema is the counter declaration state of one connection: a
// sender declares a counter once per connection and later reports carry
// only its packed value, so a report can be read only after every earlier
// report of the same connection. A new connection starts a new schema (a
// stock MgrClient declares again on every new session).
//
// Apply follows native DaemonPerfCounters::update exactly: the report's
// declarations are added first (a path already known keeps its first type,
// as std::map::insert does), its withdrawals then leave the connection's
// set, and the packed buffer holds, for every surviving path in ascending
// bytewise order, a u64 value and, for LONGRUNAVG, two more u64 counts. A
// withdrawn path keeps its type, as native's per-daemon type table does. The
// packed 1/1 envelope must be consumed exactly (native skips a tail; a tail
// here means the declarations disagree). A report that fails leaves the
// schema unchanged; the connection cannot be read further.
//
// Retained state is bounded for the connection's life, stricter than
// native: only each path and its type byte are kept (not the description,
// nick, priority or unit), and the retained paths, withdrawn ones
// included, may not exceed MaxMgrCounterSchemaTypes entries or
// MaxMgrCounterSchemaPathBytes path bytes. A report whose new paths would
// pass either bound is refused with cephmgr.ErrMgrCounterSchemaLimit before any of
// its declarations are committed, so the previous schema stays intact; as
// for any failed report, the connection then ends. Within the bound a
// known path keeps its first type. Native keeps every type ever declared
// in a table shared by all daemons for the MGR's life with no bound of its
// own (ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.cc
// DaemonPerfCounters::update inserts into types and never erases;
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.h DaemonStateIndex::types),
// relying on stock senders, whose counter sets are fixed by their code and
// lie far below these bounds; a single report is bounded only by the
// messenger's frame limits there, as by MaxFrameSize here.
type MgrCounterSchema struct {
	types     map[string]uint8
	pathBytes int
	paths     []string // immutable, in packed order
}

// Clone returns an independent schema. Apply replaces shared storage only
// when a report changes the declarations.
func (s *MgrCounterSchema) Clone() MgrCounterSchema { return *s }

// Declared returns a private copy of the active paths in packed order.
func (s *MgrCounterSchema) Declared() []string {
	return append([]string{}, s.paths...)
}

func (s *MgrCounterSchema) reportPaths(r cephmgr.MgrDaemonReport) []string {
	if len(r.Declare) == 0 && len(r.Undeclare) == 0 {
		return s.paths
	}
	active := make(map[string]struct{}, len(s.paths)+len(r.Declare))
	for _, p := range s.paths {
		active[p] = struct{}{}
	}
	for _, t := range r.Declare {
		active[t.Path] = struct{}{}
	}
	for _, p := range r.Undeclare {
		delete(active, p)
	}
	paths := make([]string, 0, len(active))
	for path := range active {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

// Apply reads one report under the session frame limit (zero selects the
// default) and commits declarations and withdrawals only on success.
func (s *MgrCounterSchema) Apply(r cephmgr.MgrDaemonReport, limit uint32) ([]cephmgr.MgrCounterValue, error) {
	types := s.types
	var added map[string]uint8
	addedBytes := 0
	for _, t := range r.Declare {
		if _, ok := types[t.Path]; !ok {
			if _, ok := added[t.Path]; !ok {
				if added == nil {
					added = make(map[string]uint8)
				}
				added[t.Path] = t.Type
				addedBytes += len(t.Path)
			}
		}
	}
	if len(types)+len(added) > MaxMgrCounterSchemaTypes || s.pathBytes+addedBytes > MaxMgrCounterSchemaPathBytes {
		return nil, fmt.Errorf("%w: %d retained and %d new counter types, %d and %d path bytes: %w",
			cephmgr.ErrMgrCounterSchemaLimit, len(types), len(added), s.pathBytes, addedBytes, wire.ErrLimit)
	}
	typeOf := func(path string) uint8 {
		if t, ok := types[path]; ok {
			return t
		}
		return added[path]
	}
	paths := s.reportPaths(r)
	d := wire.NewDecoderLimit(r.Packed, codec.Limit(limit))
	version, packed := d.Struct(1)
	values := make([]cephmgr.MgrCounterValue, 0, len(paths))
	for _, p := range paths {
		t := typeOf(p)
		v := cephmgr.MgrCounterValue{Path: p, Type: t, Value: packed.U64()}
		if t&MgrPerfCounterLongRunAvg != 0 {
			v.AvgCount, v.AvgCount2 = packed.U64(), packed.U64()
		}
		values = append(values, v)
	}
	if err := d.Done(); err != nil {
		return nil, fmt.Errorf("%w: %w", cephmgr.ErrMgrCounterSchema, err)
	}
	if err := packed.Err(); err != nil {
		return nil, fmt.Errorf("%w: %d paths: %w", cephmgr.ErrMgrCounterSchema, len(paths), err)
	}
	if version <= 1 {
		if err := packed.Done(); err != nil {
			return nil, fmt.Errorf("%w: %d paths: %w", cephmgr.ErrMgrCounterSchema, len(paths), err)
		}
	}
	if len(added) != 0 {
		if len(s.types) == 0 {
			s.types = added
		} else {
			s.types = maps.Clone(s.types)
			maps.Copy(s.types, added)
		}
		s.pathBytes += addedBytes
	}
	s.paths = paths
	return values, nil
}

// serverPacificMask is CEPH_FEATUREMASK_SERVER_PACIFIC (bit 20 with the
// incarnation-3 bits 28 and 57).
const serverPacificMask = 1<<20 | 1<<28 | 1<<57

func checkLimits(b []byte, limit uint32) bool {
	d := wire.NewDecoderLimit(b, codec.Limit(limit))
	n := d.Count(6, codec.MaxMgrMapEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		d.Struct(1)
	}
	return d.Done() == nil
}

// EncodeMgrConfigure builds MMgrConfigure header 4/1. Each query must be a
// complete OSDPerfMetricQuery structure with an OSDPerfMetricLimits set; the
// consumer orders them as the native map orders its keys. As native
// should_encode does, an MDS metric configuration is sent as absent to a
// peer whose negotiated features lack SERVER_PACIFIC.
func EncodeMgrConfigure(c cephmgr.MgrConfigureData, peerFeatures uint64, limit uint32) (message.Message, error) {
	limit = codec.Limit(limit)
	// The caller's queries and configuration are bounded before any of
	// their bytes is copied: the front holds at least these. Each query
	// counts at least its minimal encoding (a 6-byte structure envelope and
	// a 4-byte limits count), so even malformed empty entries are bounded
	// before the loop that rejects them.
	if len(c.OSDPerfMetricQueries) > codec.MaxMgrMapEntries {
		return message.Message{}, wire.ErrLimit
	}
	size := uint64(4 + 4 + 4 + 1)
	for _, q := range c.OSDPerfMetricQueries {
		size += uint64(max(len(q.Key), 6)) + uint64(max(len(q.Value), 4))
	}
	if m := c.MetricConfig; m != nil && (m.Type != MgrMetricMDS || peerFeatures&serverPacificMask == serverPacificMask) {
		size += 4 + uint64(max(len(m.Payload), 6))
	}
	// The message header counts against limit with the front.
	if message.HeaderSize+size > uint64(limit) {
		return message.Message{}, wire.ErrLimit
	}
	e := wire.Encoder{}
	e.U32(c.StatsPeriod)
	e.U32(c.StatsThreshold)
	e.U32(uint32(len(c.OSDPerfMetricQueries)))
	for _, q := range c.OSDPerfMetricQueries {
		if !codec.CheckRawStructure(q.Key, 1) || !checkLimits(q.Value, limit) {
			return message.Message{}, fmt.Errorf("%w: OSD perf-metric query is not a complete encoding", message.ErrFrame)
		}
		e.Raw(q.Key)
		e.Raw(q.Value)
	}
	switch m := c.MetricConfig; {
	case m == nil, m.Type == MgrMetricMDS && peerFeatures&serverPacificMask != serverPacificMask:
		e.U8(0)
	case m.Type != MgrMetricOSD && m.Type != MgrMetricMDS, !codec.CheckRawStructure(m.Payload, 1):
		return message.Message{}, fmt.Errorf("%w: metric configuration is not a complete encoding", message.ErrFrame)
	default:
		e.U8(1)
		e.U32(m.Type)
		e.Raw(m.Payload)
	}
	m := message.Message{Type: ceph.MgrConfigureMessage, Version: 4, CompatVersion: 1, Priority: 127, Front: e.Data}
	if m.FrameSize() > uint64(limit) {
		return message.Message{}, wire.ErrLimit
	}
	return m, nil
}
