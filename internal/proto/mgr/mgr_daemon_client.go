package mgr

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The daemon roles use EncodeMgrDaemonOpen and EncodeMgrDaemonReport
// to send the messages that DecodeMgrDaemonOpen and DecodeMgrDaemonReport
// accept for non-service daemons. See ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc
// (_send_open and _send_report).

// EncodeMgrDaemonOpen builds MMgrOpen 3/1 as a stock non-service daemon sends
// it: daemon_name, service_name (empty unless set by a MON),
// service_daemon false, then config_bl and config_defaults_bl as supplied.
func EncodeMgrDaemonOpen(daemon, service string, config, configDefaults []byte, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.String(daemon)
	e.String(service)
	e.U8(0)
	e.Bytes(config)
	e.Bytes(configDefaults)
	if err := codec.FitsFrame(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.MgrOpenMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

// EncodeMgrDaemonReport builds MMgrReport 9/1 from r (r.Version is not
// read). Declarations are written as PerfCounterType 3/1 with their
// priority and unit; Packed, each OSD performance-metric entry and the
// metric payload must be complete encodings, as DecodeMgrDaemonReport
// returns them. Status and TaskStatus are written absent when nil. The
// packed values are not read here; MgrCounterSchema checks them against
// the connection's declarations. A refusal wraps ErrDaemonClientContent and,
// being MMgrReport content, ErrMgrReportContent.
func EncodeMgrDaemonReport(r cephmgr.MgrDaemonReport, limit uint32) (message.Message, error) {
	m, err := encodeMgrDaemonReport(r, limit)
	if err != nil {
		return message.Message{}, fmt.Errorf("%w: %w", cephmgr.ErrMgrReportContent, err)
	}
	return m, nil
}

func encodeMgrDaemonReport(r cephmgr.MgrDaemonReport, limit uint32) (message.Message, error) {
	if len(r.Declare) > maxMgrCounterTypes || len(r.Undeclare) > maxMgrCounterTypes || len(r.HealthMetrics) > codec.MaxMgrMapEntries ||
		len(r.OSDPerfMetricReports) > codec.MaxMgrMapEntries || len(r.Status) > codec.MaxMgrMapEntries || len(r.TaskStatus) > codec.MaxMgrMapEntries {
		return message.Message{}, fmt.Errorf("%w: too many report entries", ceph.ErrDaemonClientContent)
	}
	// Bound opaque structures together before copying any of them. FitsFrame
	// below also counts the rest of the message.
	rawBytes := uint64(message.HeaderSize)
	if r.MetricReport != nil {
		rawBytes += uint64(len(r.MetricReport.Payload))
	}
	for _, entry := range r.OSDPerfMetricReports {
		rawBytes += uint64(len(entry.Key)) + uint64(len(entry.Value))
		if !codec.CheckRawStructure(entry.Key, 1) || !codec.CheckRawStructure(entry.Value, 1) {
			return message.Message{}, fmt.Errorf("%w: OSD performance-metric entry is not two 1/1 structures", ceph.ErrDaemonClientContent)
		}
	}
	if rawBytes > uint64(codec.Limit(limit)) {
		return message.Message{}, fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, wire.ErrLimit)
	}
	if r.MetricReport != nil && ((r.MetricReport.Type != MgrMetricOSD && r.MetricReport.Type != MgrMetricMDS) || !codec.CheckRawStructure(r.MetricReport.Payload, 1)) {
		return message.Message{}, fmt.Errorf("%w: invalid metric report payload", ceph.ErrDaemonClientContent)
	}
	e := wire.Encoder{}
	e.String(r.DaemonName)
	e.U32(uint32(len(r.Declare)))
	for _, t := range r.Declare {
		p := wire.Encoder{}
		p.String(t.Path)
		p.String(t.Description)
		p.String(t.Nick)
		p.U8(t.Type)
		p.U8(t.Priority)
		p.U8(t.Unit)
		e.Struct(3, 1, p.Data)
	}
	e.Bytes(r.Packed)
	e.U32(uint32(len(r.Undeclare)))
	for _, path := range r.Undeclare {
		e.String(path)
	}
	e.String(r.ServiceName)
	encodeOptionalStringMap(&e, r.Status)
	e.U32(uint32(len(r.HealthMetrics)))
	for _, h := range r.HealthMetrics {
		p := wire.Encoder{}
		p.U8(h.Type)
		p.U64(h.Value)
		e.Struct(1, 1, p.Data)
	}
	e.Bytes(r.Config)
	e.U32(uint32(len(r.OSDPerfMetricReports)))
	for _, entry := range r.OSDPerfMetricReports {
		e.Raw(entry.Key)
		e.Raw(entry.Value)
	}
	encodeOptionalStringMap(&e, r.TaskStatus)
	if r.MetricReport == nil {
		e.U8(0)
	} else {
		e.U8(1)
		e.U32(r.MetricReport.Type)
		e.Raw(r.MetricReport.Payload)
	}
	if err := codec.FitsFrame(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.MgrReportMessage, Version: 9, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

func encodeOptionalStringMap(e *wire.Encoder, m map[string]string) {
	if m == nil {
		e.U8(0)
		return
	}
	e.U8(1)
	codec.EncodeSortedStringMap(e, m)
}
