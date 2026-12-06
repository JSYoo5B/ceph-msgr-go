package msgr

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// MGR messages an OSD sends (ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc
// _send_open and _send_report). They are the forms the MGR daemon role
// decodes (DecodeMgrDaemonOpen, DecodeMgrDaemonReport, DecodePGStats); the
// encoders below write the pinned head versions.

// EncodeMgrOSDOpen builds MMgrOpen 3/1 as a stock OSD sends it: daemon_name
// the OSD ID, an empty service_name, service_daemon false, then config_bl and
// config_defaults_bl as supplied.
func EncodeMgrOSDOpen(daemon string, config, configDefaults []byte, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	e.String(daemon)
	e.String("")
	e.U8(0)
	e.Bytes(config)
	e.Bytes(configDefaults)
	if uint64(len(e.Data)) > uint64(limit) {
		return MessageData{}, fmt.Errorf("%w: %w", ErrOSDControlContent, wire.ErrLimit)
	}
	return MessageData{Type: MgrOpenMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

// EncodeMgrDaemonReport builds MMgrReport 9/1 from r (r.Version is not
// read). Declarations are written as PerfCounterType 3/1 with their
// priority and unit; Packed, each OSD performance-metric entry and the
// metric payload must be complete encodings, as DecodeMgrDaemonReport
// returns them. Status and TaskStatus are written absent when nil.
func EncodeMgrDaemonReport(r MgrDaemonReport, limit uint32) (MessageData, error) {
	if len(r.Declare) > maxMgrCounterTypes || len(r.Undeclare) > maxMgrCounterTypes || len(r.HealthMetrics) > maxMgrMapEntries || len(r.OSDPerfMetricReports) > maxMgrMapEntries {
		return MessageData{}, fmt.Errorf("%w: too many report entries", ErrMgrReportContent)
	}
	for _, entry := range r.OSDPerfMetricReports {
		if !checkRawStructure(entry.Key, 1) || !checkRawStructure(entry.Value, 1) {
			return MessageData{}, fmt.Errorf("%w: OSD performance-metric entry is not two 1/1 structures", ErrMgrReportContent)
		}
	}
	if r.MetricReport != nil && ((r.MetricReport.Type != MgrMetricOSD && r.MetricReport.Type != MgrMetricMDS) || !checkRawStructure(r.MetricReport.Payload, 1)) {
		return MessageData{}, fmt.Errorf("%w: invalid metric report payload", ErrMgrReportContent)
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
	if uint64(len(e.Data)) > uint64(limit) {
		return MessageData{}, fmt.Errorf("%w: %w", ErrMgrReportContent, wire.ErrLimit)
	}
	return MessageData{Type: MgrReportMessage, Version: 9, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

func encodeOptionalStringMap(e *wire.Encoder, m map[string]string) {
	if m == nil {
		e.U8(0)
		return
	}
	e.U8(1)
	encodeSortedStringMap(e, m)
}
