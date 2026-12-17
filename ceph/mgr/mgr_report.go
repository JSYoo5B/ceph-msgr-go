package mgr

import (
	"errors"
)

// Health check severities (health_status_t).
const (
	// HealthError reports an error.
	HealthError uint8 = 0
	// HealthWarn reports a warning.
	HealthWarn uint8 = 1
	// HealthOK reports healthy status.
	HealthOK uint8 = 2
)

// HealthCheck is one health_check_map_t entry, keyed by Code. Detail is
// the ordered detail list. The MON replaces the checks of its MGR stat
// service with a report's, so a check absent from the next accepted report
// is cleared.
type HealthCheck struct {
	Code     string
	Severity uint8
	Summary  string
	Detail   []string
	Count    int64
}

// ProgressEvent is one progress_events entry, keyed by ID.
type ProgressEvent struct {
	ID          string
	Message     string
	Progress    float32
	AddToStatus bool // add_to_ceph_s
}

// MonMgrReport is the content of one MMonMgrReport. ServiceMap is an
// encoded ServiceMap or empty; Digest is one encoded PGMapDigest.
type MonMgrReport struct {
	HealthChecks []HealthCheck
	ServiceMap   []byte
	Progress     []ProgressEvent
	GlobalID     uint64
	Digest       []byte
}

// ErrMgrReportContent refuses report content the receiving MON could not
// decode or that a native map could not hold: a duplicate health check code
// or progress event ID, an unknown severity, an empty or malformed digest
// or a malformed ServiceMap.
var ErrMgrReportContent = errors.New("ceph messenger: invalid MGR report content")
