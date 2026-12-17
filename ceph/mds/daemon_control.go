package mds

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ErrDaemonControlContent refuses consumer content of an MDS daemon-role
// message that the pinned encoder could not have written, or that would make
// the encoded message exceed the frame limit. Nothing was sent.
var ErrDaemonControlContent = errors.New("ceph mds: invalid MDS daemon control content")

// Health severities (health_status_t in include/health.h).
const (
	// HealthError reports an error.
	HealthError uint8 = 0
	// HealthWarn reports a warning.
	HealthWarn uint8 = 1
	// HealthOK reports healthy status.
	HealthOK uint8 = 2
)

// HealthMetric is one MDSHealthMetric 1/1: its mds_metric_t type (never
// MDS_HEALTH_NULL, which the pinned encoder and decoder assert against), its
// health_status_t severity, message and metadata.
type HealthMetric struct {
	Type     uint16
	Severity uint8
	Message  string
	Metadata map[string]string
}

// Beacon is the content of one MMDSBeacon. LastEpochSeen is the
// PaxosServiceMessage version: the last MDSMap epoch the sender saw, or in a
// MON reply the effective epoch. SysInfo is encoded, and decoded, only in the
// boot state (StateBoot), as the pinned encoder does; it must be empty in
// every other state. Compat masks are the wire masks, whose lowest bit the
// pinned encoder always clears.
type Beacon struct {
	LastEpochSeen uint32
	FSID          ceph.FSID
	GlobalID      uint64
	State         int32
	Seq           uint64
	Name          string
	Compat        CompatSet
	Health        []HealthMetric
	SysInfo       map[string]string
	MDSFeatures   uint64
	FS            string
}

// LoadTargets is one MMDSLoadTargets: the sender's global ID and the set of
// ranks it exports load to, in ascending order without repeats (a
// std::set<mds_rank_t>).
type LoadTargets struct {
	GlobalID uint64
	Targets  []int32
}

// RemoveSnaps is one MRemoveSnaps: snapshot IDs by pool, each pool's list in
// the order given (a std::vector), pools ascending (a std::map).
type RemoveSnaps struct {
	Snaps map[int32][]uint64
}
