package mon

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// LogBatch is a MON log-service update. Version is the service cursor, distinct
// from the source-specific Sequence carried by each entry.
type LogBatch struct {
	Version uint64
	FSID    ceph.FSID
	Entries []LogEntry
}

// LogEntry preserves Tentacle's source identity, raw timestamp and priority.
// NameID is the ceph.EntityName identifier, without an invented type-name prefix.
// RankNumber is signed because Ceph uses negative ranks for unknown entities.
type LogEntry struct {
	NameType             uint32
	NameID               string
	RankType             uint8
	RankNumber           int64
	Addresses            []ceph.Address
	Seconds, Nanoseconds uint32
	Sequence             uint64
	Priority             uint16
	Message, Channel     string
}
