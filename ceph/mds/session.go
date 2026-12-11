package mds

// MClientSession operations (CEPH_SESSION_*) a client receives as raw
// session events. The numeric values are wire data.
const (
	SessionOpen          uint32 = 1
	SessionStale         uint32 = 6
	SessionRecallState   uint32 = 7
	SessionFlushMessage  uint32 = 8
	SessionForceReadOnly uint32 = 10
)

// CapAuth is one decoded MDSCapAuth entry from a session OPEN. UID -1 is
// MDS_AUTH_UID_ANY. Values are raw server grants, not enforced locally.
type CapAuth struct {
	UID                             int64
	GIDs                            []uint32
	Path, FilesystemName            string
	RootSquash, Readable, Writeable bool
}

// ClientSession is one MClientSession payload. Version is the header version
// (1 for head-only messages, 7 otherwise). Feature and metric bitsets keep
// their raw little-endian bytes.
type ClientSession struct {
	Version            uint16
	Op                 uint32
	Sequence           uint64
	Stamp              Time
	MaxCaps, MaxLeases uint32
	Metadata           map[string]string
	SupportedFeatures  []byte
	MetricFlags        []byte
	Flags              uint32
	CapAuths           []CapAuth
	OldestClientTID    uint64
}
