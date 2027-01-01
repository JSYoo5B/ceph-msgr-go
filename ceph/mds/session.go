package mds

// ClientSession.Op carries an MClientSession operation.
const (
	// SessionRequestOpen asks the MDS to open a client session.
	SessionRequestOpen uint32 = 0
	// SessionOpen confirms to the client that the MDS opened the session.
	SessionOpen uint32 = 1
	// SessionRequestClose asks the MDS to close the client's session.
	SessionRequestClose uint32 = 2
	// SessionClose notifies the client that the MDS closed the session.
	SessionClose uint32 = 3
	// SessionRequestRenewCaps asks the MDS to renew the client's capabilities.
	SessionRequestRenewCaps uint32 = 4
	// SessionRenewCaps is the MDS reply to a client's capability renewal request.
	SessionRenewCaps uint32 = 5
	// SessionStale tells the client its session needs renewal.
	SessionStale uint32 = 6
	// SessionRecallState asks the client to reduce its cached state.
	SessionRecallState uint32 = 7
	// SessionFlushMessage asks the client to acknowledge a flush sent by
	// the MDS (Ceph v20.2.4 src/mds/Server.cc).
	SessionFlushMessage uint32 = 8
	// SessionFlushMessageAck is the client's reply to SessionFlushMessage.
	SessionFlushMessageAck uint32 = 9
	// SessionForceReadOnly tells the client to stop writing.
	SessionForceReadOnly uint32 = 10
	// SessionReject tells the client the MDS refused its session.
	SessionReject uint32 = 11
	// SessionRequestFlushMDLog asks the MDS to flush its metadata journal.
	SessionRequestFlushMDLog uint32 = 12
)

// SessionFlagBlocklisted marks a session refusal due to blocklisting.
const SessionFlagBlocklisted uint32 = 1

// CapAuth is one decoded MDSCapAuth entry from a session OPEN. UID -1 is
// MDS_AUTH_UID_ANY. Values are raw server grants, not enforced locally.
type CapAuth struct {
	UID                             int64
	GIDs                            []uint32
	Path, FilesystemName            string
	RootSquash, Readable, Writeable bool
}

// ClientSession is one MClientSession payload. Version is the header version
// (1 for head-only messages, 5 from Quincy and Reef before 18.2.4, 7 otherwise).
// Feature and metric bitsets keep their raw little-endian bytes.
// Version 5 carries neither CapAuths nor OldestClientTID. After decoding,
// CapAuths is nil, which does not mean that the client has no grant, and
// OldestClientTID is 2^64-1, the native value for none.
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
