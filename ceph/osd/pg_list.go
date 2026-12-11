package osd

// PGCursor preserves the wire hobject_t. Raw is owned and may be resubmitted
// verbatim; Max is the global sentinel, not the end-of-this-PG indication.
type PGCursor struct {
	Key, Object, Namespace string
	Snap                   uint64
	Hash                   uint32
	Max                    bool
	Pool                   int64
	Raw                    []byte
}
