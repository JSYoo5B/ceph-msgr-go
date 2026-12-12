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

// PGListFilter names an OSD-side PGNLS filter: "plain" (built into the
// OSD) or "<class>.<filter>" from an object class the OSD loads. Input is the
// filter's raw parameters, sent unchanged. An unknown class or filter is
// refused by the OSD with -EINVAL (-EPERM when class loading is denied).
type PGListFilter struct {
	Name  string
	Input []byte
}

// PGListEntry is raw naming/locator metadata, in server traversal order.
type PGListEntry struct{ Namespace, Object, Key string }
