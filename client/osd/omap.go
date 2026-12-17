package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

const (
	// GetOmapKeys selects ceph.OSDOpOmapGetKeys in a request vector.
	GetOmapKeys Opcode = Opcode(ceph.OSDOpOmapGetKeys)
	// GetOmapValues selects ceph.OSDOpOmapGetValues in a request vector.
	GetOmapValues Opcode = Opcode(ceph.OSDOpOmapGetValues)
	// GetOmapHeader selects ceph.OSDOpOmapGetHeader in a request vector.
	GetOmapHeader Opcode = Opcode(ceph.OSDOpOmapGetHeader)
	// GetOmapValuesByKeys selects ceph.OSDOpOmapGetValuesByKeys in a request vector.
	GetOmapValuesByKeys Opcode = Opcode(ceph.OSDOpOmapGetValuesByKeys)
	// CompareOmap selects ceph.OSDOpOmapCompare in a request vector.
	CompareOmap Opcode = Opcode(ceph.OSDOpOmapCompare)
	// SetOmapValues selects ceph.OSDOpOmapSetValues in a request vector.
	SetOmapValues Opcode = Opcode(ceph.OSDOpOmapSetValues)
	// SetOmapHeader selects ceph.OSDOpOmapSetHeader in a request vector.
	SetOmapHeader Opcode = Opcode(ceph.OSDOpOmapSetHeader)
	// ClearOmap selects ceph.OSDOpOmapClear in a request vector.
	ClearOmap Opcode = Opcode(ceph.OSDOpOmapClear)
	// RemoveOmapKeys selects ceph.OSDOpOmapRemoveKeys in a request vector.
	RemoveOmapKeys Opcode = Opcode(ceph.OSDOpOmapRemoveKeys)
	// RemoveOmapKeyRange selects ceph.OSDOpOmapRemoveKeyRange in a request vector.
	RemoveOmapKeyRange Opcode = Opcode(ceph.OSDOpOmapRemoveKeyRange)
)
