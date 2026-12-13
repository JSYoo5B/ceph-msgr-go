package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

const (
	GetOmapKeys         Opcode = Opcode(ceph.OSDOpOmapGetKeys)
	GetOmapValues       Opcode = Opcode(ceph.OSDOpOmapGetValues)
	GetOmapHeader       Opcode = Opcode(ceph.OSDOpOmapGetHeader)
	GetOmapValuesByKeys Opcode = Opcode(ceph.OSDOpOmapGetValuesByKeys)
	CompareOmap         Opcode = Opcode(ceph.OSDOpOmapCompare)
	SetOmapValues       Opcode = Opcode(ceph.OSDOpOmapSetValues)
	SetOmapHeader       Opcode = Opcode(ceph.OSDOpOmapSetHeader)
	ClearOmap           Opcode = Opcode(ceph.OSDOpOmapClear)
	RemoveOmapKeys      Opcode = Opcode(ceph.OSDOpOmapRemoveKeys)
	RemoveOmapKeyRange  Opcode = Opcode(ceph.OSDOpOmapRemoveKeyRange)
)
