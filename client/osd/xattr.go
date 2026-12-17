package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

const (
	// GetXattr selects ceph.OSDOpGetXattr in a request vector.
	GetXattr Opcode = Opcode(ceph.OSDOpGetXattr)
	// GetXattrs selects ceph.OSDOpGetXattrs in a request vector.
	GetXattrs Opcode = Opcode(ceph.OSDOpGetXattrs)
	// CompareXattr selects ceph.OSDOpCompareXattr in a request vector.
	CompareXattr Opcode = Opcode(ceph.OSDOpCompareXattr)
	// SetXattr selects ceph.OSDOpSetXattr in a request vector.
	SetXattr Opcode = Opcode(ceph.OSDOpSetXattr)
	// RemoveXattr selects ceph.OSDOpRemoveXattr in a request vector.
	RemoveXattr Opcode = Opcode(ceph.OSDOpRemoveXattr)
)

// XattrComparison compares the caller's operand on the left against the
// stored value on the right. STRING mode compares arbitrary bytes, not text.
// U64 compares a raw little-endian uint64 operand against the server's decimal
// interpretation of the stored value. The transport does not parse stored bytes.
type XattrComparison uint8

const (
	// XattrEqual selects equal comparison for extended attributes.
	XattrEqual XattrComparison = 1
	// XattrNotEqual selects not equal comparison for extended attributes.
	XattrNotEqual XattrComparison = 2
	// XattrGreater selects greater comparison for extended attributes.
	XattrGreater XattrComparison = 3
	// XattrGreaterEqual selects greater equal comparison for extended attributes.
	XattrGreaterEqual XattrComparison = 4
	// XattrLess selects less comparison for extended attributes.
	XattrLess XattrComparison = 5
	// XattrLessEqual selects less equal comparison for extended attributes.
	XattrLessEqual XattrComparison = 6
)

// XattrMode selects the native CMPXATTR operand format. CompareXattr
// requires an explicit mode; every other opcode requires zero.
type XattrMode uint8

const (
	// XattrString selects string comparison for extended attributes.
	XattrString XattrMode = XattrMode(1)
	// XattrU64 selects u64 comparison for extended attributes.
	XattrU64 XattrMode = XattrMode(2)
)

// XattrInput is the active union only for the five xattr opcodes. Name is
// nonempty and NUL-free except for GetXattrs, which accepts no name. Data on
// Operation holds the binary SET value or CMP operand; nil encodes an empty
// value and never removal. Comparison and Mode are required only by
// CompareXattr. U64 mode requires exactly eight little-endian operand bytes.
// GetXattr/GetXattrs require a positive local MaxOutputBytes budget. It is not
// transmitted and does not request server truncation or pagination.
type XattrInput struct {
	Name           string
	Comparison     XattrComparison
	Mode           XattrMode
	MaxOutputBytes uint32
}

func xattrWireInput(input XattrInput) osdproto.XattrInput {
	result := osdproto.XattrInput{Name: input.Name, ComparisonOp: uint8(input.Comparison), ComparisonMode: uint8(input.Mode), MaxOutputBytes: input.MaxOutputBytes}
	return result
}
