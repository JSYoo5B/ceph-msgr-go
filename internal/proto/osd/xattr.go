package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Current Tentacle comparison operands are caller-left. STRING compares raw
// bytes; U64 carries an eight-byte little-endian operand. Stored U64 values
// are interpreted by the server as decimal text, never converted here.
// https://github.com/ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/include/rados.h#L503
const (
	XattrCompareEqual        uint8 = 1
	XattrCompareNotEqual     uint8 = 2
	XattrCompareGreater      uint8 = 3
	XattrCompareGreaterEqual uint8 = 4
	XattrCompareLess         uint8 = 5
	XattrCompareLessEqual    uint8 = 6
	XattrCompareString       uint8 = 1
	XattrCompareU64          uint8 = 2
)

// XattrInput is a request union variant; Data holds the SET/CMP operand.
// MaxOutputBytes is a positive local GET/GETALL budget, absent from the wire.
// The OSD cannot be asked to truncate its reply to this local budget.
//
// The union is name_len u32, value_len u32, comparison op u8 and mode u8,
// then zeros; the input is raw name followed by value. The OSD prefixes user
// names with '_', so an empty name would reach OI_ATTR "_", the internal
// object_info attribute, and BlueStore looks names up through c_str(), so an
// embedded NUL would alias another name (src/osd/osd_types.h,
// src/os/bluestore/BlueStore.cc). Both are refused before transmission. A
// user name "_foo" is legitimate and is not stripped. SETXATTRS and
// RESETXATTRS have no PrimaryLogPG handler and stay unsupported. Name and
// value size limits (osd_max_attr_name_len, osd_max_attr_size, the store
// maximum) are server configuration and come back as -ENAMETOOLONG or
// -EFBIG; only the frame bounds the client side.
//
// CMPXATTR compares the caller operand on the left with the stored value:
// true is a positive per-op result 1, false is -ECANCELED. A missing attribute
// compares as empty (STRING) or zero (U64), unlike a missing object. U64
// parsing of the stored decimal text is the server's, including its
// treatment of numeric prefixes and overflow (-EINVAL). Xattr reads after a
// staged SET, RM or DELETE in the same vector are refused because the read
// handlers consult committed attributes. A SET can create a missing head.
type XattrInput struct {
	Name                         string
	ComparisonOp, ComparisonMode uint8
	MaxOutputBytes               uint32
}

// XattrResult preserves the raw reply union. NameLength does not return the
// submitted name. GET can normalize ValueLength to its output length.
type XattrResult struct {
	NameLength, ValueLength      uint32
	ComparisonOp, ComparisonMode uint8
}

func IsXattrOperation(code uint16) bool {
	switch code {
	case ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs, ceph.OSDOpCompareXattr, ceph.OSDOpSetXattr, ceph.OSDOpRemoveXattr:
		return true
	}
	return false
}

func validateXattrOperation(op Operation, limit uint32) (uint64, uint64, error) {
	if op.Offset != 0 || op.Length != 0 || op.Version != 0 {
		return 0, 0, ErrRequest
	}
	if uint64(len(op.Xattr.Name)) > math.MaxUint32 || uint64(len(op.Data)) > math.MaxUint32 {
		return 0, 0, wire.ErrLimit
	}
	inputBytes := uint64(len(op.Xattr.Name)) + uint64(len(op.Data))
	if inputBytes > math.MaxUint32 || inputBytes > uint64(limit) {
		return 0, 0, wire.ErrLimit
	}
	if op.Code != ceph.OSDOpGetXattrs && (op.Xattr.Name == "" || strings.IndexByte(op.Xattr.Name, 0) >= 0) {
		// Empty names alias the server's internal OI_ATTR "_"; BlueStore
		// uses c_str() for attr names and can truncate an embedded NUL.
		// https://github.com/ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/osd/osd_types.h#L5977
		return 0, 0, ErrRequest
	}
	if op.Code != ceph.OSDOpCompareXattr && (op.Xattr.ComparisonOp != 0 || op.Xattr.ComparisonMode != 0) {
		return 0, 0, ErrRequest
	}
	switch op.Code {
	case ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs:
		if len(op.Data) != 0 || op.Code == ceph.OSDOpGetXattrs && op.Xattr.Name != "" || op.Xattr.MaxOutputBytes == 0 {
			return 0, 0, ErrRequest
		}
		if op.Xattr.MaxOutputBytes > limit {
			return 0, 0, wire.ErrLimit
		}
		return FlagRead, inputBytes, nil
	case ceph.OSDOpCompareXattr:
		if op.Xattr.MaxOutputBytes != 0 {
			return 0, 0, ErrRequest
		}
		if (op.Xattr.ComparisonMode != XattrCompareString && op.Xattr.ComparisonMode != XattrCompareU64) || op.Xattr.ComparisonOp < XattrCompareEqual || op.Xattr.ComparisonOp > XattrCompareLessEqual {
			return 0, 0, cephosd.ErrOperation
		}
		if op.Xattr.ComparisonMode == XattrCompareU64 && len(op.Data) != 8 {
			return 0, 0, ErrRequest
		}
		return FlagRead, inputBytes, nil
	case ceph.OSDOpSetXattr:
		if op.Xattr.MaxOutputBytes != 0 {
			return 0, 0, ErrRequest
		}
		return FlagWrite, inputBytes, nil
	case ceph.OSDOpRemoveXattr:
		if len(op.Data) != 0 || op.Xattr.MaxOutputBytes != 0 {
			return 0, 0, ErrRequest
		}
		return FlagWrite, inputBytes, nil
	}
	return 0, 0, cephosd.ErrOperation
}

// ValidateXattrReply compares only the xattr-specific union and output budget.
// The caller additionally validates identity, flags, aggregate/per-op codes,
// completion and payload splitting. success excludes an aborted/unexecuted op.
func ValidateXattrReply(requested Operation, reply OperationResult, success bool) error {
	if !IsXattrOperation(requested.Code) {
		return cephosd.ErrOperation
	}
	if reply.Code != requested.Code || reply.Offset != 0 || reply.Length != 0 || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || reply.Xattr.NameLength != uint32(len(requested.Xattr.Name)) || reply.Xattr.ComparisonOp != requested.Xattr.ComparisonOp || reply.Xattr.ComparisonMode != requested.Xattr.ComparisonMode {
		return errors.New("OSD xattr reply union differs from submitted operation")
	}
	switch requested.Code {
	case ceph.OSDOpGetXattr:
		if reply.PayloadLength > requested.Xattr.MaxOutputBytes || reply.Xattr.ValueLength > requested.Xattr.MaxOutputBytes {
			return wire.ErrLimit
		}
		if success && reply.Xattr.ValueLength != reply.PayloadLength {
			return errors.New("OSD xattr value length differs from successful output")
		}
	case ceph.OSDOpGetXattrs:
		if reply.Xattr.ValueLength != 0 {
			return errors.New("OSD xattr list reply changed its reserved value length")
		}
		if reply.PayloadLength > requested.Xattr.MaxOutputBytes {
			return wire.ErrLimit
		}
		if success && reply.PayloadLength < 4 {
			return errors.New("OSD xattr list lacks its native map count")
		}
	default:
		if reply.Xattr.ValueLength != uint32(len(requested.Data)) || reply.PayloadLength != 0 {
			return errors.New("OSD xattr mutation/comparison reply changed its input or returned data")
		}
	}
	return nil
}

func encodeXattrUnion(e *wire.Encoder, op Operation) {
	e.U32(uint32(len(op.Xattr.Name)))
	e.U32(uint32(len(op.Data)))
	e.U8(op.Xattr.ComparisonOp)
	e.U8(op.Xattr.ComparisonMode)
	e.Raw(make([]byte, 18))
}

func decodeXattrUnion(d *wire.Decoder, code uint16) XattrResult {
	x := XattrResult{NameLength: d.U32(), ValueLength: d.U32(), ComparisonOp: d.U8(), ComparisonMode: d.U8()}
	for _, b := range d.Raw(18) {
		if b != 0 {
			d.Fail(message.ErrFrame)
		}
	}
	if code == ceph.OSDOpCompareXattr {
		if (x.ComparisonMode != XattrCompareString && x.ComparisonMode != XattrCompareU64) || x.ComparisonOp < XattrCompareEqual || x.ComparisonOp > XattrCompareLessEqual {
			d.Fail(cephosd.ErrOperation)
		}
		if x.ComparisonMode == XattrCompareU64 && x.ValueLength != 8 {
			d.Fail(message.ErrFrame)
		}
	} else if x.ComparisonOp != 0 || x.ComparisonMode != 0 {
		d.Fail(message.ErrFrame)
	}
	return x
}

// Each addition is checked before it occurs; totals cannot wrap or allocate
// before their complete front/data/reply budgets have been bounded.
func boundedBytes(limit uint32, parts ...uint64) (uint64, error) {
	var total uint64
	for _, part := range parts {
		if part > uint64(limit)-total {
			return 0, wire.ErrLimit
		}
		total += part
	}
	return total, nil
}
