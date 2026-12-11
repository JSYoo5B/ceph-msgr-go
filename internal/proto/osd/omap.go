package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"math"
	"sort"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OmapEntry is one OMAPSETVALS key/value pair. Key holds length-aware wire
// bytes. A nil or empty Value stores an existing empty value, never removal.
type OmapEntry struct {
	Key   string
	Value []byte
}

// OmapAssertion is one OMAP_CMP assertion. The stored value is the left
// operand; Comparison is the native EQ=1, GT=3 or LT=5 identifier. The OSD
// answers the other identifiers with -EINVAL, so they are refused locally.
// Success is 0 and a failed assertion -ECANCELED, the first failure in key
// order stopping evaluation; a missing key compares as an empty value, while
// a missing object is -ENOENT. Ordered comparison iterates char bytes and the
// pinned build uses -fsigned-char (ceph/ceph/blob/v20.2.4/src/include/buffer.h,
// src/CMakeLists.txt), so 0x80 sorts below 0x7f; the client never compares values
// itself. Duplicate keys are refused, as the pinned decoder would keep only the
// first, and an empty assertion set checks only that the object exists.
type OmapAssertion struct {
	Key        string
	Value      []byte
	Comparison int32
}

const (
	OmapCompareEqual   int32 = 1
	OmapCompareGreater int32 = 3
	OmapCompareLess    int32 = 5
)

// OmapInput admits one bounded read page, one explicit key set, one header
// read, one comparison set or one OMAP mutation. Strings are length-aware wire bytes, including
// empty, NUL and non-UTF-8 strings. Each opcode admits only its own fields.
// The local output budget does not become a remote byte-limit argument.
//
// For the operations with input the union's extent.length is the encoded
// input length, derived here, not an object range. GETKEYS seeks strictly
// after StartAfter; GETVALS starts at the greater of StartAfter and Prefix and
// returns only keys with that byte prefix. An empty StartAfter is an
// empty-string boundary, so an unfiltered first page skips an empty key. The
// OSD clamps MaxEntries to osd_max_omap_entries_per_request and checks
// osd_max_omap_bytes_per_request before adding each entry, so one entry can
// exceed it; the more byte reports a stop inside the prefix, and
// GETVALSBYKEYS has no more byte and omits missing keys. One page is
// returned; pagination and consistency across pages are the caller's.
//
// Keys and SETVALS entries are sent as sorted copies and duplicates are
// refused. SETVALS and SETHEADER can create a missing head; CLEAR, RMKEYS and
// RMKEYRANGE answer -ENOENT for a missing or whiteout object. CLEAR removes the
// header too, while an empty SETHEADER stores an empty header. RMKEYRANGE
// removes [RangeBegin, RangeEnd); begin after end is refused because a
// reversed range past rocksdb_delete_range_threshold reaches DeleteRange
// unchanged and MemStore's erase is undefined for it (src/os/memstore/
// MemStore.cc). OMAP writes need pool supports_omap (an EC pool answers
// -EOPNOTSUPP). Any OMAP read after an OMAP write or DELETE in the same vector
// is refused: writes are staged while reads consult the backend, and DELETE
// keeps the object's OMAP flag. A read output in a writing vector above
// osd_max_write_op_reply_len makes the vector -EOVERFLOW without commit, yet
// the primary may already report a newer user version and mtime, so keep
// large reads in read-only requests.
type OmapInput struct {
	StartAfter, Prefix string
	MaxEntries         uint64
	Keys               []string
	Entries            []OmapEntry
	Assertions         []OmapAssertion
	Header             []byte
	// RangeBegin is inclusive and RangeEnd exclusive for OMAPRMKEYRANGE.
	RangeBegin, RangeEnd string
	MaxOutputBytes       uint32
}

func IsOmapOperation(code uint16) bool {
	switch code {
	case ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapCompare,
		ceph.OSDOpOmapSetValues, ceph.OSDOpOmapSetHeader, ceph.OSDOpOmapClear, ceph.OSDOpOmapRemoveKeys, ceph.OSDOpOmapRemoveKeyRange:
		return true
	}
	return false
}

func isOmapMutation(code uint16) bool {
	return code == ceph.OSDOpOmapSetValues || code == ceph.OSDOpOmapSetHeader || code == ceph.OSDOpOmapClear || code == ceph.OSDOpOmapRemoveKeys || code == ceph.OSDOpOmapRemoveKeyRange
}

// Mutations and comparisons return no output, so they take no receipt budget.
func omapWithoutOutput(code uint16) bool {
	return isOmapMutation(code) || code == ceph.OSDOpOmapCompare
}

func omapInputEmpty(input OmapInput) bool {
	return input.StartAfter == "" && input.Prefix == "" && input.MaxEntries == 0 && input.Keys == nil && input.Entries == nil && input.Assertions == nil && input.Header == nil && input.RangeBegin == "" && input.RangeEnd == "" && input.MaxOutputBytes == 0
}

// Bound every encoded field before sorting or allocating an encoded buffer.
func omapInputBytes(op Operation, limit uint32) (uint64, error) {
	if op.Offset != 0 || op.Length != 0 || op.Version != 0 || len(op.Data) != 0 || op.Xattr != (XattrInput{}) {
		return 0, ErrRequest
	}
	input := op.Omap
	if omapWithoutOutput(op.Code) {
		if input.MaxOutputBytes != 0 {
			return 0, ErrRequest
		}
	} else {
		// A header can be empty, but a read still needs a positive receipt
		// budget. Pages need count plus more; BYKEYS needs only a count.
		minimum := uint32(5)
		switch op.Code {
		case ceph.OSDOpOmapGetValuesByKeys:
			minimum = 4
		case ceph.OSDOpOmapGetHeader:
			minimum = 1
		}
		if input.MaxOutputBytes < minimum {
			return 0, ErrRequest
		}
		if input.MaxOutputBytes > limit {
			return 0, wire.ErrLimit
		}
	}
	page := op.Code == ceph.OSDOpOmapGetKeys || op.Code == ceph.OSDOpOmapGetValues
	keySet := op.Code == ceph.OSDOpOmapGetValuesByKeys || op.Code == ceph.OSDOpOmapRemoveKeys
	if !page && (input.StartAfter != "" || input.Prefix != "" || input.MaxEntries != 0) || op.Code == ceph.OSDOpOmapGetKeys && input.Prefix != "" ||
		!keySet && input.Keys != nil || op.Code != ceph.OSDOpOmapSetValues && input.Entries != nil || op.Code != ceph.OSDOpOmapSetHeader && input.Header != nil ||
		op.Code != ceph.OSDOpOmapCompare && input.Assertions != nil || op.Code != ceph.OSDOpOmapRemoveKeyRange && (input.RangeBegin != "" || input.RangeEnd != "") {
		return 0, ErrRequest
	}
	switch op.Code {
	case ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues:
		if uint64(len(input.StartAfter)) > math.MaxUint32 || uint64(len(input.Prefix)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		if op.Code == ceph.OSDOpOmapGetKeys {
			return boundedBytes(limit, 12, uint64(len(input.StartAfter)))
		}
		return boundedBytes(limit, 16, uint64(len(input.StartAfter)), uint64(len(input.Prefix)))
	case ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapRemoveKeys:
		if uint64(len(input.Keys)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		total, err := boundedBytes(limit, 4, uint64(len(input.Keys))*4)
		if err != nil {
			return 0, err
		}
		for _, key := range input.Keys {
			if uint64(len(key)) > math.MaxUint32 {
				return 0, wire.ErrLimit
			}
			if total, err = boundedBytes(limit, total, uint64(len(key))); err != nil {
				return 0, err
			}
		}
		return total, nil
	case ceph.OSDOpOmapSetValues:
		if uint64(len(input.Entries)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		total, err := boundedBytes(limit, 4, uint64(len(input.Entries))*8)
		if err != nil {
			return 0, err
		}
		for _, entry := range input.Entries {
			if uint64(len(entry.Key)) > math.MaxUint32 || uint64(len(entry.Value)) > math.MaxUint32 {
				return 0, wire.ErrLimit
			}
			if total, err = boundedBytes(limit, total, uint64(len(entry.Key)), uint64(len(entry.Value))); err != nil {
				return 0, err
			}
		}
		return total, nil
	case ceph.OSDOpOmapCompare:
		if uint64(len(input.Assertions)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		// Each native map entry: key length, value length and int32 operator.
		total, err := boundedBytes(limit, 4, uint64(len(input.Assertions))*12)
		if err != nil {
			return 0, err
		}
		for _, assertion := range input.Assertions {
			if uint64(len(assertion.Key)) > math.MaxUint32 || uint64(len(assertion.Value)) > math.MaxUint32 {
				return 0, wire.ErrLimit
			}
			if total, err = boundedBytes(limit, total, uint64(len(assertion.Key)), uint64(len(assertion.Value))); err != nil {
				return 0, err
			}
		}
		return total, nil
	case ceph.OSDOpOmapSetHeader:
		if uint64(len(input.Header)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		return boundedBytes(limit, uint64(len(input.Header)))
	case ceph.OSDOpOmapRemoveKeyRange:
		if uint64(len(input.RangeBegin)) > math.MaxUint32 || uint64(len(input.RangeEnd)) > math.MaxUint32 {
			return 0, wire.ErrLimit
		}
		return boundedBytes(limit, 8, uint64(len(input.RangeBegin)), uint64(len(input.RangeEnd)))
	case ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapClear:
		return 0, nil
	}
	return 0, cephosd.ErrOperation
}

func canonicalOmapKeys(keys []string) ([]string, error) {
	ordered := append([]string(nil), keys...)
	sort.Strings(ordered)
	for i := 1; i < len(ordered); i++ {
		if ordered[i] == ordered[i-1] {
			return nil, ErrRequest
		}
	}
	return ordered, nil
}

// Native std::map<std::string> order is unsigned byte order, as is Go string
// comparison. Duplicate keys are refused rather than resolved by position.
func canonicalOmapEntries(entries []OmapEntry) ([]OmapEntry, error) {
	ordered := append([]OmapEntry(nil), entries...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Key < ordered[j].Key })
	for i := 1; i < len(ordered); i++ {
		if ordered[i].Key == ordered[i-1].Key {
			return nil, ErrRequest
		}
	}
	return ordered, nil
}

// The native decoder keeps only the first duplicate map key, so duplicates are
// refused. Only identifiers the pinned handler evaluates are admitted.
func canonicalOmapAssertions(assertions []OmapAssertion) ([]OmapAssertion, error) {
	ordered := append([]OmapAssertion(nil), assertions...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Key < ordered[j].Key })
	for i := range ordered {
		if i > 0 && ordered[i].Key == ordered[i-1].Key {
			return nil, ErrRequest
		}
	}
	return ordered, nil
}

func validateOmapOperation(op Operation, limit uint32) (uint64, uint64, error) {
	size, err := omapInputBytes(op, limit)
	if err != nil {
		return 0, 0, err
	}
	switch op.Code {
	case ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapRemoveKeys:
		if _, err := canonicalOmapKeys(op.Omap.Keys); err != nil {
			return 0, 0, err
		}
	case ceph.OSDOpOmapSetValues:
		if _, err := canonicalOmapEntries(op.Omap.Entries); err != nil {
			return 0, 0, err
		}
	case ceph.OSDOpOmapRemoveKeyRange:
		// Small backends iterate [begin, end) and treat a reversed range as
		// empty, but past rocksdb_delete_range_threshold keys the pinned
		// RocksDBStore passes it to DeleteRange unchanged. Refuse it locally.
		if op.Omap.RangeBegin > op.Omap.RangeEnd {
			return 0, 0, ErrRequest
		}
	case ceph.OSDOpOmapCompare:
		for _, assertion := range op.Omap.Assertions {
			switch assertion.Comparison {
			case OmapCompareEqual, OmapCompareGreater, OmapCompareLess:
			default:
				return 0, 0, cephosd.ErrOperation
			}
		}
		if _, err := canonicalOmapAssertions(op.Omap.Assertions); err != nil {
			return 0, 0, err
		}
	}
	if isOmapMutation(op.Code) {
		return FlagWrite, size, nil
	}
	return FlagRead, size, nil
}

// Native Objecter.h 953/992/1062/1065/1359-1394 derives the extent length from
// this encoding; GETHEADER/CLEAR carry no input. Use the correct std::string GETVALS
// overload's start/count/prefix ordering.
func appendOmapInput(data []byte, op Operation) []byte {
	e := wire.Encoder{Data: data}
	switch op.Code {
	case ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapRemoveKeys:
		keys, _ := canonicalOmapKeys(op.Omap.Keys) // already admitted before allocation
		e.U32(uint32(len(keys)))
		for _, key := range keys {
			e.String(key)
		}
	case ceph.OSDOpOmapSetValues:
		entries, _ := canonicalOmapEntries(op.Omap.Entries) // already admitted
		e.U32(uint32(len(entries)))
		for _, entry := range entries {
			e.String(entry.Key)
			e.Bytes(entry.Value)
		}
	case ceph.OSDOpOmapCompare:
		assertions, _ := canonicalOmapAssertions(op.Omap.Assertions) // already admitted
		e.U32(uint32(len(assertions)))
		for _, assertion := range assertions {
			e.String(assertion.Key)
			e.Bytes(assertion.Value)
			e.U32(uint32(assertion.Comparison))
		}
	case ceph.OSDOpOmapSetHeader:
		e.Raw(op.Omap.Header)
	case ceph.OSDOpOmapRemoveKeyRange:
		e.String(op.Omap.RangeBegin)
		e.String(op.Omap.RangeEnd)
	case ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues:
		e.String(op.Omap.StartAfter)
		e.U64(op.Omap.MaxEntries)
		if op.Code == ceph.OSDOpOmapGetValues {
			e.String(op.Omap.Prefix)
		}
	}
	return e.Data
}

// ValidateOmapReply preserves raw output, validating only its bounded wire
// framing and submitted read constraints. A failed/unexecuted op need not have
// a successful collection payload. Identity, signed results and completion are
// independently validated by the session's caller.
func ValidateOmapReply(requested Operation, reply OperationResult, success bool) error {
	if !IsOmapOperation(requested.Code) {
		return cephosd.ErrOperation
	}
	inputBytes, err := omapInputBytes(requested, math.MaxUint32)
	if err != nil {
		return err
	}
	if reply.Code != requested.Code || reply.Offset != 0 || reply.Length != inputBytes || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || reply.Xattr != (XattrResult{}) {
		return errors.New("OSD OMAP reply union differs from submitted operation")
	}
	if omapWithoutOutput(requested.Code) {
		if reply.PayloadLength != 0 || len(reply.Data) != 0 {
			return errors.New("OSD OMAP mutation/comparison reply returned data")
		}
		return nil
	}
	if reply.PayloadLength > requested.Omap.MaxOutputBytes {
		return wire.ErrLimit
	}
	if uint64(len(reply.Data)) != uint64(reply.PayloadLength) {
		return errors.New("OSD OMAP output length differs from reply payload")
	}
	if !success || requested.Code == ceph.OSDOpOmapGetHeader {
		return nil // A header is raw bytes, including an empty buffer.
	}
	minimum, itemMinimum := uint32(5), uint32(4)
	maxCount := requested.Omap.MaxEntries
	var keys []string
	if requested.Code == ceph.OSDOpOmapGetValuesByKeys {
		minimum, itemMinimum = 4, 8
		keys, err = canonicalOmapKeys(requested.Omap.Keys)
		if err != nil {
			return err
		}
		maxCount = uint64(len(keys))
	} else if requested.Code == ceph.OSDOpOmapGetValues {
		itemMinimum = 8
	}
	if reply.PayloadLength < minimum {
		return errors.New("OSD OMAP output lacks required collection framing")
	}
	if budgetCount := uint64(requested.Omap.MaxOutputBytes / itemMinimum); maxCount > budgetCount {
		maxCount = budgetCount
	}
	d := wire.NewDecoderLimit(reply.Data, requested.Omap.MaxOutputBytes)
	count := d.Count(itemMinimum, uint32(maxCount))
	previous := ""
	for i := 0; i < count && d.Err() == nil; i++ {
		key := d.String()
		if i > 0 && key <= previous {
			d.Fail(errors.New("OSD OMAP output keys are not strictly ordered"))
		}
		if requested.Code == ceph.OSDOpOmapGetValuesByKeys {
			index := sort.SearchStrings(keys, key)
			if index == len(keys) || keys[index] != key {
				d.Fail(errors.New("OSD OMAP output contains an unrequested key"))
			}
		} else if key <= requested.Omap.StartAfter || requested.Code == ceph.OSDOpOmapGetValues && !strings.HasPrefix(key, requested.Omap.Prefix) {
			d.Fail(errors.New("OSD OMAP output differs from submitted cursor/prefix"))
		}
		previous = key
		if requested.Code != ceph.OSDOpOmapGetKeys {
			_ = d.Bytes()
		}
	}
	if requested.Code != ceph.OSDOpOmapGetValuesByKeys {
		_ = d.Bool()
	}
	return d.Done()
}

// OmapEntryBound refuses, with wire.ErrLimit, a vector of n operations whose
// OMAP maps cannot fit one frame of limit bytes. Each encoded OMAP entry
// needs at least two length prefixes, each assertion two prefixes and an
// operator, and the whole request data must fit one frame; counts returns
// the entry and assertion counts of operation i. Callers apply it to
// refuse impossible maps, summed across the vector, before copying headers.
func OmapEntryBound(n int, counts func(i int) (entries, assertions int), limit uint32) error {
	var minimum uint64
	for i := range n {
		entries, assertions := counts(i)
		minimum += uint64(entries)*8 + uint64(assertions)*12
		if minimum > uint64(limit) {
			return wire.ErrLimit
		}
	}
	return nil
}
