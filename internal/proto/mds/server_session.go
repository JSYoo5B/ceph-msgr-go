package mds

import (
	"bytes"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MClientSession at an accepting MDS. The class writes ceph_mds_session_head
// and, unless metadata and supported_features are both empty, an extended
// trailer: metadata (std::map, so keys ascend), supported_features and the
// metric spec's metric_flags (feature_bitset_t: a u32 byte length that is a
// multiple of 8, then little-endian 64-bit blocks), then flags. Version 5
// ends here. Version 7 continues with cap_auths
// (MDSCapAuth 1/1 around MDSCapMatch 1/1) and oldest_client_tid. A stock
// client's REQUEST_OPEN carries metadata (5 or 7) and its other operations
// neither (1); a stock MDS's OPEN replies set supported_features, the metric
// spec and cap_auths (7), a REJECT carries an error_string in metadata (7)
// or nothing (1), and RENEWCAPS, RECALL_STATE, STALE, FLUSHMSG, CLOSE and
// FORCE_RO carry neither (1). The operation and every value are the
// consumer's.

// bitsetEmpty is feature_bitset_t::empty: no block has a set bit.
func bitsetEmpty(raw []byte) bool {
	for _, b := range raw {
		if b != 0 {
			return false
		}
	}
	return true
}

// sessionVersion is the header version encode_payload selects for s.
func sessionVersion(s cephmds.ClientSession) uint16 {
	if len(s.Metadata) == 0 && bitsetEmpty(s.SupportedFeatures) {
		return 1
	}
	if s.Version == 5 {
		return 5
	}
	return 7
}

func checkBitset(what string, raw []byte) error {
	if uint32(len(raw)) > MaxClientFeatureBytes || len(raw)%8 != 0 {
		return serverContent("%s is %d bytes, not whole 64-bit blocks within the bound", what, len(raw))
	}
	return nil
}

// checkSession refuses a session message the pinned encoder could not have
// written as it stands, or one whose selected header version would drop a
// set field.
func checkSession(s cephmds.ClientSession) error {
	version := sessionVersion(s)
	if s.Version != 0 && s.Version != version {
		return serverVersion("MClientSession content selects header version %d, not %d", version, s.Version)
	}
	if version == 1 {
		if len(s.SupportedFeatures) != 0 || len(s.MetricFlags) != 0 || s.Flags != 0 || len(s.CapAuths) != 0 ||
			s.OldestClientTID != 0 && s.OldestClientTID != NoOldestClientTID {
			return serverContent("MClientSession header version 1 would drop its v7 fields")
		}
		return nil
	}
	if version == 5 && (len(s.CapAuths) != 0 || s.OldestClientTID != 0 && s.OldestClientTID != NoOldestClientTID) {
		return serverContent("MClientSession 5 cannot carry cap auths or oldest client TID")
	}
	if uint32(len(s.Metadata)) > MaxSessionMetadata || uint32(len(s.CapAuths)) > MaxSessionCapAuths {
		return serverContent("%d metadata entries, %d cap auths", len(s.Metadata), len(s.CapAuths))
	}
	if err := checkBitset("supported_features", s.SupportedFeatures); err != nil {
		return err
	}
	if err := checkBitset("metric_flags", s.MetricFlags); err != nil {
		return err
	}
	for _, auth := range s.CapAuths {
		if uint32(len(auth.GIDs)) > MaxSessionCapGIDs {
			return serverContent("%d cap auth GIDs", len(auth.GIDs))
		}
	}
	return nil
}

// sessionFrontSize is the length of encodeSessionFront(s), counted without
// building it: every variable field of the trailer with its prefixes.
func sessionFrontSize(s cephmds.ClientSession) uint64 {
	size := uint64(28) // op, seq, stamp, max_caps, max_leases
	if sessionVersion(s) == 1 {
		return size
	}
	size += 4
	for k, v := range s.Metadata {
		size += 8 + uint64(len(k)) + uint64(len(v))
	}
	size += 4 + uint64(len(s.SupportedFeatures))
	size += 6 + 4 + uint64(len(s.MetricFlags)) // metric spec struct
	size += 4                                  // flags
	if s.Version == 5 {
		return size
	}
	size += 4 // cap_auths count
	for _, auth := range s.CapAuths {
		// MDSCapAuth struct around the MDSCapMatch struct: uid, gids,
		// path, fs_name, root_squash; then readable and writeable.
		size += 6 + 6 + 8 + 4 + 4*uint64(len(auth.GIDs)) + 4 + uint64(len(auth.Path)) + 4 + uint64(len(auth.FilesystemName)) + 1 + 2
	}
	return size + 8 // oldest_client_tid
}

// encodeSessionFront writes s in the form sessionVersion selects.
func encodeSessionFront(s cephmds.ClientSession) []byte {
	e := wire.Encoder{}
	e.U32(s.Op)
	e.U64(s.Sequence)
	encodeTime(&e, s.Stamp)
	e.U32(s.MaxCaps)
	e.U32(s.MaxLeases)
	if sessionVersion(s) == 1 {
		return e.Data
	}
	codec.EncodeSortedStringMap(&e, s.Metadata)
	e.Bytes(s.SupportedFeatures)
	metric := wire.Encoder{}
	metric.Bytes(s.MetricFlags)
	e.Struct(1, 1, metric.Data)
	e.U32(s.Flags)
	if s.Version == 5 {
		return e.Data
	}
	e.U32(uint32(len(s.CapAuths)))
	for _, auth := range s.CapAuths {
		match := wire.Encoder{}
		match.U64(uint64(auth.UID))
		match.U32(uint32(len(auth.GIDs)))
		for _, gid := range auth.GIDs {
			match.U32(gid)
		}
		match.String(auth.Path)
		match.String(auth.FilesystemName)
		encodeBool(&match, auth.RootSquash)
		body := wire.Encoder{}
		body.Struct(1, 1, match.Data)
		encodeBool(&body, auth.Readable)
		encodeBool(&body, auth.Writeable)
		e.Struct(1, 1, body.Data)
	}
	e.U64(s.OldestClientTID)
	return e.Data
}

// EncodeServerSession builds the MClientSession an MDS sends a client:
// header 1/1 when s has neither metadata nor (non-zero) supported features,
// 5/1 when explicitly selected for extended content, 7/1 otherwise.
// Version 5 refuses cap auths and a non-default oldest TID. s.Version may be 0 or
// must equal the selected version. A version-1 message carries no v7 field,
// so supported or metric features, flags, cap auths or an oldest client TID
// other than 0 or NoOldestClientTID are refused there with
// ErrServerMessageContent rather than dropped (a stock REJECT with the
// blocklisted flag and no error string loses its flag on the wire; build
// such a reject with an error_string or without the flag). Metadata keys are
// written in ascending order; feature and metric bitsets must be whole
// 64-bit blocks. TID 0.
func EncodeServerSession(s cephmds.ClientSession, limit uint32) (message.Message, error) {
	if err := checkSession(s); err != nil {
		return message.Message{}, err
	}
	if err := serverWithin(limit, sessionFrontSize(s)); err != nil {
		return message.Message{}, err
	}
	return serverMessage(message.Message{Type: ceph.ClientSessionMessage, Version: sessionVersion(s), CompatVersion: 1, Front: encodeSessionFront(s)}, limit)
}

// decodeServerSession decodes a client's MClientSession: header 1/1, 5/1 or 7/1,
// the version matching the content as the pinned encoder selects it.
// Metadata keys must ascend and bitsets be whole blocks, so an admitted
// front re-encodes to the same bytes. Version is the header version; a
// version-1 message has OldestClientTID NoOldestClientTID as the native
// default. Empty metadata, bitsets and cap auths are nil.
func decodeServerSession(m message.Message, limit uint32) (cephmds.ClientSession, error) {
	if err := serverEnvelope(m, envelopeSpec{typ: ceph.ClientSessionMessage, limit: limit, middle: false, data: false, versions: [][2]uint16{{1, 1}, {5, 1}, {7, 1}}}); err != nil {
		return cephmds.ClientSession{}, err
	}
	s, err := DecodeClientSession(m, limit)
	if err != nil {
		return cephmds.ClientSession{}, serverDecoded(err)
	}
	if err := checkSession(s); err != nil {
		return cephmds.ClientSession{}, err
	}
	if !bytes.Equal(encodeSessionFront(s), m.Front) {
		return cephmds.ClientSession{}, serverContent("noncanonical MClientSession encoding")
	}
	if len(s.Metadata) == 0 {
		s.Metadata = nil
	}
	if len(s.CapAuths) == 0 {
		s.CapAuths = nil
	}
	s.SupportedFeatures, s.MetricFlags = cloneOrNil(s.SupportedFeatures), cloneOrNil(s.MetricFlags)
	return s, nil
}
