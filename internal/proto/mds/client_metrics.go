package mds

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964 (LGPL-2.1).
// Wire facts determined from messages/MClientMetrics.h,
// include/cephfs/metrics/Types.h and mds/cephfs_features.h.

// WithMetrics returns a private profile with METRIC_COLLECT enabled.
func WithMetrics(base []byte) []byte {
	features := bytes.Clone(base)
	const bit = ceph.CephFSFeatureMetricCollect
	features[bit/8] |= 1 << (bit % 8)
	return features
}

// EncodeClientMetrics copies one bounded batch of distinct advertised
// updates into a v1 MClientMetrics. The caller supplies the MDS metric flags.
func EncodeClientMetrics(batch cephmds.ClientMetrics, flags []byte) (message.Message, error) {
	if len(batch.Updates) == 0 || len(batch.Updates) > len(clientMetricVersions) {
		return message.Message{}, messenger.ErrLimitExceeded
	}
	var e wire.Encoder
	e.U32(uint32(len(batch.Updates)))
	var seen uint32
	for _, u := range batch.Updates {
		version, ok := clientMetricVersions[u.Type]
		if !ok || version != [2]uint8{u.Version, u.Compat} || !FeatureBitsetHas(flags, uint(u.Type)) || seen&(1<<u.Type) != 0 {
			return message.Message{}, errors.New("ceph: unsupported, unadvertised or duplicate client metric")
		}
		seen |= 1 << u.Type
		size := 16
		switch u.Type {
		case 0, 4:
			size = 24
		case 1, 2, 3:
			size = 32
		}
		if len(u.Payload) != size {
			return message.Message{}, errors.New("ceph: invalid client metric size")
		}
		if size == 32 && (binary.LittleEndian.Uint32(u.Payload[4:]) >= 1e9 || binary.LittleEndian.Uint32(u.Payload[12:]) >= 1e9) {
			return message.Message{}, errors.New("ceph: invalid metric nanoseconds")
		}
		e.U32(u.Type)
		e.Struct(u.Version, u.Compat, u.Payload)
	}
	return message.Message{Type: ceph.ClientMetricsMessage, Version: 1, CompatVersion: 1, Priority: 195, Front: e.Data}, nil
}
