package mds

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// SendMetrics queues one MClientMetrics on an open rank-zero session with
// EnableMetrics. The caller checks rank activity, measures values and chooses
// the interval. The MDS must advertise METRIC_COLLECT and each update type.
// Supply one to ten distinct updates in Ceph wire order (little endian).
// Types 0 and 4 carry three uint64 values at v1/1. Latencies 1 through 3
// carry two seconds/nanoseconds uint32 pairs followed by two uint64 values
// at v2/1. Types 5 through 9 carry two uint64 values at v1/1.
// The batch is copied before return. ctx bounds local admission only.
// Success means writer admission. The MDS may discard the message without
// applying it and sends no acknowledgement.
func (s *Session) SendMetrics(ctx context.Context, batch cephmds.ClientMetrics) error {
	if err := s.lockRequestAdmission(ctx); err != nil {
		return err
	}
	defer s.unlockRequestAdmission()
	s.mu.Lock()
	state, cause, open := s.state, s.err, s.open
	s.mu.Unlock()
	if state.terminal() {
		return cause
	}
	if state != SessionOpen {
		return ErrSessionNotOpen
	}
	if !s.metrics || s.conn.target.Rank != 0 {
		return errors.New("ceph: client metrics require rank zero and EnableMetrics")
	}
	if !FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureMetricCollect) {
		return ErrRequestFeatures
	}
	msg, err := mdsproto.EncodeClientMetrics(batch, open.MetricFlags)
	if err != nil {
		return err
	}
	return s.sendMessage(ctx, msg)
}
