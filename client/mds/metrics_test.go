package mds

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

func TestExplicitClientMetrics(t *testing.T) {
	batch := cephmds.ClientMetrics{Updates: []cephmds.ClientMetric{{Type: 0, Version: 1, Compat: 1, Payload: make([]byte, 24)}}}
	_, _, base, _, baseCtx := cephfsOpen(t)
	if err := base.SendMetrics(baseCtx, batch); err == nil {
		t.Fatal("default session sent metrics")
	}
	c, peers, ctx := cephfsTestClient(t)
	m, err := Open(ctx, c, Target{FilesystemID: 7, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	p := <-peers
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour, EnableMetrics: true})
	open, err := mdsproto.DecodeClientSession(p.next(t), 0)
	if err != nil || !FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureMetricCollect) || !bytes.Equal(open.MetricFlags, []byte{255, 255, 0, 0, 0, 0, 0, 0}) {
		t.Fatal(open, err)
	}
	answer := func(features, flags []byte) {
		frame, err := mdsproto.EncodeServerSession(cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: features, MetricFlags: flags}, 0)
		if err != nil {
			t.Fatal(err)
		}
		p.send(t, frame)
	}
	answer(CephFSClientFeatures(), open.MetricFlags)
	got := <-pending
	if got.err != nil {
		t.Fatal(got.err)
	}
	s := got.session
	mdsSessionNext(t, p, cephmds.SessionRequestRenewCaps)
	if err := s.SendMetrics(ctx, batch); !errors.Is(err, ErrRequestFeatures) {
		t.Fatal("unadvertised feature", err)
	}
	answer(open.SupportedFeatures, nil)
	if _, err := s.Next(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.SendMetrics(ctx, batch); err == nil {
		t.Fatal("missing metric spec accepted")
	}
	answer(open.SupportedFeatures, open.MetricFlags)
	if _, err := s.Next(ctx); err != nil {
		t.Fatal(err)
	}
	batch.Updates[0].Payload[0] = 42
	if err := s.SendMetrics(ctx, batch); err != nil {
		t.Fatal(err)
	}
	batch.Updates[0].Payload[0] = 43
	if msg := p.next(t); msg.Type != ceph.ClientMetricsMessage || msg.Priority != 195 || len(msg.Front) != 38 || msg.Front[14] != 42 {
		t.Fatal(msg)
	}
	p.send(t, mdsSessionV7(cephmds.SessionClose, 0, nil, 0, false))
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.SendMetrics(ctx, batch); !errors.Is(err, ErrSessionClosed) {
		t.Fatal(err)
	}
}
