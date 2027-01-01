package mds

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	mdsclient "github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The format follows delivered messages within a generation, independently
// of a reconnect selector and of the MON release.
//
//spec:unit MDS daemon peer and client sessions
func TestClientFormatsByGeneration(t *testing.T) {
	var s ClientSession
	check := func(gen uint64, session, caps uint16) {
		t.Helper()
		f := s.clientFormats(gen)
		open := cephmds.ClientSession{Op: cephmds.SessionOpen, SupportedFeatures: mdsTestOpenFeatures}
		m, err := f.EncodeClientOutbound(cephmds.ClientOutbound{Session: &open}, policy.MDSClientFeatures, 0)
		if err != nil || m.Version != session || open.Version != 0 {
			t.Fatal("session", m.Version, err)
		}
		m, err = f.EncodeClientOutbound(cephmds.ClientOutbound{Caps: &cephmds.Caps{}}, policy.MDSClientFeatures, 0)
		if err != nil || m.Version != caps {
			t.Fatal("caps", m.Version, err)
		}
	}
	old := message.Message{Type: ceph.ClientSessionMessage, Version: 5}
	s.observeClientFormat(1, old)
	s.observeClientFormat(1, message.Message{Type: ceph.ClientSessionMessage, Version: 1})
	check(1, 5, 11)
	check(2, 7, 12)
	s.observeClientFormat(2, message.Message{Type: ceph.ClientRequestMessage, Version: 6})
	s.observeClientFormat(2, old)
	check(2, 5, 12)
	s.observeClientFormat(3, message.Message{Type: ceph.ClientCapsMessage, Version: 11})
	s.observeClientFormat(1, old)
	check(3, 7, 11)
	s.observeClientFormat(4, message.Message{Type: ceph.ClientRequestMessage, Version: 5})
	check(4, 7, 11)
}

//spec:unit MDS daemon peer and client sessions
func TestClientFormatsRejectBeforeSend(t *testing.T) {
	node, target := startMDSServer(t)
	ctx := daemontest.Bounded(t)
	if _, err := mdsclient.Open(ctx, mdsMessengerClient(t, true), target); err != nil {
		t.Fatal(err)
	}
	s, err := node.messenger.AcceptClient(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.observeClientFormat(1, message.Message{Type: ceph.ClientSessionMessage, Version: 5})
	o := cephmds.ClientOutbound{Caps: &cephmds.Caps{FscryptAuth: []byte{1}}}
	if sent, err := s.Send(ctx, 1, o); sent != nil || !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, cephmds.ErrServerMessageContent) {
		t.Fatal("unsupported caps send", sent, err)
	}
}
