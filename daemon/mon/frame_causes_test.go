package mon

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMONDecoderFrameCauses(t *testing.T) {
	for _, tc := range []struct {
		typ, version, compat uint16
		versionErr           error
	}{
		{ceph.LogMessage, 1, 1, ceph.ErrMonMessageVersion},
		{ceph.PingMessage, 1, 1, ceph.ErrMonMessageVersion},
		{ceph.MonPingMessage, 1, 1, ceph.ErrMonMessageVersion},
		{ceph.MgrBeaconMessage, 11, 8, ceph.ErrMonMessageVersion},
		{ceph.OSDMarkMeDownMessage, 4, 3, ceph.ErrMonMessageVersion},
		{ceph.MDSBeaconMessage, 8, 6, wire.ErrVersion},
		{ceph.RemoveSnapsMessage, 1, 1, wire.ErrVersion},
	} {
		m := message.Message{Type: tc.typ, Version: 99, CompatVersion: 99}
		if _, err := decodeMessage(m, 0); !errors.Is(err, message.ErrFrame) || !errors.Is(err, tc.versionErr) {
			t.Errorf("type %d version: %v", tc.typ, err)
		}
		m.Version, m.CompatVersion, m.Front = tc.version, tc.compat, make([]byte, 100)
		if _, err := decodeMessage(m, 50); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrLimit) {
			t.Errorf("type %d limit: %v", tc.typ, err)
		}
	}
}
