package codec_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestKnownControlMessageCompat(t *testing.T) {
	configure := message.Message{Type: ceph.MgrConfigureMessage, Version: 4, CompatVersion: 2, Front: make([]byte, 13)}
	if _, err := mgr.DecodeMgrConfigure(configure, 0); err != nil {
		t.Fatal("configure 4/2", err)
	}
	// MOSDMap keeps its fixed 4/3 header even within the client compat bound.
	m := message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 2, Front: make([]byte, 36)}
	m.Front[0] = 1
	if _, err := maps.DecodeOSDMessage(m, 0); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("map 4/2", err)
	}
}

type checkHeader func(message.Message, uint32) error

func checkDecode[T any](decode func(message.Message, uint32) (T, error)) checkHeader {
	return func(m message.Message, n uint32) error { _, err := decode(m, n); return err }
}

// Check the client admission rule with a complete minimum front for each
// message. Only the messages with an explicit compat can grow.
func TestClientMessageHeaders(t *testing.T) {
	var service wire.Encoder
	service.Struct(1, 1, make([]byte, 16))
	osdMap := make([]byte, 36)
	osdMap[0] = 1
	poolStats := func(m message.Message, n uint32) error {
		_, err := mon.DecodeGetPoolStatsReply(m, cephmon.MonGetPoolStats{}, n)
		return err
	}
	closeEcho := func(m message.Message, n uint32) error { _, _, err := mgr.DecodeMgrClose(m, n); return err }
	for _, tc := range []struct {
		name                 string
		typ, version, compat uint16
		extends              bool
		front                []byte
		decode               checkHeader
	}{
		{"statfs", ceph.StatfsReplyMessage, 1, 1, false, make([]byte, 56), checkDecode(mon.DecodeStatfsReply)},
		{"pool-op", ceph.PoolOpReplyMessage, 1, 1, false, make([]byte, 43), checkDecode(mon.DecodePoolOpReply)},
		{"version1", ceph.MonGetVersionReplyMessage, 1, 1, false, make([]byte, 16), checkDecode(mon.DecodeMonGetVersionReply)},
		{"version2", ceph.MonGetVersionReplyMessage, 2, 2, false, make([]byte, 24), checkDecode(mon.DecodeMonGetVersionReply)},
		{"ping", ceph.PingMessage, 1, 0, false, make([]byte, 4), checkDecode(mon.PingReply)},
		{"pool-stats", ceph.GetPoolStatsReplyMessage, 2, 1, true, make([]byte, 39), poolStats},
		{"config", ceph.ConfigMessage, 1, 1, true, make([]byte, 4), checkDecode(mon.DecodeConfig)},
		{"log", ceph.LogMessage, 1, 1, false, make([]byte, 38), checkDecode(mon.DecodeLog)},
		{"digest", ceph.MgrDigestMessage, 1, 1, false, make([]byte, 8), checkDecode(mgr.DecodeDigest)},
		{"configure", ceph.MgrConfigureMessage, 4, 1, true, make([]byte, 13), checkDecode(mgr.DecodeMgrConfigure)},
		{"close", ceph.MgrCloseMessage, 1, 1, true, make([]byte, 8), closeEcho},
		{"service", ceph.ServiceMapMessage, 1, 1, false, service.Data, checkDecode(mgr.DecodeServiceMap)},
		{"mon-command", ceph.MonCommandReplyMessage, 1, 1, false, make([]byte, 30), checkDecode(command.CommandReply)},
		{"mgr-command", ceph.MgrCommandReplyMessage, 1, 1, false, make([]byte, 8), checkDecode(command.CommandReply)},
		{"tell", ceph.TellCommandReplyMessage, 1, 1, false, make([]byte, 8), checkDecode(command.TargetReply)},
		{"osd-map", ceph.OSDMapMessage, 4, 3, true, osdMap, checkDecode(maps.DecodeOSDMessage)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := message.Message{Type: tc.typ, Version: tc.version, CompatVersion: tc.compat, Front: tc.front}
			n := uint32(m.FrameSize())
			if err := tc.decode(m, n); err != nil {
				t.Fatal("current", err)
			}
			if err := tc.decode(m, n-1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("frame limit", err)
			}
			if tc.typ == ceph.LogMessage || tc.typ == ceph.ServiceMapMessage {
				for _, bad := range []message.Message{{Middle: []byte{1}}, {Data: []byte{1}}} {
					bad.Type, bad.Version, bad.CompatVersion, bad.Front = m.Type, m.Version, m.CompatVersion, m.Front
					if err := tc.decode(bad, 0); !errors.Is(err, message.ErrFrame) {
						t.Fatal("segment", err)
					}
				}
			}
			m.Version++
			if !tc.extends {
				if err := tc.decode(m, 0); !errors.Is(err, wire.ErrVersion) {
					t.Fatal("undeclared compat", err)
				}
			} else {
				m.Front = append(bytes.Clone(tc.front), 0xcc)
				if err := tc.decode(m, 0); err != nil {
					t.Fatal("extension", err)
				}
				m.Front = tc.front[:len(tc.front)-1]
				if err := tc.decode(m, 0); err == nil || errors.Is(err, wire.ErrVersion) {
					t.Fatal("truncated", err)
				}
			}
			m.Front = tc.front
			if tc.typ == ceph.MonGetVersionReplyMessage {
				m.Version = 3
			}
			m.CompatVersion = m.Version
			if err := tc.decode(m, 0); !errors.Is(err, wire.ErrVersion) {
				t.Fatal("incompatible", err)
			}
		})
	}
}
