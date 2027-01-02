package clienttest

import (
	"encoding/base64"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMonitorProofKinds(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		encoded := peertest.EncodedKey(kind, 0x27)
		key, err := cephx.ParseKey(base64.StdEncoding.EncodeToString(encoded))
		if err != nil {
			t.Fatal(err)
		}
		auth, err := cephx.NewClient("client.test", key, 0)
		if err != nil {
			t.Fatal(err)
		}
		local, remote := net.Pipe()
		t.Cleanup(func() { _ = remote.Close() })
		done := make(chan error, 1)
		go func() {

			_, _, err := Authenticate(remote, Peer{Role: 1, Credential: encoded})
			if err != nil {
				_ = remote.Close()
			}
			done <- err
		}()
		tr, err := policy.Handshake(t.Context(), local, policy.DialOptions{Target: ceph.Address{Type: 2}, Role: 1, Mode: messenger.SecureMode, Auth: policy.MonAuth{Client: auth}, Limit: 65536, Timeout: time.Second})
		if err != nil {
			t.Fatalf("kind %d: %v / %v", kind, err, <-done)
		}
		_ = tr.Conn.Close()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
func TestControlScriptUsesExactPrefix(t *testing.T) {
	m := command.MonCommand(ceph.FSID{}, []string{`{"prefix":"unblock","name":"deny drop switch"}`}, nil)
	if ControlScript(m) != Reply {
		t.Fatal("incidental text selected an action")
	}
}
func TestUnsupportedPeerOptions(t *testing.T) {
	for _, cfg := range []Peer{
		{Role: 4, Name: "test"}, {Role: 16, Mode: 3}, {Role: 1, CephFS: true},
		{Role: 1, MonMap: []byte{}}, {Role: 1, InitialMaps: func(func(message.Message) error) error { return nil }},
		{Role: 16, Action: ControlScript}, {Role: 1, Command: func(message.Message) {}}, {Role: 4, Reply: func(*message.Message) {}},
		{Role: 16, Service: func(message.Message, func(message.Message) error) (bool, error) { return false, nil }},
		{Role: 1, Release: 20}, {Role: 1, FSID: ceph.FSID{1}},
	} {
		if _, _, err := Authenticate(nil, cfg); err == nil {
			t.Fatal("ignored options")
		}
	}
}

func TestMonitorAndDaemonRejectIgnoredMaps(t *testing.T) {
	for _, tc := range []struct {
		serve func(net.Conn, Peer) error
		cfg   Peer
		want  string
	}{
		{MDSMonitor, Peer{Role: 1, Release: 16}, "unsupported synthetic MDS monitor release"},
		{MDSMonitor, Peer{Role: 1, MonMap: []byte{1}}, "daemon options"},
		{MDSMonitor, Peer{Role: 1, FSID: ceph.FSID{1}}, "daemon options"},
		{MDSMonitor, Peer{Role: 4}, "requires MON role"},
		{Daemon, Peer{Role: 16, MonMap: []byte{1}}, "MON maps"},
		{Daemon, Peer{Role: 16, Release: 20}, "MON maps"},
		{Daemon, Peer{Role: 16, FSID: ceph.FSID{1}}, "MON maps"},
		{Daemon, Peer{Role: 1, MonMap: []byte{1}, Release: 20}, "conflicting MON map sources"},
		{Daemon, Peer{Role: 1, MonMap: []byte{1}, InitialMaps: func(func(message.Message) error) error { return nil }}, "conflicting MON map sources"},
	} {
		local, remote := net.Pipe()
		_ = local.Close()
		if err := tc.serve(remote, tc.cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("role %d: got %v, want %q", tc.cfg.Role, err, tc.want)
		}
	}
}

func TestReleaseMapEnvelopes(t *testing.T) {
	for _, tc := range []struct{ release, mon, info, mgr byte }{
		{17, 9, 5, 13}, {18, 9, 5, 13}, {19, 10, 6, 14}, {20, 10, 6, 14}, {21, 10, 6, 14},
	} {
		front := wire.NewDecoder(MonMap(tc.release, [16]byte{1}))
		mon := wire.NewDecoder(front.Bytes())
		manager := wire.NewDecoder(Profile(tc.release).Manager(1, 99, 6800))
		if front.Done() != nil || mon.U8() != tc.mon || mon.U8() != 6 || manager.U8() != tc.mgr || manager.U8() != 6 {
			t.Fatal("map header", tc.release)
		}
		data := wire.NewDecoder(mon.Bytes())
		const fsid = 16
		const timestamps = 16
		data.Raw(fsid)
		data.U32()
		data.Raw(timestamps)
		data.Struct(1)
		data.Struct(1)
		if data.U32() != 1 || data.String() != "a" || data.U8() != tc.info || data.U8() != 1 {
			t.Fatal("mon_info header", tc.release)
		}
	}
}
