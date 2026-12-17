package clienttest

import (
	"encoding/base64"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"testing"
	"time"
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
	m := command.CommandMessage(false, [16]byte{}, []string{`{"prefix":"unblock","name":"deny drop switch"}`}, nil)
	if ControlScript(m) != Reply {
		t.Fatal("incidental text selected an action")
	}
}
func TestUnsupportedPeerOptions(t *testing.T) {
	for _, cfg := range []Peer{{Role: 4, Name: "test"}, {Role: 16, Mode: 3}, {Role: 1, CephFS: true}} {
		if _, _, err := Authenticate(nil, cfg); err == nil {
			t.Fatal("ignored options")
		}
	}
}
