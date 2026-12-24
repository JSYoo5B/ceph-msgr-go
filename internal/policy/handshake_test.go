package policy

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestFreshMDSHandshakeNegativeRankClosesBeforeAuthentication(t *testing.T) {
	client, peer := net.Pipe()
	defer cleanuptest.Close(peer)
	// A nil authenticator is safe here only because invalid rank admission
	// must close before reading, writing or starting authentication.
	tr, err := HandshakeFreshMDS(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
		Instance: nil,
		Auth:     nil,
		Mode:     messenger.SecureMode,
		Limit:    4096,
		Timeout:  time.Second}, -1)
	if tr != nil || err == nil || !strings.Contains(err.Error(), "nonnegative active rank") {
		t.Fatal("negative rank was admitted", err)
	}
	var one [1]byte
	if n, err := peer.Read(one[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatal("invalid rank did not close without traffic", n, err)
	}
}

func TestHandshakeInstanceRequiresAnInstance(t *testing.T) {
	client, server := net.Pipe()
	defer cleanuptest.Close(server)
	if tr, err := HandshakeInstance(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
		Instance: nil,
		Role:     4,
		PeerID:   PeerID(0),
		Auth:     nil,
		Mode:     messenger.SecureMode,
		Limit:    4096,
		Timeout:  time.Second}); err == nil || err.Error() != "ceph messenger: client instance required" || tr != nil {
		t.Fatal("expected missing instance refusal", err)
	}
	if _, err := client.Write([]byte{0}); err == nil {
		t.Fatal("refused handshake left the connection open")
	}
}

func TestDaemonConnectorAddressPolicy(t *testing.T) {
	instance, err := messenger.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []DaemonIdentity{{}, {Unbound: true}, {Unbound: true, Instance: instance, Addresses: []ceph.Address{{Type: 2}}}} {
		id.EntityType = uint8(ceph.EntityTypeMgr)
		id.Supported, id.Required = MgrMgrPeerFeatures, MgrMgrPeerRequiredFeatures
		client, server := net.Pipe()
		defer cleanuptest.Close(server)
		if tr, err := HandshakeDaemon(context.Background(), client, DialOptions{Timeout: time.Second}, id); tr != nil || err == nil || !strings.Contains(err.Error(), "invalid daemon identity") {
			t.Fatal(tr, err)
		}
	}
}
