package session

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

func TestInstanceKeepsItsNonceAndIncreasesItsGlobalSequence(t *testing.T) {
	a, err := NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	if a.Nonce() == 0 {
		t.Fatal("instance nonce is zero")
	}
	nonce, previous := a.Nonce(), a.nextGlobalSeq()
	for range 3 {
		next := a.nextGlobalSeq()
		if next <= previous || a.Nonce() != nonce {
			t.Fatal("instance identity changed", nonce, a.Nonce(), previous, next)
		}
		previous = next
	}
	if (*Instance)(nil).Nonce() != 0 {
		t.Fatal("nil instance reported a nonce")
	}
}

func TestHandshakeInstanceRequiresAnInstance(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	if tr, err := HandshakeInstance(context.Background(), client, msgr.Address{Type: 2}, 4, 0, nil, SecureMode, 4096, time.Second, nil); err == nil || tr != nil {
		t.Fatal("nil instance admitted", err)
	}
	if _, err := client.Write([]byte{0}); err == nil {
		t.Fatal("refused handshake left the connection open")
	}
}
