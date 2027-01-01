package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"net"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

// Use the same interface the host uses to reach the monitor.
func roleHost(t *testing.T, ctx context.Context, base control.Options) (netip.Addr, uint32) {
	t.Helper()
	conn, err := base.DialContext(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach MON", err)
	}
	local, ok := conn.LocalAddr().(*net.TCPAddr)
	cleanuptest.Close(conn)
	if !ok {
		t.Fatal("missing local TCP address")
	}
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	return local.AddrPort().Addr().Unmap(), binary.LittleEndian.Uint32(nonce[:])&0x3fffffff | 1
}

func bindRoleListener(t *testing.T, name string, ip netip.Addr, nonce uint32) (net.Listener, ceph.Address) {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(ip.String(), "0"))
	if err != nil {
		t.Fatal(name, err)
	}
	t.Cleanup(func() { cleanuptest.Close(l) })
	return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(ip, uint16(l.Addr().(*net.TCPAddr).Port))}
}
