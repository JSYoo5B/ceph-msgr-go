package connect

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestMappedIPv6MonitorSeedsPreserveWireFamily(t *testing.T) {
	for _, tc := range []struct{ seed, endpoint string }{
		{"v2:[::ffff:c000:201]:3300/7", "[::ffff:c000:201]:3300"},
		{"v2:[::ffff:192.0.2.1]:3300/7", "[::ffff:192.0.2.1]:3300"},
	} {
		t.Run(tc.seed, func(t *testing.T) {
			endpoint, address, err := SeedAddress(tc.seed)
			want := netip.MustParseAddrPort("[::ffff:192.0.2.1]:3300")
			if err != nil || endpoint != tc.endpoint || address.Endpoint != want || address.Type != 2 || address.Nonce != 7 || address.FlowInfo != 0 || address.ScopeID != 0 {
				t.Fatal("mapped IPv6 seed lost its wire family", endpoint, address, err)
			}
		})
	}
}

type customConn struct{ net.Conn }

func (customConn) RemoteAddr() net.Addr { return &net.UnixAddr{Name: "[2001:db8::7]:3300"} }

func TestHostnameSeedWithCustomDialer(t *testing.T) {
	c, p := net.Pipe()
	for _, conn := range []net.Conn{c, p} {
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	_, a, err := DialPeer(t.Context(), func(context.Context, string, string) (net.Conn, error) { return customConn{c}, nil }, "mon.example:3300", ceph.Address{Type: 2, Nonce: 9})
	if err != nil || a.Endpoint != netip.MustParseAddrPort("[2001:db8::7]:3300") || a.Nonce != 9 {
		t.Fatal(a, err)
	}
}
