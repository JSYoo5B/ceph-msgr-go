package integration_test

import (
	"net/netip"
	"testing"
)

func TestSplitOSDRoutes(t *testing.T) {
	public := netip.MustParsePrefix("2001:db8:1::5/64")
	cluster := netip.MustParsePrefix("2001:db8:2::5/64")
	front, back := public.Addr().Next(), cluster.Addr().Next()
	if !splitOSDRoutes(public, cluster, public.Addr(), front, back) {
		t.Fatal("distinct routes refused")
	}
	if splitOSDRoutes(public, cluster, public.Addr(), back, front) || splitOSDRoutes(public, cluster, cluster.Addr(), front, back) ||
		splitOSDRoutes(public, netip.MustParsePrefix("2001:db8::5/32"), public.Addr(), front, back) {
		t.Fatal("accepted swapped heartbeats, wrong MON route or overlapping subnets")
	}
}
