package main

import (
	"net/netip"
	"testing"
)

func TestChooseMgrVIPTakesAFreeHighHostAddress(t *testing.T) {
	vip, err := chooseMgrVIP(netip.MustParsePrefix("172.20.0.0/16"), []netip.Addr{netip.MustParseAddr("172.20.0.2")})
	if err != nil || vip != netip.MustParseAddr("172.20.255.253") {
		t.Fatal(vip, err)
	}
	if vip, err = chooseMgrVIP(netip.MustParsePrefix("10.1.2.0/24"), nil); err != nil || vip != netip.MustParseAddr("10.1.2.253") {
		t.Fatal(vip, err)
	}
	if _, err = chooseMgrVIP(netip.MustParsePrefix("10.1.2.0/24"), []netip.Addr{netip.MustParseAddr("10.1.2.253")}); err == nil {
		t.Error("chose an allocated address")
	}
	for _, refused := range []string{"10.1.2.0/25", "fd00::/64"} {
		if _, err = chooseMgrVIP(netip.MustParsePrefix(refused), nil); err == nil {
			t.Error("chose from", refused)
		}
	}
}

func TestMgrVIPAddressesReadIPOutput(t *testing.T) {
	out := "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever\n" +
		"58: eth0    inet 172.20.0.4/16 brd 172.20.255.255 scope global eth0\\       valid_lft forever preferred_lft forever\n" +
		"58: eth0    inet 172.20.255.253/32 scope global eth0\\       valid_lft forever preferred_lft forever\n"
	got := parseMgrVIPAddresses(out)
	if len(got) != 3 || got[1].iface != "eth0" || got[1].addr != netip.MustParsePrefix("172.20.0.4/16") || got[2].addr.Addr() != netip.MustParseAddr("172.20.255.253") {
		t.Fatalf("%+v", got)
	}
}

func TestMgrVIPProcessesKeepOnlyTheProcessSockets(t *testing.T) {
	vip := netip.MustParseAddrPort("172.20.255.253:6900")
	// 172.20.255.253 is FDFF14AC in host order, 6900 is 1AF4; 172.20.0.5 is
	// 050014AC.
	out := "pid 12 3456\n" +
		"fd 12 socket:[100]\n" +
		"fd 12 socket:[101]\n" +
		"fd 12 pipe:[7]\n" +
		"tcp 12   sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n" +
		"tcp 12    0: FDFF14AC:1AF4 00000000:0000 0A 00000000:00000000 00:00000000 00000000   167        0 100 1 0 100 0 0 10 0\n" +
		"tcp 12    1: FDFF14AC:1AF4 050014AC:9C40 01 00000000:00000000 00:00000000 00000000   167        0 101 1 0 20 4 30 10 -1\n" +
		"tcp 12    2: FDFF14AC:1AF4 050014AC:9C41 01 00000000:00000000 00:00000000 00000000   167        0 999 1 0 20 4 30 10 -1\n"
	got, err := parseMgrVIPProcesses("mgr.b", "c1", out, vip)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].PID != 12 || len(got[0].Listening) != 1 || got[0].Listening[0] != vip.String() {
		t.Fatalf("%+v", got)
	}
	if len(got[0].Established) != 1 || got[0].Established[0] != (mgrVIPSocket{vip.String(), "172.20.0.5:40000"}) {
		t.Fatalf("a socket without the process's descriptor was kept or the owned one lost: %+v", got[0].Established)
	}
	if _, err := parseMgrVIPTCPAddr("FDFF14AC"); err == nil {
		t.Error("accepted an endpoint without a port")
	}
}

func TestMgrVIPClientLogKeepsTheMgrClientLines(t *testing.T) {
	log := "2026-11-30T01:00:00.000+0000 7f 0 ceph version 20.2.4 (x) tentacle (stable), process ceph-osd, pid 7\n" +
		"2026-11-30T01:00:01.100+0000 7f  4 mgrc handle_mgr_map Got map version 12\n" +
		"2026-11-30T01:00:01.100+0000 7f  4 mgrc handle_mgr_map Active mgr is now [v2:172.20.255.253:6900/22]\n" +
		"2026-11-30T01:00:01.101+0000 7f  4 mgrc reconnect Starting new session with [v2:172.20.255.253:6900/22]\n" +
		"2026-11-30T01:00:02.000+0000 7f  4 mgrc ms_handle_reset con 0x55\n" +
		"2026-11-30T01:00:02.000+0000 7f  1 -- something else\n"
	got, err := parseMgrVIPClientLog([]byte(log))
	if err != nil {
		t.Fatal(err)
	}
	kinds := ""
	for _, l := range got {
		kinds += l.Kind + " "
		if l.Process != 1 {
			t.Error("process generation", l)
		}
	}
	if kinds != "map active session reset " || got[0].Text != "12" || got[1].Text != "[v2:172.20.255.253:6900/22]" {
		t.Fatalf("%q %+v", kinds, got)
	}
}

func TestMgrVIPPublicAddrEntriesSelectMgrSections(t *testing.T) {
	got, err := mgrVIPPublicAddrEntries([]byte(`[{"section":"mgr.b","name":"public_addr","value":"v2:172.20.255.253:6900/0"},{"section":"osd.0","name":"public_addr","value":"x"},{"section":"mgr","name":"debug_ms","value":"5/5"},{"section":"mgr","name":"public_addr","value":"y"}]`))
	if err != nil || len(got) != 2 || got[0].Section != "mgr.b" || got[1].Section != "mgr" {
		t.Fatal(got, err)
	}
}
