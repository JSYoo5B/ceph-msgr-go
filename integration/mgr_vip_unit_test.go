package integration_test

import (
	"testing"
	"time"
)

func TestVIPSocketJoinNeedsBothEndsOfOneConnection(t *testing.T) {
	vip := "10.9.255.253:6900"
	receipt := func(listen bool, accepted string) vipReceipt {
		mgr := vipProcess{Daemon: "mgr.b", PID: 7, Established: []vipSocket{{vip, accepted}}}
		if listen {
			mgr.Listening = []string{vip}
		}
		return vipReceipt{Processes: []vipProcess{mgr, {Daemon: "osd.0", PID: 9, Established: []vipSocket{{"10.9.0.5:40000", vip}}}}}
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40000"), "b", vip); err != nil {
		t.Fatal(err)
	}
	if _, err := joinVIPSockets(receipt(false, "10.9.0.5:40000"), "b", vip); err == nil {
		t.Error("joined without a listener of the MGR process")
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40001"), "b", vip); err == nil {
		t.Error("joined an OSD socket the MGR process does not hold")
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40000"), "a", vip); err == nil {
		t.Error("attributed the connection to the other MGR")
	}
}

func TestVIPTriggerOrdersMapAndReset(t *testing.T) {
	since := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	line := func(sec int, kind, text string) vipClientLine {
		return vipClientLine{Time: since.Add(time.Duration(sec) * time.Second).Format("2006-01-02T15:04:05.000000-0700"), Kind: kind, Text: text}
	}
	endpoint := "10.9.255.253:6900/22"
	if got, _ := vipTrigger([]vipClientLine{line(1, "map", "12"), line(1, "active", "[v2:"+endpoint+"]"), line(1, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "map" {
		t.Error("map before the session:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(1, "active", "[v2:10.9.255.253:6900/11]"), line(2, "reset", "0x1"), line(2, "retry_wait", "x"), line(3, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "reset" {
		t.Error("reset before the session:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(-1, "active", "[v2:"+endpoint+"]"), line(1, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "undetermined" {
		t.Error("a map before since counted:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(1, "session", "[v2:10.9.255.253:6900/11]")}, since, endpoint); got != "no session" {
		t.Error("a session with another nonce counted:", got)
	}
}
