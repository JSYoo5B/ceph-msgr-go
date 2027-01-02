package integration_test

import (
	"testing"
	"time"
)

func TestColdBootstrapDialAttributionIncludesLaterManager(t *testing.T) {
	var d coldBootstrapDials
	mon, mgr := []string{"127.0.0.1:3300"}, []string{"127.0.0.2:6800"}
	d.record(mon[0])
	if got := d.counts(mon, nil); got.MON != 1 || got.MGR != 0 || got.Unclassified != 0 {
		t.Fatal(got)
	}
	d.record(mgr[0])
	if got := d.counts(mon, nil); got.Unclassified != 1 || got.Total != 2 {
		t.Fatal("later endpoint was discarded", got)
	}
	if got := d.counts(mon, mgr); got.MGR != 1 || got.MON != 1 || got.Unclassified != 0 {
		t.Fatal(got)
	}
	for i := 0; i < 255; i++ {
		d.record(mon[0])
	}
	if got := d.counts(mon, mgr); !got.Overflow || got.Total != 256 {
		t.Fatal("overflow hidden", got)
	}
}

func TestColdBootstrapRequiresAReportPeriod(t *testing.T) {
	if positiveReportPeriod(0) || !positiveReportPeriod(time.Second) {
		t.Fatal("a missing configure must not count as a reporting interval")
	}
}
