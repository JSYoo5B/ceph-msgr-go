package main

import (
	"errors"
	"strings"
	"testing"
)

func TestScanMapLog(t *testing.T) {
	const line = "<== osd.3 peer osd_map(9..10 src has 1..10)\n"
	const applied = "handle_osd_map epochs [9,10], i have 8, src has [1,10]\n"
	for _, tc := range []struct {
		log               string
		received, applied int
	}{
		{line + applied, 1, 1}, {applied + line, 1, 0}, {line + strings.Replace(line, "osd.3", "osd.4", 1) + applied, 1, 0},
		{strings.Replace(line, "osd.3", "osd.30", 1) + applied, 0, 0}, {line + strings.Replace(applied, "have 8", "have 10", 1), 1, 0},
	} {
		var c mapLogCounts
		if err := scanMapLog(strings.NewReader(tc.log), 3, 9, 10, 4096, &c); err != nil || c.Received != tc.received || c.Applied != tc.applied {
			t.Fatal(tc, c, err)
		}
	}
	if err := scanMapLog(strings.NewReader(line), 3, 9, 10, 4, &mapLogCounts{}); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal(err)
	}
}
