package main

import (
	"errors"
	"strings"
	"testing"
)

func TestScanMapLog(t *testing.T) {
	const (
		stamp    = "2026-12-27T05:53:20.849+0000 "
		osd, mon = stamp + "7f01 ", stamp + "7f02 "
		line     = osd + " 1 -- [v2:192.0.2.1:6802/7] <== osd.3 v2:192.0.2.2:6800/9 5 ==== osd_map(9..10 src has 1..10) ==== 900+0+0 (crc 0 0 0) 0x1 con 0x2\n"
		applied  = osd + " 3 osd.0 8 handle_osd_map epochs [9,10], i have 8, src has [1,10]\n"
		late     = osd + " 3 osd.0 10 handle_osd_map epochs [9,10], i have 10, src has [1,10]\n"
	)
	fromMON := strings.NewReplacer(osd, mon, "osd.3", "mon.0")
	for name, tc := range map[string]struct {
		log                     string
		received, applied, late int
	}{
		"applied":                {line + applied, 1, 1, 0},
		"debug prefix":           {"debug " + line + "debug " + applied, 1, 1, 0},
		"not handled":            {applied + line, 1, 0, 0},
		"another OSD":            {strings.Replace(line, "osd.3", "osd.30", 1) + applied, 0, 0, 0},
		"older than the range":   {line + strings.Replace(applied, "have 8", "have 7", 1), 1, 0, 0},
		"part of the range":      {line + strings.Replace(late, "have 10", "have 9", 1), 1, 0, 1},
		"MON first":              {fromMON.Replace(line+applied) + line + late, 1, 0, 1},
		"MON last":               {line + applied + fromMON.Replace(line+late), 1, 1, 0},
		"MON between, too late":  {line + fromMON.Replace(line+applied) + late, 1, 0, 1},
		"MON between, in time":   {line + fromMON.Replace(line) + applied + fromMON.Replace(late), 1, 1, 0},
		"only the MON delivered": {fromMON.Replace(line + applied), 0, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			var c mapLogCounts
			if err := scanMapLog(strings.NewReader(tc.log), 3, 9, 10, 4096, &c); err != nil || c.Received != tc.received || c.Applied != tc.applied || c.Late != tc.late {
				t.Fatal(c, err)
			}
		})
	}
	if err := scanMapLog(strings.NewReader(line), 3, 9, 10, 4, &mapLogCounts{}); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal(err)
	}
}

// TestScanMapLogLostRace reads the order of a run in which the MON delivered
// the new map one millisecond before the other OSD did.
func TestScanMapLogLostRace(t *testing.T) {
	const log = `2026-12-27T05:53:20.848+0000 7f02  1 -- [v2:192.0.2.1:6800/7] <== mon.0 v2:192.0.2.3:3300/0 9 ==== osd_map(22..23 src has 5..23) ==== 900+0+0 (crc 0 0 0) 0x3 con 0x4
2026-12-27T05:53:20.848+0000 7f02  3 osd.0 22 handle_osd_map epochs [22,23], i have 22, src has [5,23]
2026-12-27T05:53:20.849+0000 7f01  1 -- [v2:192.0.2.1:6802/7] <== osd.1 v2:192.0.2.2:6800/9 5 ==== osd_map(23..23 src has 5..23) ==== 900+0+0 (crc 0 0 0) 0x1 con 0x2
2026-12-27T05:53:20.849+0000 7f01  3 osd.0 23 handle_osd_map epochs [23,23], i have 23, src has [5,23]
`
	var c mapLogCounts
	if err := scanMapLog(strings.NewReader(log), 1, 23, 23, 4096, &c); err != nil || c.Received != 1 || c.Applied != 0 || c.Late != 1 {
		t.Fatal(c, err)
	}
}
