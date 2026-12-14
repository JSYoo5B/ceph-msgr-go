package main

import (
	"encoding/json"
	"os/exec"
	"testing"
)

// TestMonRolePeerInputAddressFamilies runs the worker's own input check:
// the test formats its Go listener as v2:<netip.AddrPort>/<nonce>, which is
// bracketed for IPv6, and both families must pass while every other shape
// stays malformed.
func TestMonRolePeerInputAddressFamilies(t *testing.T) {
	cases := map[string]bool{
		"v2:172.18.0.5:40123/1234567":           true,
		"v2:[fd00:1:2::5]:40123/1234567":        true,
		"v2:[::1]:3300/0":                       true,
		"v2:[2001:db8:0:0:1:0:0:1]:3300/7":      true,
		"v2:172.18.0.5:40123/4294967295":        true,
		"v2:172.18.0.5:40123/4294967296":        false, // nonce wider than 32 bits
		"v2:fd00:1:2::5:40123/1234567":          false, // IPv6 without brackets
		"v2:[172.18.0.5]:40123/1234567":         false, // IPv4 in brackets
		"v2:[::ffff:172.18.0.5]:40123/1234567":  false, // mapped dotted tail
		"v2:[fe80::1%eth0]:40123/1234567":       false, // zone
		"v2:[fd00::g]:40123/1234567":            false,
		"v2:[FD00::5]:40123/1234567":            false, // netip prints lowercase
		"v2:[fd00::5]:0/1234567":                false,
		"v2:[fd00::5]:65536/1234567":            false,
		"v2:[fd00::5]:40123":                    false, // no nonce
		"v1:[fd00::5]:40123/1234567":            false,
		"v2:300.18.0.5:40123/1234567":           false,
		"v2:172.18.0.5:40123/1234567 -m x":      false,
		"[v2:[fd00::5]:40123/1234567]":          false, // the worker adds the vector brackets itself
		"v2:[fd00::5]:40123/1234567\n":          false,
		"v2:[1:2:3:4:5:6:7:8:9]:40123/1234567":  false,
		"v2:[fd00::5]]:40123/1234567":           false,
		"v2:[[fd00::5]:40123/1234567":           false,
		"v2:172.18.0.5:40123/12345678901":       false,
		"v2:[fd00:0000:0000:0000::5]:3300/1234": true, // still one IPv6 address
	}
	inputs := make([]map[string]any, 0, len(cases)+3)
	want := make([]bool, 0, len(cases)+3)
	for address, ok := range cases {
		inputs = append(inputs, map[string]any{"address": address, "id": "peer1", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"})
		want = append(want, ok)
	}
	// The other fields keep their checks.
	for _, bad := range []map[string]any{
		{"address": "v2:[fd00::5]:3300/1", "id": "Peer", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
		{"address": "v2:[fd00::5]:3300/1", "id": "peer1", "key": "short", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
		{"address": []string{"v2:[fd00::5]:3300/1"}, "id": "peer1", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
	} {
		inputs = append(inputs, bad)
		want = append(want, false)
	}
	encoded, err := json.Marshal(inputs)
	if err != nil {
		t.Fatal(err)
	}
	output, err := exec.Command("python3", "-c", monRolePeerInput+`
import json, sys
print(json.dumps([valid_request(r) for r in json.loads(sys.argv[1])]))
`, string(encoded)).CombinedOutput()
	if err != nil {
		t.Fatalf("worker input check: %v: %s", err, output)
	}
	var got []bool
	if err := json.Unmarshal(output, &got); err != nil || len(got) != len(want) {
		t.Fatalf("worker input check output %s: %v", output, err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("input %v: valid=%t, want %t", inputs[i], got[i], want[i])
		}
	}
}
