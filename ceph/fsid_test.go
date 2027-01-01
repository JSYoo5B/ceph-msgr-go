package ceph

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFSIDTextForm(t *testing.T) {
	const text = "00112233-4455-6677-8899-aabbccddeeff"
	id, err := ParseFSID(text)
	if err != nil || id != (FSID{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}) || id.String() != text {
		t.Fatal(id, err)
	}
	upper := strings.ToUpper(text)
	if got, err := ParseFSID(upper); err != nil || got != id {
		t.Fatal(got, err)
	}
	var parsed FSID
	if err := parsed.UnmarshalText([]byte(upper)); err != nil || parsed != id {
		t.Fatal(parsed, err)
	}
	for _, bad := range []string{"", "00112233445566778899aabbccddeeff", "0011223-34455-6677-8899-aabbccddeeff", "0011223g-4455-6677-8899-aabbccddeeff"} {
		if err := parsed.UnmarshalText([]byte(bad)); err == nil || parsed != id {
			t.Errorf("UnmarshalText(%q): %v %v", bad, parsed, err)
		}
		if _, err := ParseFSID(bad); err == nil {
			t.Errorf("ParseFSID(%q) accepted", bad)
		}
	}
	if _, err := ParseFSID("00000000-0000-0000-0000-000000000000"); err == nil {
		t.Error("ParseFSID accepted the zero FSID")
	}
	data, err := json.Marshal(struct{ FSID FSID }{id})
	if err != nil || string(data) != `{"FSID":"`+text+`"}` {
		t.Fatal(string(data), err)
	}
	var back struct{ FSID FSID }
	if err := json.Unmarshal([]byte(`{"FSID":"00000000-0000-0000-0000-000000000000"}`), &back); err != nil || back.FSID != (FSID{}) {
		t.Fatal(back, err)
	}
}
