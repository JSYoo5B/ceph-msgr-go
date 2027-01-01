package osd

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

//spec:unit OSD daemon outgoing object operations
func TestCopyGetInput(t *testing.T) {
	get := Operation{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 4096}}
	in := appendOperationData(nil, []Operation{get})
	if hex.EncodeToString(in) != "01010f0000000000000000000000000000000000000010000000000000" {
		t.Fatalf("%x", in)
	}
	for _, ops := range [][]Operation{
		{{Code: OpCopyGet}}, {get, get}, {get, {Code: ceph.OSDOpAssertVersion, Version: 1}},
		{{Code: ceph.OSDOpRead, Length: 1}, get},
	} {
		if _, _, err := ValidateOperations(ops, 8192); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal(ops, err)
		}
	}
}

//spec:vector OSD daemon outgoing object operations
func TestCopyGetNativeOutput(t *testing.T) {
	raw, err := os.ReadFile("testdata/osd-objecter-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Fixtures map[string]struct {
			Data string `json:"data_hex"`
		}
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"complete", "partial", "missing"} {
		data, err := hex.DecodeString(receipt.Fixtures[name].Data)
		if err != nil {
			t.Fatal(err)
		}
		chunk, err := DecodeCopyData(data)
		if err != nil {
			t.Fatal(name, err)
		}
		if name != "missing" {
			if chunk.Size != 6 || !chunk.Cursor.AttrComplete || string(chunk.Attributes["key"]) != "val" || chunk.Cursor.DataOffset != uint64(len(chunk.Data)) || chunk.Cursor.DataComplete != (name == "complete") || chunk.Cursor.OmapComplete != chunk.Cursor.DataComplete || string(chunk.Data) != map[string]string{"partial": "abc", "complete": "abcdef"}[name] {
				t.Fatal(name, chunk)
			}
		}
		if name != "partial" && (len(chunk.ReqIDs) != 1 || chunk.ReqIDs[0].ReqID.NameNum != 3 || chunk.ReqIDs[0].Version != 13 || len(chunk.ReturnCodes) != 1 || chunk.ReturnCodes[0] != -2) {
			t.Fatal(name, chunk)
		}
		old := bytes.Clone(data)
		old[0] = 7
		for _, bad := range [][]byte{old, data[:len(data)-1], append(bytes.Clone(data), 0)} {
			if got, err := DecodeCopyData(bad); err == nil || !reflect.DeepEqual(got, cephosd.CopyData{}) {
				t.Fatalf("accepted malformed %s", name)
			}
		}
		if name == "missing" {
			input := Request{Operations: []Operation{{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 4096}}}}
			reply := Reply{Result: -2, Operations: []OperationResult{{Code: OpCopyGet, Offset: 4096, Data: data, PayloadLength: uint32(len(data))}}}
			if err := ValidateReply(input, reply, false); err != nil {
				t.Fatal(err)
			}
			reply.Operations[0].Offset++
			if err := ValidateReply(input, reply, false); err == nil {
				t.Fatal("accepted wrong COPY_GET union")
			}
		}
	}
}
