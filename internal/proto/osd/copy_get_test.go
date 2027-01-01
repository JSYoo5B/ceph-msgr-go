package osd

import (
	"bytes"
	"encoding/binary"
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

func copyGetOutputs(t testing.TB) map[string][]byte {
	t.Helper()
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
	outputs := map[string][]byte{}
	for _, name := range []string{"complete", "partial", "missing"} {
		data, err := hex.DecodeString(receipt.Fixtures[name].Data)
		if err != nil {
			t.Fatal(err)
		}
		outputs[name] = data
	}
	return outputs
}

//spec:vector OSD daemon outgoing object operations
func TestCopyGetNativeOutput(t *testing.T) {
	for name, data := range copyGetOutputs(t) {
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

func TestCopyGetMapKeys(t *testing.T) {
	data := copyGetOutputs(t)["complete"]
	// Expand both native maps to two entries. A request ID is a 27-byte
	// osd_reqid_t followed by the 8-byte version.
	const (
		bodyLength     = 2
		attributeCount = 6 + 8 + 8
		firstAttribute = attributeCount + 4
		attributeBytes = 2 * (4 + 3) // "key", "val"
		reqBytes       = 27 + 8
		returnBytes    = 4 + 4
	)
	insert := func(at int, entry []byte) {
		data = bytes.Join([][]byte{data[:at], entry, data[at:]}, nil)
	}
	insert(firstAttribute, data[firstAttribute:firstAttribute+attributeBytes])
	binary.LittleEndian.PutUint32(data[attributeCount:], 2)
	const secondKey = firstAttribute + attributeBytes + 4
	data[secondKey] = 'z'
	codes := len(data) - returnBytes - 4
	req := codes - 2*8 - reqBytes // truncate sequence and size precede return codes
	insert(req, data[req:req+reqBytes])
	binary.LittleEndian.PutUint32(data[req-4:], 2)
	data[req+reqBytes-8]++
	codes += reqBytes
	insert(codes+4, data[codes+4:])
	binary.LittleEndian.PutUint32(data[codes:], 2)
	secondIndex := codes + 4 + returnBytes
	binary.LittleEndian.PutUint32(data[secondIndex:], 1)
	binary.LittleEndian.PutUint32(data[bodyLength:], uint32(len(data)-6))
	if _, err := DecodeCopyData(data); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func([]byte){
		"duplicate attribute":   func(b []byte) { b[secondKey] = 'k' },
		"duplicate return code": func(b []byte) { b[secondIndex] = 0 },
		"unknown request":       func(b []byte) { b[secondIndex] = 2 },
	} {
		bad := bytes.Clone(data)
		edit(bad)
		if _, err := DecodeCopyData(bad); !errors.Is(err, ErrRequest) {
			t.Fatal(name, err)
		}
	}
}
