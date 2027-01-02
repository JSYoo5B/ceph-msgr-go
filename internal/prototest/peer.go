package prototest

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// PeerLimit bounds one fuzz input including the message header.
const PeerLimit = 1 << 20

// NativeMessages reads the common message fields of the offline producer
// receipts. Some receipts also hold standalone structures without a header.
func NativeMessages(t testing.TB, paths ...string) []message.Message {
	t.Helper()
	var seeds []message.Message
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var receipt struct{ Fixtures map[string]json.RawMessage }
		if err := json.Unmarshal(raw, &receipt); err != nil {
			t.Fatal(path, err)
		}
		before := len(seeds)
		for _, name := range slices.Sorted(maps.Keys(receipt.Fixtures)) {
			raw := receipt.Fixtures[name]
			var v struct {
				Header string `json:"header_hex"`
				Front  string `json:"front_hex"`
				Middle string `json:"middle_hex"`
				Data   string `json:"data_hex"`
			}
			if len(raw) == 0 || raw[0] != '{' {
				continue
			}
			if err := json.Unmarshal(raw, &v); err != nil {
				t.Fatal(name, err)
			}
			if v.Header == "" {
				continue
			}
			m, err := message.Decode([][]byte{Hex(t, v.Header), Hex(t, v.Front), Hex(t, v.Middle), Hex(t, v.Data)})
			if err != nil {
				t.Fatal(path, name, err)
			}
			seeds = append(seeds, m)
		}
		if len(seeds) == before {
			t.Fatal("no message seeds in", path)
		}
	}
	return seeds
}

// FuzzMessages lets Go mutate the header independently of each segment.
func FuzzMessages(f *testing.F, seeds []message.Message, check func(*testing.T, message.Message)) {
	for _, m := range seeds {
		f.Add(m.Type, m.Version, m.CompatVersion, m.Transaction, m.Front, m.Middle, m.Data)
	}
	f.Fuzz(func(t *testing.T, typ, version, compat uint16, tid uint64, front, middle, data []byte) {
		m := message.Message{Type: typ, Version: version, CompatVersion: compat, Transaction: tid, Front: front, Middle: middle, Data: data}
		if m.FrameSize() <= PeerLimit {
			check(t, m)
		}
	})
}

// CheckSize counts logical collection elements and string and byte lengths,
// including nested values. A projection may keep raw and parsed copies.
func CheckSize(t *testing.T, value any, size int) {
	t.Helper()
	budget := 16 * (size + 1)
	var visit func(reflect.Value)
	visit = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.String:
			budget -= v.Len()
		case reflect.Slice:
			budget -= v.Len()
			if v.Type().Elem().Kind() != reflect.Uint8 {
				for i := 0; i < v.Len() && budget >= 0; i++ {
					visit(v.Index(i))
				}
			}
		case reflect.Map:
			budget -= v.Len()
			for it := v.MapRange(); budget >= 0 && it.Next(); {
				visit(it.Key())
				visit(it.Value())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i))
				}
			}
		case reflect.Pointer, reflect.Interface:
			if !v.IsNil() {
				visit(v.Elem())
			}
		}
	}
	visit(reflect.ValueOf(value))
	if budget < 0 {
		t.Fatalf("%T exceeds collection budget for %d bytes", value, size)
	}
}

// CheckPeer checks the variable-size fields of an accepted projection.
func CheckPeer[T any](t *testing.T, m message.Message, decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	if v, err := decode(m, PeerLimit); err == nil {
		CheckSize(t, v, int(m.FrameSize()))
	}
}

// CheckRoundTrip checks canonical stability on the intersection of the
// incoming and outgoing profiles. Encoders can require a narrower profile
// or normalize a legacy header, reserved fields or a compatible tail.
func CheckRoundTrip[T any](t *testing.T, m message.Message, decode func(message.Message, uint32) (T, error), encode func(T, uint32) (message.Message, error)) {
	t.Helper()
	v, err := decode(m, PeerLimit)
	if err != nil {
		return
	}
	CheckSize(t, v, int(m.FrameSize()))
	a, err := encode(v, PeerLimit)
	if err != nil {
		return
	}
	if a.Type != m.Type || a.FrameSize() > PeerLimit {
		t.Fatal("invalid encoded envelope", m.Type, a.Type, a.FrameSize())
	}
	again, err := decode(a, PeerLimit)
	if err != nil {
		t.Fatal("round trip decode", m.Type, err)
	}
	b, err := encode(again, PeerLimit)
	if err != nil || b.Type != a.Type || b.Version != a.Version || b.CompatVersion != a.CompatVersion || b.Priority != a.Priority || b.Transaction != a.Transaction || !bytes.Equal(a.Front, b.Front) || !bytes.Equal(a.Middle, b.Middle) || !bytes.Equal(a.Data, b.Data) {
		t.Fatal("unstable canonical encoding", m.Type, err)
	}
}
