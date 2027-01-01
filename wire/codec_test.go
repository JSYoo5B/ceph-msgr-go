package wire

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

func TestEncodingFixture(t *testing.T) {
	// Direct little-endian field layout, independent of the decoder.
	e := Encoder{}
	e.U8(1)
	e.U16(0x2345)
	e.U32(0x6789abcd)
	e.U64(0x0123456789abcdef)
	e.String("mon")
	const want = "014523cdab8967efcdab8967452301030000006d6f6e"
	if hex.EncodeToString(e.Data) != want {
		t.Fatalf("got %x", e.Data)
	}
}

func TestMalformedLength(t *testing.T) {
	for _, tc := range []struct {
		input string
		limit uint32
		want  error
	}{
		{"ffffffff", DefaultLimit, ErrLimit},
		{"050000006162", DefaultLimit, io.ErrUnexpectedEOF},
		{"01000000", 3, ErrLimit},
	} {
		p, _ := hex.DecodeString(tc.input)
		d := NewDecoderLimit(p, tc.limit)
		d.Bytes()
		if !errors.Is(d.Err(), tc.want) {
			t.Fatalf("%s: %v", tc.input, d.Err())
		}
		before := d.Remaining()
		d.U64()
		if d.Remaining() != before {
			t.Fatal("read moved after error")
		}
	}
}

func TestVersionedEnvelope(t *testing.T) {
	p, _ := hex.DecodeString("030102000000aabb7f")
	d := NewDecoder(p)
	version, child := d.Struct(2)
	if version != 3 || child.U8() != 0xaa || d.U8() != 0x7f || d.Done() != nil {
		t.Fatal("future compatible envelope")
	}
	p[1] = 3
	d = NewDecoder(p)
	_, child = d.Struct(2)
	if !errors.Is(child.Err(), ErrVersion) || !errors.Is(d.Err(), ErrVersion) {
		t.Fatal("accepted incompatible encoding")
	}
}

func TestCollectionBounds(t *testing.T) {
	p, _ := hex.DecodeString("ffffffff")
	d := NewDecoder(p)
	if d.Count(4, 1024) != 0 || !errors.Is(d.Err(), ErrLimit) {
		t.Fatal("unbounded collection")
	}
}

func FuzzDecoder(f *testing.F) {
	f.Add([]byte{1, 1, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, p []byte) {
		d := NewDecoder(p)
		_, sub := d.Struct(3)
		s := sub.String()
		n := sub.Count(4, 1024)
		payload := d.Bytes()
		if len(s)+len(payload) > len(p) || n > 1024 || n*4 > sub.Remaining() {
			t.Fatal("decoded lengths exceed input")
		}
		for _, reader := range []*Decoder{d, sub} {
			if first := reader.Err(); first != nil {
				pos := reader.Remaining()
				if reader.U64() != 0 || reader.Remaining() != pos || reader.Done() != first {
					t.Fatal("failed read changed cursor or cause")
				}
			}
		}
	})
}

func TestDecoderFailurePosition(t *testing.T) {
	for _, tc := range []struct {
		name     string
		input    []byte
		read     func(*Decoder)
		consumed int
		want     error
	}{
		{"Raw", []byte{1, 2}, func(d *Decoder) { d.Raw(3) }, 0, io.ErrUnexpectedEOF},
		{"U32", []byte{1, 2}, func(d *Decoder) { d.U32() }, 0, io.ErrUnexpectedEOF},
		{"Bytes", []byte{5, 0, 0, 0, 'a', 'b'}, func(d *Decoder) { d.Bytes() }, 4, io.ErrUnexpectedEOF},
		{"String", []byte{5, 0, 0, 0, 'a', 'b'}, func(d *Decoder) { _ = d.String() }, 4, io.ErrUnexpectedEOF},
		{"Bool", []byte{2, 7}, func(d *Decoder) { d.Bool() }, 1, nil},
		{"Count", []byte{2, 0, 0, 0, 7, 8}, func(d *Decoder) { d.Count(1, 1) }, 4, ErrLimit},
		{"Struct", []byte{1, 2, 1, 0, 0, 0, 9, 7}, func(d *Decoder) { d.Struct(1) }, 7, ErrVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDecoder(tc.input)
			before := d.Remaining()
			if before != len(tc.input) || d.Err() != nil {
				t.Fatalf("before read: remaining %d, error %v", before, d.Err())
			}
			tc.read(d)
			first := d.Err()
			if first == nil || (tc.want != nil && !errors.Is(first, tc.want)) {
				t.Fatalf("unexpected first error: %v", first)
			}
			want := before - tc.consumed
			if d.Remaining() != want {
				t.Fatalf("after failure: remaining %d, want %d", d.Remaining(), want)
			}
			if d.U8() != 0 || d.Remaining() != want || d.Err() != first || d.Done() != first {
				t.Fatalf("after another read: remaining %d, error %v, want %d and %v", d.Remaining(), d.Err(), want, first)
			}
		})
	}
}

// Ceph v20.2.4 MON hello capture in internal/transport/testdata.
// Both checksums are little-endian words following the covered bytes.
func TestCRCNativeHello(t *testing.T) {
	for _, tc := range []struct {
		name  string
		seed  uint32
		input string
		want  uint32
	}{
		{"preamble", 0, "01012400000008000000000000000000000000000000000000000000", 0x066bbd3f},
		{"segment", 0xffffffff, "010101011c0000000200000000000000100000000200879c7f0000010000000000000000", 0xe817e092},
	} {
		data, err := hex.DecodeString(tc.input)
		if err != nil {
			t.Fatal(err)
		}
		if got := CRC(tc.seed, data); got != tc.want {
			t.Errorf("%s: got %08x, want %08x", tc.name, got, tc.want)
		}
	}
}

func TestEncoderNestedFields(t *testing.T) {
	for _, body := range [][]byte{nil, {0, 255, 1}} {
		original := bytes.Clone(body)
		var fields, outer Encoder
		fields.U16(0xfedc)
		fields.Raw(body)
		fields.Bytes(body)
		outer.Struct(3, 1, fields.Data)
		clear(body)
		clear(fields.Data)
		d := NewDecoder(outer.Data)
		version, child := d.Struct(3)
		if version != 3 || child.U16() != 0xfedc || !bytes.Equal(child.Raw(uint32(len(original))), original) || !bytes.Equal(child.Bytes(), original) || child.Done() != nil || d.Done() != nil {
			t.Fatalf("nested fields %x: %v %v", outer.Data, child.Err(), d.Err())
		}
	}
}
