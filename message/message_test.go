package message

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

func TestMessageHeaderFixture(t *testing.T) {
	m := Message{Sequence: 1, Transaction: 2, Type: 50, Priority: 127, Version: 1, AckSequence: 3, Front: []byte("cmd")}
	const want = "0100000000000000020000000000000032007f00010000000000000003000000000000000100000000"
	segments := m.Segments()
	if hex.EncodeToString(segments[0]) != want {
		t.Fatalf("header %x", segments[0])
	}
	if _, err := Decode(segments); err != nil {
		t.Fatal(err)
	}
	segments[0] = segments[0][:40]
	if _, err := Decode(segments); err == nil {
		t.Fatal("short header accepted")
	}
}

func TestDecodeSegmentCount(t *testing.T) {
	m := Message{Type: 1, Version: 1, Front: []byte("front"), Middle: []byte("middle"), Data: []byte("data")}
	segments := append(m.Segments(), []byte("extra"))
	for _, n := range []int{0, 5} {
		if _, err := Decode(segments[:n]); !errors.Is(err, ErrFrame) {
			t.Errorf("%d segments: got %v, want ErrFrame", n, err)
		}
	}
	for n := 1; n <= 4; n++ {
		got, err := Decode(segments[:n])
		if err != nil {
			t.Fatalf("%d segments: %v", n, err)
		}
		for i, payload := range [][]byte{got.Front, got.Middle, got.Data} {
			var want []byte
			if i+1 < n {
				want = segments[i+1]
			}
			if !bytes.Equal(payload, want) {
				t.Errorf("%d segments: payload %d = %q, want %q", n, i+1, payload, want)
			}
		}
	}
}
