package message

import (
	"encoding/hex"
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
