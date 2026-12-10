// Package prototest holds test helpers shared by the protocol packages'
// tests. It is imported only from _test.go files.
package prototest

import (
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

// Hex decodes a hexadecimal test vector, ignoring white space, and fails t
// when the text is not hexadecimal.
func Hex(t testing.TB, text string) []byte {
	t.Helper()
	data, err := hex.DecodeString(strings.Join(strings.Fields(text), ""))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// HexFile reads the hexadecimal test vector at path and decodes it with Hex.
func HexFile(t testing.TB, path string) []byte {
	t.Helper()
	text, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return Hex(t, string(text))
}
