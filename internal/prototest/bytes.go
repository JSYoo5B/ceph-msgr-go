package prototest

import (
	"bytes"
	"encoding/binary"
)

// LE32 is v as four little-endian bytes.
func LE32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

// Str is s as a Ceph string: a little-endian u32 length, then the bytes.
func Str(s string) []byte { return append(LE32(uint32(len(s))), s...) }

// Cat concatenates parts.
func Cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
