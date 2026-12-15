// Package wire implements the bounded encoding primitives Ceph uses for its
// messages and maps (Ceph v20.2.4 src/include/encoding.h and denc.h).
//
// Every integer is little-endian. A byte string is a 32-bit length followed by
// its bytes, and a versioned struct is a version byte, a compatibility byte and
// a length-delimited payload (ENCODE_START/DECODE_START). The package encodes
// and decodes these primitives only; it knows no message or map layout.
//
// A Decoder never reads past its input and never allocates by a decoded
// length alone: every length is checked against the remaining input and
// against the decoder's limit first, and a length above the limit fails with
// ErrLimit. The first error is sticky: once a read fails, every later read
// returns the zero value and Err and Done report that first error.
package wire
