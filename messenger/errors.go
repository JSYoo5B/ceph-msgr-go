package messenger

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// An error returned by a connection wraps the matching sentinel.
var (
	// ErrCRC means a received frame failed a CRC check: its preamble CRC,
	// in either connection mode, or a segment CRC, in crc mode.
	ErrCRC = errors.New("ceph messenger: CRC mismatch")
	// ErrAborted means the peer marked a complete received frame aborted in
	// its epilogue. It ends a handshake (Dial and Accept return it). An
	// established Session or Link discards the frame and reads the next
	// frame from the same connection; a caller reading a Transport's frames
	// itself can do the same. A Session counts the aborted frame as receive
	// activity for its keepalive timeout; a Link does not, so a Link that
	// receives only aborted frames still faults when its KeepaliveTimeout
	// passes.
	ErrAborted = errors.New("ceph messenger: aborted frame")
	// ErrNonce means a secure-mode connection exhausted the nonce counter
	// of one direction. After the maximum uint64 value, the next record
	// fails. This is stricter than native counter wraparound.
	ErrNonce = errors.New("ceph messenger: nonce counter exhausted")
	// ErrCompression means a frame could not be compressed or decompressed
	// with the negotiated method, or the method is not supported.
	ErrCompression = errors.New("ceph messenger: compression")
)

func init() {
	transport.InstallErrorKinds(transport.ErrorKinds{CRC: ErrCRC, Aborted: ErrAborted, Nonce: ErrNonce, Compression: ErrCompression})
}
