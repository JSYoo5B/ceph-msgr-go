package messenger

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// Connection-layer errors. A connection error wraps the matching sentinel;
// the peer's frames are not trusted after it.
var (
	// ErrCRC means a received frame failed its CRC check (crc mode).
	ErrCRC = errors.New("ceph messenger: CRC mismatch")
	// ErrAborted means the peer marked a received frame aborted in its
	// epilogue; the frame is discarded.
	ErrAborted = errors.New("ceph messenger: aborted frame")
	// ErrNonce means a secure-mode connection exhausted its nonce counter
	// and can send or receive no more frames.
	ErrNonce = errors.New("ceph messenger: nonce counter exhausted")
	// ErrCompression means a frame could not be compressed or decompressed
	// with the negotiated method, or the method is not supported.
	ErrCompression = errors.New("ceph messenger: compression")
)

func init() {
	transport.InstallErrorKinds(transport.ErrorKinds{CRC: ErrCRC, Aborted: ErrAborted, Nonce: ErrNonce, Compression: ErrCompression})
}
