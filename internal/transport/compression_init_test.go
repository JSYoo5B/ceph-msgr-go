package transport

import (
	"errors"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestZstdInitializationFailure(t *testing.T) {
	encoder, decoder := zstdEncoder, zstdDecoder
	t.Cleanup(func() { zstdEncoder, zstdDecoder = encoder, decoder })
	cause := errors.New("codec construction failed")
	zstdEncoder = func() (*zstd.Encoder, error) { return nil, cause }
	zstdDecoder = func() (*zstd.Decoder, error) { return nil, cause }
	_, enc := compressSegment(CompAlgZstd, []byte{1})
	_, dec := decompressSegment(CompAlgZstd, []byte{1, 0, 0, 0}, 1)
	for _, err := range []error{enc, dec} {
		if !errors.Is(err, cause) || !errors.Is(err, ErrCompression) {
			t.Fatal(err)
		}
	}
}
