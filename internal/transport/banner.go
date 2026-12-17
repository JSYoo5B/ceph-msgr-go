package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"io"
)

const (
	BannerPrefix        = "ceph v2\n"
	Revision1    uint64 = 1
	Compression  uint64 = 2
)

// Banner advertises supported and required Messenger revisions and options.
type Banner struct{ Supported, Required uint64 }

// Encode returns a newly allocated banner with both feature masks.
func (b Banner) Encode() []byte {
	p := append([]byte(BannerPrefix), 16, 0)
	p = binary.LittleEndian.AppendUint64(p, b.Supported)
	return binary.LittleEndian.AppendUint64(p, b.Required)
}

// ReadBanner reads a peer banner and returns ceph.ErrFeatures for incompatible masks.
func ReadBanner(r io.Reader, local Banner) (Banner, error) {
	var b Banner
	p := make([]byte, 10)
	if _, err := io.ReadFull(r, p); err != nil {
		return b, err
	}
	if !bytes.Equal(p[:8], []byte(BannerPrefix)) {
		return b, errors.New("ceph messenger: invalid msgr2 banner")
	}
	n := binary.LittleEndian.Uint16(p[8:])
	if n != 16 {
		return b, fmt.Errorf("ceph messenger: unsupported banner length %d", n)
	}
	p = make([]byte, 16)
	if _, err := io.ReadFull(r, p); err != nil {
		return b, err
	}
	b.Supported = binary.LittleEndian.Uint64(p)
	b.Required = binary.LittleEndian.Uint64(p[8:])
	if b.Required&^b.Supported != 0 || local.Required&^b.Supported != 0 || b.Required&^local.Supported != 0 {
		return b, ceph.ErrFeatures
	}
	return b, nil
}

// WriteFull writes all of p or returns the first failure, including io.ErrShortWrite on stalled progress.
func WriteFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
