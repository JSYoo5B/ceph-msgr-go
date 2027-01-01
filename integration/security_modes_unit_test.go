package integration_test

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestSecurityModeObserver(t *testing.T) {
	for _, test := range []struct {
		name   string
		offers [][]uint32
		want   bool
	}{
		{"secure", [][]uint32{{2}}, true},
		{"CRC fallback", [][]uint32{{1}}, false},
		{"secure and CRC", [][]uint32{{2, 1}}, false},
		{"same connection fallback", [][]uint32{{2}, {1}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			output.Write((transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}).Encode())
			writer := transport.NewWriter(&output, 4096)
			if err := writer.Write(transport.Frame{Tag: transport.Hello, Segments: [][]byte{{8}}}); err != nil {
				t.Fatal(err)
			}
			for _, modes := range test.offers {
				auth := wire.Encoder{}
				auth.U32(2)
				auth.U32(uint32(len(modes)))
				for _, mode := range modes {
					auth.U32(mode)
				}
				auth.Bytes([]byte("discarded fixture payload"))
				if err := writer.Write(transport.Frame{Tag: transport.AuthRequest, Segments: [][]byte{auth.Data}}); err != nil {
					t.Fatal(err)
				}
			}
			observer := &securityModeObserver{}
			conn := &securityModeConn{observer: observer}
			observer.conns = append(observer.conns, conn)
			// Actual Conn.Write boundaries need not coincide with frames.
			for _, b := range output.Bytes() {
				conn.observe([]byte{b})
			}
			if _, err := observer.check(); (err == nil) != test.want {
				t.Fatal("incorrect mode observation", err)
			}
		})
	}
}
