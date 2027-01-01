package control

import (
	"net"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

type peerFrame struct {
	frame transport.Frame
	err   error
}

// readPeerFrames lets a scripted daemon select between replies from the
// test and frames from the client. Stop unblocks both Read and delivery.
func readPeerFrames(conn net.Conn, r *transport.Reader) (<-chan peerFrame, func()) {
	frames, abort, drained := make(chan peerFrame), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(drained)
		for {
			frame, err := r.Read()
			select {
			case frames <- peerFrame{frame, err}:
			case <-abort:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return frames, func() { close(abort); _ = conn.Close(); <-drained }
}
