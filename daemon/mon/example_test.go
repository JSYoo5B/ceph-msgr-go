package mon_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
)

// Peer.Next can deliver a refused message without ending the session.
// Check DecodeErr before dispatching and keep processing later messages.
func ExampleInboundMessage() {
	messages := []mon.InboundMessage{
		{Sequence: 1, DecodeErr: mon.ErrMessageType},
		{Sequence: 2, Decoded: mon.PingRequest{}},
	}
	for _, msg := range messages {
		if msg.DecodeErr != nil {
			fmt.Println("refused", msg.Sequence)
			continue
		}
		if _, ok := msg.Decoded.(mon.PingRequest); ok {
			fmt.Println("ping", msg.Sequence)
		}
	}
	// Output:
	// refused 1
	// ping 2
}
