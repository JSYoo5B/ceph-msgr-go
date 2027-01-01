package control

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestDialRejectsInvalidConnectionModeBeforeDialing(t *testing.T) {
	for _, mode := range []messenger.ConnectionMode{3, 255} {
		called := false
		options := Options{Monitors: []string{"192.0.2.1:3300"}, ConnectionMode: mode, DialContext: func(context.Context, string, string) (net.Conn, error) {
			called = true
			return nil, nil
		}}
		c, err := Dial(context.Background(), options)
		if c != nil || err == nil || !strings.Contains(err.Error(), "invalid connection mode") || called {
			t.Fatal("invalid mode reached the network", mode, c, err, called)
		}
	}
}
