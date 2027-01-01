package control

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// TestCommandRoutesCopyCallerBytesOnlyAfterAdmission checks the shared
// command path of MonCommand, MgrCommand, MonTell and MgrTell against SPEC
// "Copy bulk inputs only after admission": while a call waits for a
// MaxInFlight slot it holds the caller's JSON and Input without copying, so
// bytes the caller changes before admission are the ones sent; the returned
// Result does not alias the caller's Input.
func TestCommandRoutesCopyCallerBytesOnlyAfterAdmission(t *testing.T) {
	routes := []struct {
		name string
		call func(*Client) func(context.Context, ceph.Command) (ceph.Result, error)
	}{
		{"MonCommand", func(c *Client) func(context.Context, ceph.Command) (ceph.Result, error) { return c.MonCommand }},
		{"MgrCommand", func(c *Client) func(context.Context, ceph.Command) (ceph.Result, error) { return c.MgrCommand }},
		{"MonTell", func(c *Client) func(context.Context, ceph.Command) (ceph.Result, error) { return c.MonTell }},
		{"MgrTell", func(c *Client) func(context.Context, ceph.Command) (ceph.Result, error) { return c.MgrTell }},
	}
	for _, route := range routes {
		t.Run(route.name, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			options.MaxInFlight = 1
			received := make(chan message.Message, 4)
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				client, peer := net.Pipe()
				role, id := uint8(1), uint64(0)
				if strings.HasSuffix(endpoint, ":6800") {
					role, id = 16, 99
				}
				cfg := clienttest.Peer{Role: role, ID: id, Command: func(m message.Message) { received <- m }}
				if role == 1 {
					cfg.FSID, cfg.Release = [16]byte{1}, 20
				}
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			// Occupy the only slot so the call waits for admission.
			c.core.Calls <- struct{}{}
			held := true
			defer func() {
				if held {
					<-c.core.Calls
				}
			}()
			jsonCommand := []byte(`{"prefix":"before"}`)
			input := []byte("before")
			waiterReady := make(chan struct{}, 1)
			waiter := clienttest.ObserveWait(ctx, waiterReady)
			type outcome struct {
				result ceph.Result
				err    error
			}
			finished := make(chan outcome, 1)
			go func() {
				result, err := route.call(c)(waiter, ceph.Command{JSON: jsonCommand, Input: input})
				finished <- outcome{result, err}
			}()
			select {
			case <-waiterReady:
			case <-ctx.Done():
				t.Fatal("the call did not wait for the occupied slot", ctx.Err())
			}
			// Done signals the occupied-slot select; nothing may have been
			// copied yet, so changing the caller's bytes here is synchronized.
			copy(jsonCommand, `{"prefix":"after!"}`)
			copy(input, "after!")
			<-c.core.Calls
			held = false
			var got outcome
			select {
			case got = <-finished:
			case <-ctx.Done():
				t.Fatal("the admitted call did not finish", ctx.Err())
			}
			if got.err != nil {
				t.Fatal(got.err)
			}
			var sent message.Message
			select {
			case sent = <-received:
			case <-ctx.Done():
				t.Fatal("the daemon received no command", ctx.Err())
			}
			if !bytes.Contains(sent.Front, []byte(`{"prefix":"after!"}`)) || bytes.Contains(sent.Front, []byte("before")) || !bytes.Equal(sent.Data, []byte("after!")) {
				t.Fatalf("caller bytes were copied before admission: front=%q data=%q", sent.Front, sent.Data)
			}
			copy(input, "later!")
			if !bytes.Equal(got.result.Data, []byte("after!")) {
				t.Fatalf("the Result aliases the caller's Input: %q", got.result.Data)
			}
		})
	}
}
